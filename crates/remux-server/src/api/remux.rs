use anyhow::Result as AnyResult;
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use remux_macros::{get, post};
use serde::Serialize;
use std::collections::HashSet;

use crate::{
    AppState,
    common::tmdb_client,
    db::{self, auth},
    sdks::{self, CachedEndpoint},
    services::image::ImageService,
};
use axum_anyhow::ApiResult as Result;
use uuid::Uuid;

const WATCH_PROVIDERS_CACHE_TTL: std::time::Duration =
    std::time::Duration::from_secs(72 * 60 * 60);

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct StreamMetadataDto {
    pub id: Uuid,
    pub name: Option<String>,
    pub description: Option<String>,
    pub index: i64,
    pub size: Option<i64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct StreamsResponse {
    pub streams: Vec<StreamMetadataDto>,
}

fn source_to_dto(s: &db::Media) -> StreamMetadataDto {
    // Title in the DB carries the merged "name\ndescription" string —
    // split it back so legacy clients that only render `Name` still
    // see something useful and ones that consume both get the pair.
    let (name, description) = match s
        .title
        .split_once('\n')
    {
        Some((n, d)) => (
            Some(
                n.trim()
                    .to_string(),
            ),
            Some(
                d.trim()
                    .to_string(),
            ),
        ),
        None if !s
            .title
            .is_empty() =>
        {
            (
                Some(
                    s.title
                        .clone(),
                ),
                None,
            )
        }
        _ => (None, None),
    };
    StreamMetadataDto {
        id: s.id,
        name,
        description,
        index: s
            .idx
            .unwrap_or(0),
        size: s
            .probe_data
            .as_ref()
            .and_then(|p| p.size),
    }
}

/// Source-level metadata (binge group, name, description) for an item.
/// Returns stream metadata from `/gelato/streams/{id}` so the
/// client can match versions across episodes without re-issuing playback info.
async fn streams_metadata(
    state: &AppState,
    id: Uuid,
    user_id: Uuid,
) -> AnyResult<StreamsResponse> {
    let Some(media) = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &id,
    )
    .await?
    else {
        return Ok(StreamsResponse { streams: vec![] });
    };

    // Accept both the parent (Movie/Episode) and the Source itself.
    let mut parent = if media.kind == db::MediaKind::Stream {
        media
            .parent(
                &state
                    .ctx
                    .db,
            )
            .await?
            .unwrap_or(media)
    } else {
        media
    };

    if !matches!(
        parent.kind,
        db::MediaKind::Movie | db::MediaKind::Episode | db::MediaKind::Track
    ) {
        return Ok(StreamsResponse { streams: vec![] });
    }

    parent.stream_scope = Some(
        state
            .ctx
            .addons
            .stream_scope(
                &state
                    .ctx
                    .db,
                Some(user_id),
            )
            .await,
    );
    let mut sources = parent
        .streams(
            &state
                .ctx
                .db,
        )
        .await
        .unwrap_or_default();
    sources.sort_by_key(|s| {
        s.idx
            .unwrap_or(0)
    });

    let enabled_groups = db::StreamGroup::list_enabled(
        &state
            .ctx
            .db,
    )
    .await
    .unwrap_or_default();

    if enabled_groups.is_empty() {
        let streams = sources
            .iter()
            .map(source_to_dto)
            .collect();
        return Ok(StreamsResponse { streams });
    }

    let config = db::Settings::get_config_or_default(
        &state
            .ctx
            .db,
    )
    .await;
    let show_ungrouped = config
        .stream_groups_show_ungrouped
        .unwrap_or(true);

    let mut result: Vec<StreamMetadataDto> = vec![];
    let mut matched_ids: HashSet<Uuid> = HashSet::new();

    for group in &enabled_groups {
        let matching: Vec<&db::Media> = sources
            .iter()
            .filter(|s| {
                s.stream_info
                    .as_ref()
                    .map_or(false, |info| {
                        group.match_outcome_with_runtime(
                            info,
                            s.probe_data
                                .as_ref(),
                            s.runtime,
                        ) == db::MatchOutcome::Match
                    })
            })
            .collect();

        if matching.is_empty() {
            continue;
        }

        for s in &matching {
            matched_ids.insert(s.id);
        }

        let best = matching[0];
        let description = {
            use remux_sdks::remux::{
                StreamRule, format_bitrate_rule, format_size_rule, language_label,
            };
            let parts: Vec<String> = group
                .filter
                .rules
                .iter()
                .map(|r| match r {
                    StreamRule::Resolution { values, .. } => values
                        .iter()
                        .map(|v| v.label())
                        .collect::<Vec<_>>()
                        .join("/"),
                    StreamRule::Quality { values, .. } => values
                        .iter()
                        .map(|v| v.label())
                        .collect::<Vec<_>>()
                        .join("/"),
                    StreamRule::Codec { values, .. } => values
                        .iter()
                        .map(|v| v.label())
                        .collect::<Vec<_>>()
                        .join("/"),
                    StreamRule::AudioLanguage { values, .. } => values
                        .iter()
                        .map(|c| language_label(c))
                        .collect::<Vec<_>>()
                        .join("/"),
                    StreamRule::Size { op, value } => format_size_rule(*op, *value),
                    StreamRule::Addon { values, .. } => {
                        if values.len() == 1 {
                            "1 addon".to_string()
                        } else {
                            format!("{} addons", values.len())
                        }
                    }
                    StreamRule::SubtitleLanguage { values, .. } => values
                        .iter()
                        .map(|c| format!("{} subs", language_label(c)))
                        .collect::<Vec<_>>()
                        .join("/"),
                    StreamRule::Bitrate { op, value } => {
                        format_bitrate_rule(*op, *value)
                    }
                    StreamRule::Cached { value } => {
                        if *value { "Cached" } else { "Uncached" }.to_string()
                    }
                })
                .filter(|s| !s.is_empty())
                .collect();
            if parts.is_empty() {
                None
            } else {
                Some(parts.join(" · "))
            }
        };
        result.push(StreamMetadataDto {
            id: best.id,
            name: Some(group.display_name()),
            description,
            index: result.len() as i64,
            size: best
                .probe_data
                .as_ref()
                .and_then(|p| p.size),
        });
    }

    if show_ungrouped {
        for s in &sources {
            if !matched_ids.contains(&s.id) {
                result.push(source_to_dto(s));
            }
        }
    }

    Ok(StreamsResponse { streams: result })
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct MetricsStatusResponse {
    pub last_updated_days_ago: Option<i64>,
}

#[get("/remux/metrics/status")]
pub async fn remux_metrics_status(
    State(state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let last_updated_days_ago = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT CAST(julianday('now') - julianday(end_at) AS INTEGER) \
         FROM task_results WHERE task_id = 'RefreshPopularity' \
         AND status = 'completed'",
    )
    .fetch_optional(
        &state
            .ctx
            .db,
    )
    .await?
    .flatten();

    Ok(Json(MetricsStatusResponse {
        last_updated_days_ago,
    }))
}

/// Per-endpoint latency snapshot for every route seen since startup, sorted by
/// total time spent. Admin-gated and only available when `metrics_enabled` is
/// set in config; returns 404 otherwise so it stays invisible in production.
#[get("/remux/metrics")]
pub async fn remux_metrics(
    State(state): State<AppState>,
    _admin: auth::AdminSession,
) -> Result<Response> {
    if !state
        .ctx
        .config
        .metrics_enabled
    {
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let routes = state
        .ctx
        .metrics
        .snapshot();
    Ok(Json(json!({ "routes": routes })).into_response())
}

/// Jellyflix playback milestones. Authentication supplies the authoritative
/// user/device identity; clients only provide playback context and timings.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryPlaybackEventRequest {
    pub playback_key: String,
    pub event: String,
    pub elapsed_ms: Option<f64>,
    pub item_id: Option<String>,
    pub item_name: Option<String>,
    pub series_name: Option<String>,
    pub source_id: Option<String>,
    pub source_name: Option<String>,
    pub delivery_class: Option<String>,
    pub error_category: Option<String>,
    pub details: Option<serde_json::Value>,
}

#[post("/remux/telemetry/playback")]
pub async fn telemetry_playback_event(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(event): Json<TelemetryPlaybackEventRequest>,
) -> Result<impl IntoResponse> {
    if !state
        .ctx
        .config
        .telemetry_enabled
    {
        return Ok(StatusCode::NO_CONTENT);
    }
    let playback_key = event
        .playback_key
        .trim();
    let event_name = event
        .event
        .trim();
    if playback_key.is_empty()
        || event_name.is_empty()
        || playback_key.len() > 160
        || event_name.len() > 120
        // `server-*` is a reserved namespace written only by the global
        // request middleware. This keeps admin playback-readiness analytics
        // authoritative even when an authenticated client is hostile or buggy.
        || event_name.starts_with("server-")
    {
        return Ok(StatusCode::BAD_REQUEST);
    }
    let details = event
        .details
        .map(|value| {
            // Bound the diagnostic payload and never preserve arbitrary large data.
            let mut text = value.to_string();
            text.truncate(2_000);
            text
        });
    sqlx::query(
        "INSERT INTO telemetry_playback_events \
         (playback_key, event, elapsed_ms, item_id, item_name, series_name, source_id, source_name, delivery_class, error_category, user_id, device_id, device_name, client_name, client_version, details_json) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    .bind(playback_key)
    .bind(event_name)
    .bind(event.elapsed_ms.filter(|value| value.is_finite() && *value >= 0.0))
    .bind(event.item_id.map(|value| value.chars().take(120).collect::<String>()))
    .bind(event.item_name.map(|value| value.chars().take(500).collect::<String>()))
    .bind(event.series_name.map(|value| value.chars().take(500).collect::<String>()))
    .bind(event.source_id.map(|value| value.chars().take(160).collect::<String>()))
    .bind(event.source_name.map(|value| value.chars().take(500).collect::<String>()))
    .bind(event.delivery_class.map(|value| value.chars().take(80).collect::<String>()))
    .bind(event.error_category.map(|value| value.chars().take(120).collect::<String>()))
    .bind(session.user.id.to_string())
    .bind(&session.device.id)
    .bind(&session.device.name)
    .bind(&session.device.app_name)
    .bind(&session.device.app_version)
    .bind(details)
    .execute(&state.ctx.db)
    .await?;
    Ok(StatusCode::CREATED)
}

/// Jellyflix recommendation shelf observations. These events are retained for
/// aggregate evaluation only and are never inputs to recommendation ranking.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryRecommendationEventRequest {
    pub session_key: String,
    pub event: String,
    pub category_id: String,
    pub recommendation_type: String,
    pub baseline_item_id: Option<String>,
    pub baseline_item_name: Option<String>,
    pub media_kind: String,
    pub shelf_position: u32,
    pub item_id: Option<String>,
    pub item_position: Option<u32>,
    pub shuffle_seed: u64,
    pub feed_id: Option<String>,
    pub algorithm_version: Option<u32>,
    pub profile_mode: Option<String>,
    pub personalization: Option<String>,
}

fn valid_recommendation_event(event: &TelemetryRecommendationEventRequest) -> bool {
    let action_has_item = matches!(
        event
            .event
            .as_str(),
        "item-opened" | "play-requested"
    );
    matches!(
        event
            .event
            .as_str(),
        "shelf-impression" | "item-opened" | "play-requested"
    ) && matches!(
        event
            .media_kind
            .as_str(),
        "Movie" | "Series"
    ) && matches!(
        event
            .recommendation_type
            .as_str(),
        "SimilarToRecentlyPlayed"
            | "SimilarToLikedItem"
            | "HasDirectorFromRecentlyPlayed"
            | "HasActorFromRecentlyPlayed"
            | "HasLikedDirector"
            | "HasLikedActor"
            | "MatchesUserTaste"
            | "Popular"
            | "RecentlyAdded"
    ) && !event
        .session_key
        .trim()
        .is_empty()
        && event
            .session_key
            .len()
            <= 160
        && !event
            .category_id
            .trim()
            .is_empty()
        && event
            .category_id
            .len()
            <= 160
        && (!action_has_item
            || event
                .item_id
                .as_deref()
                .is_some_and(|id| {
                    !id.trim()
                        .is_empty()
                }))
        && event
            .feed_id
            .as_deref()
            .is_none_or(|value| {
                !value
                    .trim()
                    .is_empty()
                    && value.len() <= 160
            })
        && event
            .algorithm_version
            .is_none_or(|value| value > 0 && value <= 1_000)
        && event
            .profile_mode
            .as_deref()
            .is_none_or(|value| {
                matches!(value, "cold_start" | "blended" | "personalized")
            })
        && event
            .personalization
            .as_deref()
            .is_none_or(|value| matches!(value, "generic" | "personalized"))
}

#[post("/remux/telemetry/recommendation")]
pub async fn telemetry_recommendation_event(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(event): Json<TelemetryRecommendationEventRequest>,
) -> Result<impl IntoResponse> {
    if !state
        .ctx
        .config
        .telemetry_enabled
    {
        return Ok(StatusCode::NO_CONTENT);
    }
    if !valid_recommendation_event(&event) {
        return Ok(StatusCode::BAD_REQUEST);
    }
    sqlx::query(
        "INSERT INTO telemetry_recommendation_events \
         (session_key, event, category_id, recommendation_type, baseline_item_id, baseline_item_name, media_kind, shelf_position, item_id, item_position, shuffle_seed, feed_id, algorithm_version, profile_mode, personalization, user_id, device_id, device_name, client_name, client_version) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(event.session_key.trim())
    .bind(&event.event)
    .bind(event.category_id.trim())
    .bind(&event.recommendation_type)
    .bind(event.baseline_item_id.map(|value| value.chars().take(160).collect::<String>()))
    .bind(event.baseline_item_name.map(|value| value.chars().take(500).collect::<String>()))
    .bind(&event.media_kind)
    .bind(event.shelf_position)
    .bind(event.item_id.map(|value| value.chars().take(160).collect::<String>()))
    .bind(event.item_position)
    .bind(event.shuffle_seed.to_string())
    .bind(event.feed_id.map(|value| value.chars().take(160).collect::<String>()))
    .bind(event.algorithm_version)
    .bind(event.profile_mode)
    .bind(event.personalization)
    .bind(session.user.id.to_string())
    .bind(&session.device.id)
    .bind(&session.device.name)
    .bind(&session.device.app_name)
    .bind(&session.device.app_version)
    .execute(&state.ctx.db)
    .await?;
    Ok(StatusCode::CREATED)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryOverviewResponse {
    pub since: String,
    pub request_count: i64,
    pub error_count: i64,
    pub mean_latency_ms: f64,
    pub max_latency_ms: f64,
    pub playback_events: i64,
    pub startup_failures: i64,
}

/// Compact default overview; detailed graph/filter endpoints can build on the
/// raw tables without exposing them to non-admin users.
#[get("/remux/telemetry/overview")]
pub async fn telemetry_overview(
    State(state): State<AppState>,
    _admin: auth::AdminSession,
) -> Result<impl IntoResponse> {
    let row = sqlx::query_as::<_, (i64, i64, f64, f64)>(
        "SELECT COUNT(*), SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END), COALESCE(AVG(latency_ms), 0), COALESCE(MAX(latency_ms), 0) \
         FROM telemetry_request_events WHERE created_at >= datetime('now', '-24 hours')"
    ).fetch_one(&state.ctx.db).await?;
    let playback = sqlx::query_as::<_, (i64, i64)>(
        "SELECT COUNT(*), SUM(CASE WHEN event IN ('startup-timeout', 'error') THEN 1 ELSE 0 END) \
         FROM telemetry_playback_events WHERE created_at >= datetime('now', '-24 hours')"
    ).fetch_one(&state.ctx.db).await?;
    Ok(Json(TelemetryOverviewResponse {
        since: "24h".to_string(),
        request_count: row.0,
        error_count: row.1,
        mean_latency_ms: row.2,
        max_latency_ms: row.3,
        playback_events: playback.0,
        startup_failures: playback.1,
    }))
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryRankingQuery {
    pub dimension: Option<String>,
    pub hours: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryRankingRow {
    pub label: String,
    pub count: i64,
    pub error_count: i64,
    pub mean_latency_ms: f64,
    pub max_latency_ms: f64,
}

/// Admin drill-down ranking for the dimensions operators use to identify slow
/// endpoints, devices, clients, users, and content. The column is whitelisted.
#[get("/remux/telemetry/rankings")]
pub async fn telemetry_rankings(
    State(state): State<AppState>,
    _admin: auth::AdminSession,
    Query(query): Query<TelemetryRankingQuery>,
) -> Result<impl IntoResponse> {
    let column = match query
        .dimension
        .as_deref()
    {
        Some("device") => "device_name",
        Some("client") => "client_name",
        Some("user") => "user_id",
        Some("content") => "item_id",
        _ => "route_template",
    };
    let hours = query
        .hours
        .unwrap_or(24)
        .clamp(1, 24 * 30);
    let limit = query
        .limit
        .unwrap_or(25)
        .clamp(1, 200);
    let sql = format!(
        "SELECT COALESCE({column}, 'Unknown') AS label, COUNT(*) AS count, \
         SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END) AS error_count, \
         COALESCE(AVG(latency_ms), 0) AS mean_latency_ms, COALESCE(MAX(latency_ms), 0) AS max_latency_ms \
         FROM telemetry_request_events WHERE created_at >= datetime('now', ?1) \
         GROUP BY {column} ORDER BY mean_latency_ms DESC, count DESC LIMIT ?2"
    );
    let window = format!("-{} hours", hours);
    let rows = sqlx::query_as::<_, TelemetryRankingRow>(&sql)
        .bind(window)
        .bind(limit)
        .fetch_all(
            &state
                .ctx
                .db,
        )
        .await?;
    Ok(Json(rows))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveTelemetryViewRequest {
    pub name: String,
    pub config: serde_json::Value,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySavedView {
    pub id: String,
    pub name: String,
    pub config_json: String,
    pub created_at: String,
    pub updated_at: String,
}

#[get("/remux/telemetry/views")]
pub async fn list_telemetry_views(
    State(state): State<AppState>,
    _admin: auth::AdminSession,
) -> Result<impl IntoResponse> {
    Ok(Json(sqlx::query_as::<_, TelemetrySavedView>(
        "SELECT id, name, config_json, created_at, updated_at FROM telemetry_saved_views ORDER BY updated_at DESC"
    ).fetch_all(&state.ctx.db).await?))
}

#[post("/remux/telemetry/views")]
pub async fn save_telemetry_view(
    State(state): State<AppState>,
    _admin: auth::AdminSession,
    Json(view): Json<SaveTelemetryViewRequest>,
) -> Result<impl IntoResponse> {
    let name = view
        .name
        .trim();
    if name.is_empty() || name.len() > 120 {
        return Ok(StatusCode::BAD_REQUEST.into_response());
    }
    let mut config_json = view
        .config
        .to_string();
    config_json.truncate(8_000);
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO telemetry_saved_views (id, name, config_json) VALUES (?, ?, ?) \
         ON CONFLICT(name) DO UPDATE SET config_json=excluded.config_json, updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')"
    ).bind(&id).bind(name).bind(config_json).execute(&state.ctx.db).await?;
    Ok(Json(serde_json::json!({"id": id})).into_response())
}

#[delete("/remux/telemetry/views/{id}")]
pub async fn delete_telemetry_view(
    State(state): State<AppState>,
    _admin: auth::AdminSession,
    Path(id): Path<String>,
) -> Result<impl IntoResponse> {
    sqlx::query("DELETE FROM telemetry_saved_views WHERE id = ?")
        .bind(id)
        .execute(
            &state
                .ctx
                .db,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[get("/remux/streams/{id}")]
pub async fn remux_streams(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let payload = streams_metadata(
        &state,
        id,
        session
            .user
            .id,
    )
    .await
    .unwrap_or(StreamsResponse { streams: vec![] });
    Ok(Json(payload))
}

#[get("/remux/meta/{kind}/{id}")]
pub async fn remux_meta(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Path((kind, id)): Path<(String, String)>,
) -> Result<impl IntoResponse> {
    let media_type = match kind.as_str() {
        "series" => remux_sdks::stremio::MediaType::Series,
        "movie" => remux_sdks::stremio::MediaType::Movie,
        _ => remux_sdks::stremio::MediaType::Movie,
    };

    let manifest_url = match crate::addons::Addon::list(
        &state
            .ctx
            .db,
    )
    .await
    {
        Ok(addons) => addons
            .into_iter()
            .filter(|a| {
                a.enabled
                    && a.preset
                        .kind
                        == "stremio"
            })
            .find_map(|a| {
                a.preset
                    .config
                    .get("manifest_url")
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_string)
                    })
            }),
        Err(_) => None,
    };

    let svc = match manifest_url
        .as_deref()
        .and_then(|u| crate::services::stremio::StremioService::from_url(u).ok())
    {
        Some(a) => a,
        None => {
            return Ok(
                (StatusCode::NOT_FOUND, Json(serde_json::Value::Null)).into_response()
            );
        }
    };

    match svc
        .get_meta(media_type, id)
        .await
    {
        Ok(Some(meta)) => Ok(Json::<remux_sdks::stremio::Meta>(meta).into_response()),
        Ok(None) | Err(_) => {
            Ok((StatusCode::NOT_FOUND, Json(serde_json::Value::Null)).into_response())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use crate::integration_test::{
        AUTH_HEADER, TestGuard, auth_header_with_token, new_test_server_with_config,
    };
    use http::header::HeaderValue;

    async fn boot(
        enabled: bool,
    ) -> (axum_test::TestServer, TestGuard, tempfile::TempDir) {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir
            .path()
            .join("remux-metrics-test.sqlite");
        let (server, guard) = new_test_server_with_config(Config {
            database_url: Some(format!("sqlite://{}?mode=rwc", db_path.display())),
            torrent_http_port: None,
            disable_dht: true,
            torrent_peer_port: None,
            metrics_enabled: enabled,
            ..Default::default()
        })
        .await
        .unwrap();
        (server, guard, temp_dir)
    }

    async fn admin_token(server: &axum_test::TestServer) -> String {
        let resp = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "test", "Pw": "test" }))
            .await;
        resp.json::<serde_json::Value>()["AccessToken"]
            .as_str()
            .unwrap()
            .to_string()
    }

    /// The middleware must record the matched route *template* (not the concrete
    /// URI) and the snapshot endpoint must surface it — proving `MatchedPath` is
    /// populated at the layer's position in the stack.
    #[tokio::test]
    async fn metrics_records_matched_route_template() {
        let (server, _guard, _tmp) = boot(true).await;

        server
            .get("/system/info/public")
            .await;
        server
            .get("/system/info/public")
            .await;

        let token = admin_token(&server).await;
        let resp = server
            .get("/remux/metrics")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
            )
            .await;
        resp.assert_status_ok();

        let body: serde_json::Value = resp.json();
        let routes = body["routes"]
            .as_array()
            .unwrap();
        let hit = routes
            .iter()
            .find(|r| r["template"] == "/system/info/public")
            .expect("matched route template should be recorded");
        assert_eq!(hit["method"], "GET");
        assert_eq!(hit["mutation"], false);
        assert!(
            hit["count"]
                .as_u64()
                .unwrap()
                >= 2
        );
    }

    #[tokio::test]
    async fn client_cannot_spoof_server_playback_milestones() {
        let (server, _guard, _tmp) = boot(false).await;
        let token = admin_token(&server).await;
        let resp = server
            .post("/remux/telemetry/playback")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
            )
            .json(&json!({
                "playbackKey": "spoof-attempt",
                "event": "server-stream-ready",
                "elapsedMs": 1
            }))
            .expect_failure()
            .await;
        resp.assert_status_bad_request();
    }

    #[test]
    fn recommendation_telemetry_requires_known_dimensions_and_action_item() {
        let mut event = TelemetryRecommendationEventRequest {
            session_key: "home-session".to_string(),
            event: "shelf-impression".to_string(),
            category_id: "category".to_string(),
            recommendation_type: "MatchesUserTaste".to_string(),
            baseline_item_id: None,
            baseline_item_name: Some("science fiction".to_string()),
            media_kind: "Movie".to_string(),
            shelf_position: 0,
            item_id: None,
            item_position: None,
            shuffle_seed: 42,
            feed_id: Some("feed".to_string()),
            algorithm_version: Some(1),
            profile_mode: Some("blended".to_string()),
            personalization: Some("personalized".to_string()),
        };
        assert!(valid_recommendation_event(&event));
        event.event = "play-requested".to_string();
        assert!(!valid_recommendation_event(&event));
        event.item_id = Some("item".to_string());
        assert!(valid_recommendation_event(&event));
        event.recommendation_type = "LearnedFromClicks".to_string();
        assert!(!valid_recommendation_event(&event));
    }

    /// When `metrics_enabled` is false the endpoint is invisible (404), so it
    /// stays dark in production even though the route is always registered.
    #[tokio::test]
    async fn metrics_endpoint_gated_off_by_config() {
        let (server, _guard, _tmp) = boot(false).await;
        let token = admin_token(&server).await;
        let resp = server
            .get("/remux/metrics")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
            )
            .expect_failure()
            .await;
        assert_eq!(resp.status_code(), StatusCode::NOT_FOUND);
    }
}
