use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use anyhow::Context;
use axum::{
    Json,
    extract::{Path, State, rejection::JsonRejection},
    http::header,
    response::IntoResponse,
};
use axum_extra::extract::Query;
use http::StatusCode;
use remux_macros::{delete, get, post};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    AppState, IntoApiError, OptionExt, ResultExt, api,
    api::system::QuickConnectEntry,
    common::{get_uuid, server_id},
    db,
    db::{auth, user::User},
    services::MediaResolveService,
    ws::WsEvent,
};
use axum_anyhow::ApiResult as Result;
use remux_sdks::remux::Username;

use super::{
    items::{ItemsQueryResultBuilder, get_items, item, items, items_flat},
    mock_items,
    shows::{livetv_view_item, next_up_candidates},
};

async fn active_metadata_languages(
    state: &AppState,
) -> std::collections::BTreeSet<remux_sdks::remux::MetadataLanguage> {
    let server = db::Settings::get_config_or_default(
        &state
            .ctx
            .db,
    )
    .await;
    db::active_metadata_languages(
        &state
            .ctx
            .db,
        server
            .preferred_metadata_language
            .as_deref(),
    )
    .await
    .unwrap_or_default()
}

/// After a configuration save: when it makes a metadata language active,
/// run a full metadata refresh to fetch it.
async fn after_metadata_language_change(
    state: &AppState,
    before: &std::collections::BTreeSet<remux_sdks::remux::MetadataLanguage>,
) {
    state
        .ctx
        .store
        .delete(crate::addons::tmdb::TRANSLATION_LANGUAGES_CACHE_KEY);
    let after = active_metadata_languages(state).await;
    let added: Vec<_> = after
        .difference(before)
        .collect();
    if !added.is_empty() {
        tracing::info!(languages = ?added, "new metadata language selected, refreshing metadata");
        let _ = state
            .tasks
            .run_task("RefreshAllMeta")
            .await;
    }
}

#[post("/users/{user_id}/configuration")]
pub async fn user_configuration_update(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    payload: std::result::Result<Json<api::UserConfiguration>, JsonRejection>,
) -> Result<impl IntoResponse> {
    let Json(mut payload) =
        payload.context_bad_request("Invalid user configuration")?;
    require_self_or_admin(user_id, &session)?;
    let target_id = user_id;
    normalize_ordered_views(
        &state
            .ctx
            .db,
        target_id,
        &mut payload,
    )
    .await?;
    let languages_before = active_metadata_languages(&state).await;
    db::User::save_configuration(
        &state
            .ctx
            .db,
        &target_id,
        &payload,
    )
    .await?;
    after_metadata_language_change(&state, &languages_before).await;
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// Jellyfin SDK-compatible route: POST /Users/Configuration
///
/// The URL-rewrite middleware lowercases all non-file paths, so the registered
/// route is `/users/configuration`. This route always updates the authenticated
/// session user's own configuration. Use POST /users/{user_id}/configuration to
/// update another user's configuration as an admin.
#[post("/users/configuration")]
pub async fn user_configuration_legacy(
    State(state): State<AppState>,
    session: auth::AuthSession,
    payload: std::result::Result<Json<api::UserConfiguration>, JsonRejection>,
) -> Result<impl IntoResponse> {
    let Json(mut payload) =
        payload.context_bad_request("Invalid user configuration")?;
    let target_id = session
        .user
        .id;
    normalize_ordered_views(
        &state
            .ctx
            .db,
        target_id,
        &mut payload,
    )
    .await?;
    let languages_before = active_metadata_languages(&state).await;
    db::User::save_configuration(
        &state
            .ctx
            .db,
        &target_id,
        &payload,
    )
    .await?;
    after_metadata_language_change(&state, &languages_before).await;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[derive(Deserialize)]
pub struct DisplayPrefQuery {
    user_id: Option<Uuid>,
    client: String,
}

const DEFAULT_INTEREST_LIMIT: usize = 12;
const DEFAULT_INTEREST_SOURCE_LIMIT: usize = 500;
const DEFAULT_INTEREST_MAX_TAGS_PER_MEDIA: usize = 24;

const BLOCKED_INTEREST_TAGS: [&str; 10] = [
    "tmdb",
    "imdb",
    "tvdb",
    "language",
    "format",
    "subtitle",
    "audio",
    "country",
    "collection",
    "tag:",
];

#[derive(Deserialize)]
struct UserInterestsQuery {
    #[serde(rename = "limit")]
    limit: Option<usize>,
    #[serde(rename = "sourceLimit")]
    source_limit: Option<usize>,
}

#[derive(serde::Serialize)]
struct UserInterestSignal {
    id: Option<Uuid>,
    name: String,
    score: f32,
    sample_media_ids: Vec<Uuid>,
}

#[derive(serde::Serialize)]
struct UserInterestsResponse {
    user_id: Uuid,
    tags: Vec<UserInterestSignal>,
    genres: Vec<UserInterestSignal>,
    actors: Vec<UserInterestSignal>,
    directors: Vec<UserInterestSignal>,
}

fn is_blocked_interest_tag(tag: &str) -> bool {
    let normalized = tag
        .trim()
        .to_lowercase();
    if normalized.is_empty() {
        return true;
    }
    BLOCKED_INTEREST_TAGS
        .iter()
        .any(|prefix| normalized.starts_with(prefix))
}

fn clean_interest_tag(tag: &str) -> Option<String> {
    let cleaned = tag
        .trim()
        .replace('_', " ")
        .trim()
        .to_lowercase();
    if is_blocked_interest_tag(&cleaned) {
        return None;
    }
    Some(cleaned)
}

#[derive(Default)]
struct InterestAccumulator {
    score: f32,
    sample_media_ids: Vec<Uuid>,
}

impl InterestAccumulator {
    fn add(&mut self, media_id: Uuid, score: f32) {
        self.score += score;
        if !self
            .sample_media_ids
            .contains(&media_id)
        {
            self.sample_media_ids
                .push(media_id);
        }
    }
}

fn add_interest_signal(
    map: &mut HashMap<String, InterestAccumulator>,
    key: String,
    media_id: Uuid,
    score: f32,
) {
    map.entry(key)
        .or_default()
        .add(media_id, score);
}

fn add_interest_signal_with_id(
    map: &mut HashMap<(Uuid, String), InterestAccumulator>,
    id: Uuid,
    name: String,
    media_id: Uuid,
    score: f32,
) {
    map.entry((id, name))
        .or_default()
        .add(media_id, score);
}

fn top_signals_from_map(
    map: HashMap<String, InterestAccumulator>,
    limit: usize,
) -> Vec<UserInterestSignal> {
    let mut entries: Vec<UserInterestSignal> = map
        .into_iter()
        .map(|(name, bucket)| UserInterestSignal {
            id: None,
            name,
            score: bucket.score,
            sample_media_ids: bucket
                .sample_media_ids
                .into_iter()
                .take(3)
                .collect(),
        })
        .collect();

    entries.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| {
                a.name
                    .cmp(&b.name)
            })
    });

    entries.truncate(limit);
    entries
}

fn top_signals_with_id_from_map(
    map: HashMap<(Uuid, String), InterestAccumulator>,
    limit: usize,
) -> Vec<UserInterestSignal> {
    let mut entries: Vec<UserInterestSignal> = map
        .into_iter()
        .map(|((id, name), bucket)| UserInterestSignal {
            id: Some(id),
            name,
            score: bucket.score,
            sample_media_ids: bucket
                .sample_media_ids
                .into_iter()
                .take(3)
                .collect(),
        })
        .collect();

    entries.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| {
                a.name
                    .cmp(&b.name)
            })
    });

    entries.truncate(limit);
    entries
}

#[get("/users/{user_id}/interests")]
pub async fn users_interests(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    Query(q): Query<UserInterestsQuery>,
) -> Result<impl IntoResponse> {
    require_self_or_admin(user_id, &session)?;
    users_interests_for(state, user_id, q).await
}

#[get("/users/me/interests")]
pub async fn users_interests_me(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<UserInterestsQuery>,
) -> Result<impl IntoResponse> {
    users_interests_for(
        state,
        session
            .user
            .id,
        q,
    )
    .await
}

async fn users_interests_for(
    state: AppState,
    user_id: Uuid,
    q: UserInterestsQuery,
) -> Result<impl IntoResponse> {
    let per_bucket_limit = q
        .limit
        .unwrap_or(DEFAULT_INTEREST_LIMIT)
        .max(1)
        .min(40);
    let source_limit = q
        .source_limit
        .unwrap_or(DEFAULT_INTEREST_SOURCE_LIMIT)
        .max(1);

    let tags_per_media_limit = DEFAULT_INTEREST_MAX_TAGS_PER_MEDIA;

    let mut media_scores: HashMap<Uuid, f32> = HashMap::new();
    let events = db::WatchHistory::get_by_filter(
        &state
            .ctx
            .db,
        &db::WatchHistoryFilter {
            user_id: Some(user_id),
            event_type: Some("playback_stop".to_string()),
            limit: Some(source_limit as u32),
            total_count: false,
            ..Default::default()
        },
    )
    .await?
    .records;

    let now = chrono::Utc::now().naive_utc();
    let mut seen_sessions = HashSet::new();
    for event in &events {
        if let Some(session_id) = &event.session_id
            && !seen_sessions.insert((event.media_id, session_id.clone()))
        {
            continue;
        }
        let Some(weight) = event.recommendation_weight_at(now) else {
            continue;
        };
        media_scores
            .entry(event.media_id)
            .and_modify(|s| *s += weight)
            .or_insert(weight);
    }

    let fallback_states = db::UserMediaState::get_by_filter(
        &state
            .ctx
            .db,
        &db::UserMediaStateFilter {
            user_id: Some(user_id),
            played: Some(true),
            resumable: Some(true),
            limit: Some((source_limit / 2) as u32),
            ..Default::default()
        },
    )
    .await?
    .records;
    for state in fallback_states {
        let state_weight = 0.3
            + (state
                .play_count
                .min(12) as f32)
                * 0.1;
        media_scores
            .entry(state.media_id)
            .and_modify(|s| *s += state_weight)
            .or_insert(state_weight);
    }

    // Keep only the most recent media candidates for response sizing.
    let mut top_media_ids: Vec<(Uuid, f32)> = media_scores
        .into_iter()
        .collect();
    top_media_ids.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(Ordering::Equal)
    });
    top_media_ids.truncate(source_limit);

    if top_media_ids.is_empty() {
        return Ok(Json(UserInterestsResponse {
            user_id,
            tags: vec![],
            genres: vec![],
            actors: vec![],
            directors: vec![],
        }));
    }

    let candidate_ids: Vec<Uuid> = top_media_ids
        .iter()
        .map(|(id, _)| *id)
        .collect();
    let candidate_scores: HashMap<Uuid, f32> = top_media_ids
        .into_iter()
        .collect();

    let media = db::Media::get_by_filter(
        &state
            .ctx
            .db,
        &db::MediaFilter {
            id: Some(candidate_ids),
            kind: Some(vec![
                db::MediaKind::Movie,
                db::MediaKind::Series,
                db::MediaKind::Season,
                db::MediaKind::Episode,
            ]),
            total_count: false,
            ..Default::default()
        },
    )
    .await?
    .records;

    let mut tags: HashMap<String, InterestAccumulator> = HashMap::new();
    let mut genres: HashMap<(Uuid, String), InterestAccumulator> = HashMap::new();
    let mut actors: HashMap<(Uuid, String), InterestAccumulator> = HashMap::new();
    let mut directors: HashMap<(Uuid, String), InterestAccumulator> = HashMap::new();

    let interest_media_ids: Vec<Uuid> = media
        .iter()
        .map(|item| item.id)
        .collect();

    for item in media {
        let weight = candidate_scores
            .get(&item.id)
            .copied()
            .unwrap_or(0.0);
        if weight == 0.0 {
            continue;
        }
        let mut normalized_tag_count = HashSet::new();
        for tag in item.tags {
            let key = match clean_interest_tag(&tag) {
                Some(tag) => tag,
                None => continue,
            };
            if key.is_empty() || normalized_tag_count.contains(&key) {
                continue;
            }
            normalized_tag_count.insert(key.clone());
            add_interest_signal(&mut tags, key, item.id, weight);
            if normalized_tag_count.len() >= tags_per_media_limit {
                // Keep only the strongest tags from each media item.
                // This avoids overfitting low-signal entries from huge tag lists.
                break;
            }
        }
    }

    // Load relationship signals in one query. Include parent and grandparent
    // relations so episode watches inherit the series' genres and credits.
    let mut relations_qb = sqlx::QueryBuilder::new(
        "SELECT DISTINCT source.id, mr.role, related.id, related.title, related.kind \
         FROM media source \
         JOIN media_relations mr ON mr.left_media_id IN (source.id, source.parent_id, source.grandparent_id) \
         JOIN media related ON related.id = mr.right_media_id \
         WHERE source.id IN (",
    );
    if interest_media_ids.is_empty() {
        relations_qb.push("NULL");
    } else {
        let mut media_ids = relations_qb.separated(", ");
        for media_id in &interest_media_ids {
            media_ids.push_bind(media_id);
        }
    }
    relations_qb.push(
        ") AND (related.kind IN ('genre', 'music_genre') OR mr.role IN ('actor', 'director'))",
    );

    for row in relations_qb
        .build()
        .fetch_all(
            &state
                .ctx
                .db,
        )
        .await?
    {
        let source_id: Uuid = row.get(0);
        let Some(weight) = candidate_scores
            .get(&source_id)
            .copied()
        else {
            continue;
        };
        let role: Option<db::RelationRole> = row.get(1);
        let related_id: Uuid = row.get(2);
        let related_name: String = row.get(3);
        let related_kind: db::MediaKind = row.get(4);

        match role {
            Some(db::RelationRole::Actor) => add_interest_signal_with_id(
                &mut actors,
                related_id,
                related_name.clone(),
                source_id,
                weight,
            ),
            Some(db::RelationRole::Director) => add_interest_signal_with_id(
                &mut directors,
                related_id,
                related_name.clone(),
                source_id,
                weight,
            ),
            _ => {}
        }

        if matches!(
            related_kind,
            db::MediaKind::Genre | db::MediaKind::MusicGenre
        ) {
            add_interest_signal_with_id(
                &mut genres,
                related_id,
                related_name,
                source_id,
                weight,
            );
        }
    }

    let response = UserInterestsResponse {
        user_id,
        tags: top_signals_from_map(tags, per_bucket_limit),
        genres: top_signals_with_id_from_map(genres, per_bucket_limit),
        actors: top_signals_with_id_from_map(actors, per_bucket_limit),
        directors: top_signals_with_id_from_map(directors, per_bucket_limit),
    };
    Ok(Json(response))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_interest_tags_strip_noise() {
        assert!(clean_interest_tag("tmdb_keyword:Horror").is_none());
        assert!(clean_interest_tag(" tmdb ").is_none());
        assert_eq!(clean_interest_tag("Sci_fi"), Some("sci fi".to_string()));
        assert_eq!(
            clean_interest_tag("  Adventure "),
            Some("adventure".to_string())
        );
    }

    #[test]
    fn blocked_tag_filter_is_prefix_aware() {
        assert!(is_blocked_interest_tag("language:en"));
        assert!(!is_blocked_interest_tag("adventure"));
    }
}

#[get("/displaypreferences/{id}")]
pub async fn get_display_preferences(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<String>,
    Query(q): Query<DisplayPrefQuery>,
) -> Result<impl IntoResponse> {
    let user = if let Some(user_id) = q.user_id {
        db::User::get_by_id(
            &state
                .ctx
                .db,
            &user_id,
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("User not found"))?
    } else {
        session.user
    };

    let result = db::JellyfinDisplayPrefs::get_by_filter(
        &state
            .ctx
            .db,
        &db::JellyfinDisplayPrefsFilter {
            id: Some(vec![id]),
            client: Some(
                q.client
                    .clone(),
            ),
            user_id: Some(user.id),
            ..Default::default()
        },
    )
    .await?;

    let mut prefs = if let Some(record) = result
        .records
        .first()
    {
        record.clone()
    } else {
        db::JellyfinDisplayPrefs {
            client: Some(q.client),
            ..Default::default()
        }
    };

    if !prefs
        .data
        .custom_prefs
        .keys()
        .any(|k| k.starts_with("homesection"))
    {
        prefs
            .data
            .custom_prefs
            .extend(db::default_homescreen_custom_prefs());
    }

    Ok(Json(api::db_display_prefs_to_dto(prefs)))
}

#[post("/displaypreferences/{id}")]
pub async fn update_display_preferences(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<String>,
    Query(q): Query<DisplayPrefQuery>,
    Json(payload): Json<api::DisplayPreferencesDto>,
) -> Result<impl IntoResponse> {
    let user = if let Some(user_id) = q.user_id {
        db::User::get_by_id(
            &state
                .ctx
                .db,
            &user_id,
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("User not found"))?
    } else {
        session.user
    };

    let prefs = db::JellyfinDisplayPrefs {
        id: id.clone(),
        user_id: user.id,
        client: Some(
            q.client
                .clone(),
        ),
        data: sqlx::types::Json(db::JellyfinDisplayPrefsData::from(payload)),
    };

    prefs
        .save(
            &state
                .ctx
                .db,
        )
        .await?;

    Ok(StatusCode::NO_CONTENT.into_response())
}

pub(super) fn require_self_or_admin(
    target_id: Uuid,
    session: &auth::AuthSession,
) -> Result<()> {
    if target_id
        != session
            .user
            .id
        && !session
            .user
            .is_admin
    {
        return Err(anyhow::anyhow!("Forbidden").context_unauthorized("forbidden"));
    }
    Ok(())
}

async fn build_auth_response(
    state: &AppState,
    device: auth::Device,
    user: db::User,
) -> Result<Json<api::AuthenticationResult>> {
    let session_info = api::SessionInfoDto {
        id: Some(
            device
                .id
                .clone(),
        ),
        device_id: Some(
            device
                .id
                .clone(),
        ),
        device_name: Some(
            device
                .name
                .clone(),
        ),
        client: Some(
            device
                .app_name
                .clone(),
        ),
        application_version: Some(
            device
                .app_version
                .clone(),
        ),
        user_id: device
            .user_id
            .to_string(),
        user_name: Some(
            user.username
                .clone(),
        ),
        server_id: server_id(),
        is_active: true,
        play_state: Some(api::PlayerStateInfo::default()),
        capabilities: Some(api::ClientCapabilitiesDto {
            supports_persistent_identifier: true,
            ..Default::default()
        }),
        ..Default::default()
    };

    let now = chrono::Utc::now();
    let mut user_dto = user_dto(
        &state
            .ctx
            .db,
        &state
            .ctx
            .config
            .data_dir,
        user,
    )
    .await?;
    user_dto.last_login_date = Some(now);
    user_dto.last_activity_date = Some(now);

    Ok(Json(api::AuthenticationResult {
        access_token: Some(
            device
                .access_token
                .expose()
                .clone(),
        ),
        server_id: server_id(),
        session_info: Some(session_info),
        user: Some(user_dto),
    }))
}

#[post("/users/authenticatebyname", "/users/authenticatebyname/")]
pub async fn users_authenticatebyname(
    State(state): State<AppState>,
    auth_header: auth::JellyfinAuthHeader,
    Json(data): Json<api::AuthenticateUserByName>,
) -> Result<impl IntoResponse> {
    let user = User::authenticate_with_legacy_fallback(
        &state
            .ctx
            .db,
        &state
            .ctx
            .config,
        data.username
            .as_deref()
            .unwrap_or(""),
        data.pw
            .as_deref()
            .unwrap_or(""),
    )
    .await?
    .context_unauthorized("not found")?;
    let device = auth::Device::new_from_header(auth_header, &user)?;
    device
        .save(
            &state
                .ctx
                .db,
        )
        .await?;

    db::ActivityLog::record_ignore(
        &state
            .ctx
            .db,
        db::NewActivity::info(
            format!("{} is online from {}", user.username, device.name),
            db::ActivityKind::AuthenticationSucceeded,
        )
        .with_user(
            user.id
                .to_string(),
        ),
    )
    .await;

    Ok(build_auth_response(
        &state
            .ctx
            .config
            .data_dir,
        device,
        user,
    ))
}

#[post("/users/authenticatewithquickconnect")]
pub async fn authenticate_with_quickconnect(
    State(state): State<AppState>,
    auth_header: auth::JellyfinAuthHeader,
    Json(body): Json<api::AuthenticateWithQuickConnect>,
) -> Result<impl IntoResponse> {
    let entry = state
        .ctx
        .store
        .get::<QuickConnectEntry>(crate::store_keys::quick_connect(&body.secret))
        .context_unauthorized("QuickConnect request not found or expired")?;

    if !entry.authenticated {
        return Err(anyhow::anyhow!("not authenticated"))
            .context_unauthorized("QuickConnect request has not been approved yet");
    }

    let user_id = entry
        .user_id
        .context_unauthorized("QuickConnect entry missing user")?;

    let user = db::User::get_by_id(
        &state
            .ctx
            .db,
        &user_id,
    )
    .await?
    .context_unauthorized("User not found")?;

    let device = auth::Device {
        id: auth_header
            .device_id
            .unwrap_or_else(|| get_uuid().to_string()),
        name: auth_header
            .device
            .unwrap_or_else(|| "QuickConnect".to_string()),
        app_name: auth_header
            .client
            .unwrap_or_else(|| "QuickConnect".to_string()),
        app_version: auth_header
            .version
            .unwrap_or_else(|| "1.0".to_string()),
        user_id: user.id,
        access_token: get_uuid()
            .to_string()
            .into(),
        last_activity_at: None,
        capabilities: None,
        device_profile: None,
        is_4k_capable: None,
        remote_ip: None,
        created_at: None,
    };
    device
        .save(
            &state
                .ctx
                .db,
        )
        .await?;

    // clean up store entries
    state
        .ctx
        .store
        .delete(crate::store_keys::quick_connect(&body.secret));
    state
        .ctx
        .store
        .delete(crate::store_keys::quick_connect_code(&entry.code));

    db::ActivityLog::record_ignore(
        &state
            .ctx
            .db,
        db::NewActivity::info(
            format!(
                "{} is online from {} (Quick Connect)",
                user.username, device.name
            ),
            db::ActivityKind::AuthenticationSucceeded,
        )
        .with_user(
            user.id
                .to_string(),
        ),
    )
    .await;

    Ok(build_auth_response(
        &state
            .ctx
            .config
            .data_dir,
        device,
        user,
    ))
}

#[get("/users")]
pub async fn users(
    State(state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let users = db::User::get_by_filter(
        &state
            .ctx
            .db,
        &db::UserFilter {
            ..Default::default()
        },
    )
    .await?
    .records;

    Ok(Json(
        user_dtos(
            &state
                .ctx
                .db,
            &state
                .ctx
                .config
                .data_dir,
            users,
        )
        .await?,
    ))
}

#[get("/users/me")]
pub async fn users_me(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(
        user_dto(
            &state
                .ctx
                .db,
            &state
                .ctx
                .config
                .data_dir,
            session.user,
        )
        .await?,
    )
    .into_response())
}

#[post("/users/{user_id}/favoriteitems/{id}")]
pub async fn mark_favorite(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((user_id, id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse> {
    let media =
        MediaResolveService::resolve_playable_item(id, UserId(user.id), &state.ctx)
            .await?
            .context("not found")?;
    let ms = media
        .mark_favorite(
            &state
                .ctx
                .db,
            &session.user,
        )
        .await?;
    Ok(Json(api::db_state_to_dto(ms, &media)).into_response())
}

#[delete("/users/{user_id}/favoriteitems/{id}")]
pub async fn unmark_favorite(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((user_id, id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse> {
    let media =
        MediaResolveService::resolve_playable_item(id, UserId(user.id), &state.ctx)
            .await?
            .context("not found")?;
    let ms = media
        .unmark_favorite(
            &state
                .ctx
                .db,
            &session.user,
        )
        .await?;
    Ok(Json(api::db_state_to_dto(ms, &media)).into_response())
}

#[post("/userfavoriteitems/{id}")]
pub async fn mark_favorite_modern(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let media =
        MediaResolveService::resolve_playable_item(id, UserId(user.id), &state.ctx)
            .await?
            .context_not_found("Item not found")?;
    let s = media
        .mark_favorite(
            &state
                .ctx
                .db,
            &session.user,
        )
        .await?;
    Ok(Json(api::db_state_to_dto(s, &media)).into_response())
}

#[delete("/userfavoriteitems/{id}")]
pub async fn unmark_favorite_modern(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let media =
        MediaResolveService::resolve_playable_item(id, UserId(user.id), &state.ctx)
            .await?
            .context_not_found("Item not found")?;
    let s = media
        .unmark_favorite(
            &state
                .ctx
                .db,
            &session.user,
        )
        .await?;
    Ok(Json(api::db_state_to_dto(s, &media)).into_response())
}

/// Sets or clears a remux-only mark (watchlist, ignored) for `user` and
/// emits the signal that keeps WebSocket clients in step. Shared by the
/// watchlist and ignore routes so neither can change the state silently.
async fn set_user_flag(
    state: AppState,
    user: db::User,
    id: Uuid,
    flag: db::UserFlag,
    on: bool,
) -> Result<impl IntoResponse> {
    let media =
        MediaResolveService::resolve_playable_item(id, UserId(user.id), &state.ctx)
            .await?
            .context_not_found("Item not found")?;
    let ms = media
        .set_user_flag(
            &state
                .ctx
                .db,
            &user,
            flag,
            on,
        )
        .await?;
    Ok(Json(api::db_state_to_dto(ms, &media)).into_response())
}

#[post("/users/{user_id}/playeditems/{id}")]
pub async fn mark_played(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    auth::TargetUser(user): auth::TargetUser,
    Path((_, id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse> {
    set_played(&state, &user, id, true).await
}

#[delete("/users/{user_id}/playeditems/{id}")]
pub async fn unmark_played(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    auth::TargetUser(user): auth::TargetUser,
    Path((_, id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse> {
    let media = MediaResolveService::resolve_item(id, &state.ctx)
        .await?
        .context_not_found("not found")?;
    let ms = media
        .mark_unplayed(
            &state
                .ctx
                .db,
            &user,
            true,
        )
        .await?;
    Ok(Json(api::db_state_to_dto(ms, &media)).into_response())
}

/// Jellyfin's generic user-data sync endpoint, distinct from the narrower
/// `/rating` and `/userplayeditems` endpoints above: a client (e.g. the
/// CrossWatch sync tool) restoring state from another server sends whichever
/// fields it has in one call rather than making several separate requests.
/// Each present field is applied independently — see
/// `UserMediaState::apply_update` for why this must not reuse
/// `mark_played`/`update_playback`.
#[post("/useritems/{id}/userdata")]
pub async fn update_item_user_data(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    auth::TargetUser(user): auth::TargetUser,
    Path(id): Path<Uuid>,
    Json(update): Json<api::UpdateUserItemDataDto>,
) -> Result<impl IntoResponse> {
    handle_update_item_user_data(state, user, id, update).await
}

#[post("/users/{user_id}/items/{id}/userdata")]
pub async fn update_item_user_data_legacy(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    auth::TargetUser(user): auth::TargetUser,
    Path((_, id)): Path<(Uuid, Uuid)>,
    Json(update): Json<api::UpdateUserItemDataDto>,
) -> Result<impl IntoResponse> {
    handle_update_item_user_data(state, user, id, update).await
}

/// Shared by the modern and legacy `userdata` routes above.
async fn handle_update_item_user_data(
    state: AppState,
    user: User,
    id: Uuid,
    update: api::UpdateUserItemDataDto,
) -> Result<impl IntoResponse> {
    let media =
        MediaResolveService::resolve_playable_item(id, UserId(user.id), &state.ctx)
            .await?
            .context_not_found("not found")?;
    if let Some(rating) = update.rating {
        db::UserRating::try_from(rating)
            .context_bad_request("rating must be between 0 and 10")?;
    }
    if update
        .playback_position_ticks
        .is_some_and(|t| t < 0)
    {
        return Err(anyhow::anyhow!(
            "PlaybackPositionTicks must not be negative"
        ))
        .context_bad_request("PlaybackPositionTicks must not be negative");
    }
    if update
        .play_count
        .is_some_and(|c| c < 0)
    {
        return Err(anyhow::anyhow!("PlayCount must not be negative"))
            .context_bad_request("PlayCount must not be negative");
    }

    let ms = db::UserMediaState::apply_update(
        &state
            .ctx
            .db,
        &user,
        &media,
        &update,
    )
    .await?;

    if let Some(played) = update.played {
        state
            .ctx
            .signals
            .emit(if played {
                Event::MarkPlayed(MarkPlayedInfo {
                    user_id: user.id,
                    media_id: media.id,
                })
            } else {
                Event::MarkUnplayed(MarkUnplayedInfo {
                    user_id: user.id,
                    media_id: media.id,
                })
            });
    }
    if let Some(favorite) = update.is_favorite {
        state
            .ctx
            .signals
            .emit(if favorite {
                Event::MarkFavorite(MarkFavoriteInfo {
                    user_id: user.id,
                    media_id: media.id,
                })
            } else {
                Event::UnmarkFavorite(UnmarkFavoriteInfo {
                    user_id: user.id,
                    media_id: media.id,
                })
            });
    }
    if update
        .rating
        .is_some()
        || update
            .likes
            .is_some()
    {
        state
            .ctx
            .signals
            .emit(Event::Rating(RatingInfo {
                user_id: user.id,
                media_id: media.id,
                rating: ms
                    .rating
                    .map(|r| r as f32),
            }));
    }

    Ok(Json(api::db_state_to_dto(ms, &media)).into_response())
}

#[get("/users/{user_id}/groupingoptions")]
pub async fn users_groupingoptions(
    State(_state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json::<Vec<api::SpecialViewOptionDto>>(vec![]))
}

#[post("/users/new")]
pub async fn create_user(
    State(state): State<AppState>,
    _session: auth::AdminSession,
    Json(payload): Json<api::CreateUserByName>,
) -> Result<impl IntoResponse> {
    let username = payload
        .name
        .as_ref();
    if User::get_by_username(
        &state
            .ctx
            .db,
        username,
    )
    .await?
    .is_some()
    {
        // Jellyfin clients use this route for account creation.  Letting the
        // database unique-index violation escape turns a normal duplicate
        // username into a 500, which makes clients report signup as broken.
        return Ok(StatusCode::CONFLICT.into_response());
    }

    let password = payload
        .password
        .as_deref()
        .unwrap_or("");
    let mut user = User::new_with_password(
        String::new(),
        payload
            .name
            .into_inner(),
        password,
        None,
    )?;
    user.save(
        &state
            .ctx
            .db,
    )
    .await?;
    let _ = state
        .ctx
        .ws_tx
        .send(WsEvent::UserUpdated(user.id));

    db::ActivityLog::record_ignore(
        &state
            .ctx
            .db,
        db::NewActivity::info(
            format!("User {} was created", user.username),
            db::ActivityKind::UserCreated,
        )
        .with_user(
            user.id
                .to_string(),
        ),
    )
    .await;

    Ok((
        StatusCode::OK,
        Json(
            user_dto(
                &state
                    .ctx
                    .db,
                &state
                    .ctx
                    .config
                    .data_dir,
                user,
            )
            .await?,
        ),
    )
        .into_response())
}

#[delete("/users/{user_id}")]
pub async fn delete_user(
    State(state): State<AppState>,
    session: auth::AdminSession,
    Path(user_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    if user_id
        == session
            .user
            .id
    {
        return Err(anyhow::anyhow!("Cannot delete yourself")
            .context_bad_request("cannot delete own account"));
    }
    // Capture the name before deletion so the audit entry is meaningful.
    let deleted_name = db::User::get_by_id(
        &state
            .ctx
            .db,
        &user_id,
    )
    .await
    .ok()
    .flatten()
    .map(|u| u.username);

    db::User::delete(
        &state
            .ctx
            .db,
        &user_id,
    )
    .await?;
    let _ = state
        .ctx
        .ws_tx
        .send(WsEvent::UserDeleted(user_id));

    db::ActivityLog::record_ignore(
        &state
            .ctx
            .db,
        db::NewActivity::info(
            match &deleted_name {
                Some(name) => format!("User {name} was deleted"),
                None => "A user was deleted".to_string(),
            },
            db::ActivityKind::UserDeleted,
        )
        .with_user(user_id.to_string()),
    )
    .await;

    Ok(StatusCode::NO_CONTENT.into_response())
}

#[post("/users/{user_id}/password")]
pub async fn change_password(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    Json(payload): Json<api::UpdateUserPassword>,
) -> Result<impl IntoResponse> {
    require_self_or_admin(user_id, &session)?;

    let mut user = db::User::get_by_id(
        &state
            .ctx
            .db,
        &user_id,
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("User not found"))?;

    if user_id
        == session
            .user
            .id
        && !session
            .user
            .is_admin
    {
        let current = payload
            .current_pw
            .as_deref()
            .unwrap_or("");
        if !user.verify_password(current)? {
            return Err(anyhow::anyhow!("Current password is incorrect")
                .context_unauthorized("invalid password"));
        }
    }

    let new_pw = payload
        .new_pw
        .as_deref()
        .unwrap_or("");
    user.set_password(new_pw)?;
    user.save(
        &state
            .ctx
            .db,
    )
    .await?;

    db::auth::Device::delete_all_for_user(
        &state
            .ctx
            .db,
        &user_id,
        Some(
            &session
                .device
                .access_token
                .expose(),
        ),
    )
    .await?;
    if let Err(e) = db::ActivityLog::insert(
        &state
            .ctx
            .db,
        &session
            .user
            .id,
        &session
            .user
            .username,
        "password_changed",
        Some(&user_id),
        Some(&user.username),
        Some(
            &session
                .device
                .id,
        ),
        Some(
            &session
                .device
                .name,
        ),
        None,
    )
    .await
    {
        tracing::warn!("failed to log password_changed activity: {e}");
    }

    let _ = state
        .ctx
        .ws_tx
        .send(WsEvent::UserUpdated(user_id));
    let _ = state
        .ctx
        .ws_tx
        .send(WsEvent::SessionsChanged);
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[post("/users/{user_id}/policy")]
pub async fn update_user_policy(
    State(state): State<AppState>,
    _session: auth::AdminSession,
    Path(user_id): Path<Uuid>,
    Json(policy): Json<api::UserPolicy>,
) -> Result<impl IntoResponse> {
    let mut user = db::User::get_by_id(
        &state
            .ctx
            .db,
        &user_id,
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("User not found"))?;
    user.is_admin = policy.is_administrator;
    user.policy = Some(sqlx::types::Json(policy));
    user.save(
        &state
            .ctx
            .db,
    )
    .await?;
    let _ = state
        .ctx
        .ws_tx
        .send(WsEvent::UserUpdated(user_id));
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[post("/users/{user_id}")]
pub async fn update_user(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
    payload: std::result::Result<Json<api::UserDto>, JsonRejection>,
) -> Result<impl IntoResponse> {
    let Json(payload) = payload.context_bad_request("Invalid user")?;
    require_self_or_admin(user_id, &session)?;
    let mut user = db::User::get_by_id(
        &state
            .ctx
            .db,
        &user_id,
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("User not found"))?;
    let username = Username::try_new(payload.name)
        .map_err(|e| anyhow::anyhow!("{e}"))
        .context_bad_request("Invalid username")?;
    user.username = username.into_inner();
    if let Some(mut config) = payload.configuration {
        if force_default_view_order(
            &state
                .ctx
                .db,
        )
        .await
        {
            config.ordered_views = user
                .configuration
                .as_ref()
                .map(|c| {
                    c.ordered_views
                        .clone()
                })
                .unwrap_or_default();
        }
        config.keep_remux_extension_from(
            user.configuration
                .as_ref()
                .map(|c| &c.0),
        );
        user.configuration = Some(sqlx::types::Json(config));
    }
    let languages_before = active_metadata_languages(&state).await;
    user.save(
        &state
            .ctx
            .db,
    )
    .await?;
    let _ = state
        .ctx
        .ws_tx
        .send(WsEvent::UserUpdated(user_id));
    Ok(StatusCode::NO_CONTENT.into_response())
}

// ===== Route aliases (same handler, different path) =====

#[get("/users/public")]
pub async fn users_public() -> Result<impl IntoResponse> {
    Ok(Json::<Vec<api::UserDto>>(vec![]).into_response())
}

#[get("/users/{user_id}")]
pub async fn users_get_by_id(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(user_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    if user_id
        == session
            .user
            .id
    {
        return Ok(Json(
            user_dto(
                &state
                    .ctx
                    .db,
                &state
                    .ctx
                    .config
                    .data_dir,
                session.user,
            )
            .await?,
        )
        .into_response());
    }
    if !session
        .user
        .is_admin
    {
        return Err(anyhow::anyhow!("Forbidden").context_unauthorized("forbidden"));
    }
    let user = db::User::get_by_id(
        &state
            .ctx
            .db,
        &user_id,
    )
    .await?
    .ok_or_else(|| {
        anyhow::anyhow!("User not found").context_not_found("user not found")
    })?;
    Ok(Json(
        user_dto(
            &state
                .ctx
                .db,
            &state
                .ctx
                .config
                .data_dir,
            user,
        )
        .await?,
    )
    .into_response())
}

#[get("/users/{user_id}/items/{id}")]
pub async fn users_items_get(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((_user_id, id)): Path<(Uuid, Uuid)>,
    Query(q): Query<api::GetItemsQuery>,
    Query(single): Query<super::items::SingleItemQuery>,
) -> Result<impl IntoResponse> {
    return Ok(Json(
        item(
            state,
            session,
            id,
            q.fields
                .as_deref(),
            !single.remux_skip_sources,
        )
        .await?
        .context_not_found("item not found")?,
    )
    .into_response());
}

#[get("/users/{user_id}/items")]
pub async fn users_items(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<api::GetItemsQuery>,
) -> Result<impl IntoResponse> {
    items(State(state), session, Query(q)).await
}

#[get("/users/{user_id}/items/latest")]
pub async fn users_items_latest(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<api::GetItemsQuery>,
) -> Result<impl IntoResponse> {
    items_flat(State(state), session, Query(q)).await
}

#[get("/userviews")]
pub async fn userviews(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let library_filter = db::MediaFilter {
        kind: Some(vec![db::MediaKind::Collection, db::MediaKind::Folder]),
        promoted: Some(true),
        exclude_childless: true,
        sort_by: vec![api::ItemSortBy::DisplayOrder],
        sort_order: vec![api::SortOrder::Ascending],
        policy_filter: session
            .user
            .policy
            .as_ref()
            .and_then(|p| {
                p.filter_rules
                    .as_ref()
            })
            .cloned(),
        ..Default::default()
    };
    let channel_filter = db::MediaFilter {
        kind: Some(vec![db::MediaKind::TvChannel]),
        enabled: Some(true),
        // Result is only tested with `is_empty()` (to decide whether to inject
        // the Live TV view), so one row answers the question. Currently cheap
        // here because no channels are enabled, but without the limit this
        // silently becomes a full channel scan the moment any are — the same
        // trap that made `/livetv/info` take 334 ms.
        limit: Some(1),
        ..Default::default()
    };
    let (library_result, channel_result) = tokio::join!(
        db::Media::get_by_filter(
            &state
                .ctx
                .db,
            &library_filter
        ),
        db::Media::get_by_filter(
            &state
                .ctx
                .db,
            &channel_filter
        ),
    );

    let libraries = library_result?.records;

    let mut items = libraries
        .into_iter()
        .map(|m| api::db_media_to_item(m, false, &db::Translations::none()))
        .collect::<Vec<api::BaseItemDto>>();

    // Inject a synthetic Live TV view if any enabled channels exist
    if has_channels {
        items.push(livetv_view_item());
    }

    let count = items.len() as i64;
    let result = ItemsQueryResultBuilder::with_dtos(session, items, count)
        .with_client_patches()
        .build(
            &state
                .ctx
                .db,
        )
        .await;
    Ok(Json(api::BaseItemDtoQueryResult {
        items: result.items,
        total_record_count: result.total_count,
        ..Default::default()
    }))
}

#[get("/userviews/groupingoptions")]
pub async fn userviews_groupingoptions(
    State(state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let filter = db::MediaFilter {
        kind: Some(vec![db::MediaKind::Collection, db::MediaKind::Folder]),
        promoted: Some(true),
        ..Default::default()
    };
    let items = db::Media::get_by_filter(
        &state
            .ctx
            .db,
        &filter,
    )
    .await?
    .records
    .into_iter()
    .map(|m| remux_sdks::remux::SpecialViewOptionDto {
        name: Some(
            m.title
                .clone(),
        ),
        id: Some(m.id.to_string()),
    })
    .collect::<Vec<_>>();

    Ok(Json(items))
}

#[get("/users/{user_id}/views")]
pub async fn users_views(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    userviews(State(state), session).await
}

async fn resume_items(
    state: AppState,
    session: auth::AuthSession,
    mut q: api::GetItemsQuery,
) -> Result<impl IntoResponse> {
    q.user_id = Some(
        session
            .user
            .id,
    );
    q.filters = Some(vec![api::ItemFilter::IsResumable]);
    let limit = *q
        .limit
        .get_or_insert(50);
    let start = q
        .start_index
        .unwrap_or(0);
    q.sort_by
        .get_or_insert(vec![api::ItemSortBy::DatePlayed]);
    q.sort_order
        .get_or_insert(vec![api::SortOrder::Descending]);
    let config = db::Settings::get_config_or_default(
        &state
            .ctx
            .db,
    )
    .await;
    let unified = config
        .enable_next_up_in_continue_watching
        .unwrap_or(false)
        && q.get_requested_item_types()
            .contains(&api::MediaType::Episode);
    let mut query = q.clone();
    if unified {
        query.start_index = None;
        query.limit = Some(start.saturating_add(limit));
        // The merged feed uses activity order, so the bounded prefix must too.
        query.sort_by = Some(vec![api::ItemSortBy::DatePlayed]);
        query.sort_order = Some(vec![api::SortOrder::Descending]);
    }
    let result = get_items(state.clone(), session.clone(), query, true)
        .await?
        .with_permissions()
        .with_client_patches()
        .build(
            &state
                .ctx
                .db,
        )
        .await;
    let mut total = result.total_count;
    let mut items = result.items;
    if unified {
        let represented = db::Media::resumable_series_ids(
            &state
                .ctx
                .db,
            session
                .user
                .id,
        )
        .await?;
        let mut query = q.clone();
        query.enable_resumable = Some(false);
        let now = chrono::Utc::now();
        let candidates = next_up_candidates(&state, &session, &query).await?;
        let activity: HashMap<Uuid, chrono::DateTime<chrono::Utc>> = candidates
            .into_iter()
            .filter(|(media, _)| {
                media
                    .released_at
                    .is_some_and(|date| date.and_utc() <= now)
                    && media
                        .grandparent_id
                        .is_some_and(|id| !represented.contains(&id))
                    && q.ids
                        .as_ref()
                        .is_none_or(|ids| ids.contains(&media.id))
            })
            .map(|(media, date)| (media.id, date))
            .collect();
        if !activity.is_empty() {
            // Reuse normal request scope, policy, user data and image handling.
            query.ids = Some(
                activity
                    .keys()
                    .copied()
                    .collect(),
            );
            query.filters = None;
            // DatePlayed queries start from playback history and omit untouched
            // episodes. Ordering is applied after the merge, not during lookup.
            query.sort_by = Some(vec![api::ItemSortBy::IndexNumber]);
            query.sort_order = Some(vec![api::SortOrder::Ascending]);
            query.include_item_types = Some(vec![api::MediaType::Episode]);
            query.start_index = None;
            query.limit = Some(activity.len() as u32);
            query.strict_item_filters = true;
            if let Some(term) = query
                .search_term
                .as_mut()
            {
                if !term.starts_with("local:") {
                    *term = format!("local:{term}");
                }
            }
            let next_up = get_items(state.clone(), session, query, false)
                .await?
                .with_permissions()
                .with_client_patches()
                .build(
                    &state
                        .ctx
                        .db,
                )
                .await
                .items;
            if q.enable_total_record_count
                .unwrap_or(true)
            {
                total += next_up.len() as i64;
            }
            items.extend(next_up);
        }
        items.sort_by_key(|item| {
            std::cmp::Reverse((
                activity
                    .get(&item.id)
                    .copied()
                    .or_else(|| {
                        item.user_data
                            .as_ref()
                            .and_then(|data| data.last_played_date)
                    }),
                item.id,
            ))
        });
        items = items
            .into_iter()
            .skip(start as usize)
            .take(limit as usize)
            .collect();
    }
    Ok(Json(serde_json::json!({
        "Items": super::items::serialize_item_list(&items, q.fields.as_deref()),
        "TotalRecordCount": total,
        "StartIndex": start,
    })))
}

#[get("/users/{user_id}/items/resume")]
pub async fn users_items_resume(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<api::GetItemsQuery>,
) -> Result<impl IntoResponse> {
    resume_items(state, session, q).await
}

#[get("/users/{user_id}/items/similar")]
pub async fn users_items_similar(
    State(state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    mock_items(State(state)).await
}

#[get("/users/{user_id}/intros")]
pub async fn users_intros(
    State(_state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(api::BaseItemDtoQueryResult::default()))
}

#[get("/users/{user_id}/items/{id}/intros")]
pub async fn users_items_intros(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((_user_id, id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse> {
    crate::api::intro::get_intros_inner(state, session, id).await
}

#[get("/users/{user_id}/items/{id}/localtrailers")]
pub async fn users_items_local_trailers(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((_user_id, id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse> {
    crate::api::items::local_trailers_inner(state, session, id).await
}

#[get("/useritems/resume")]
pub async fn useritems_resume(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<api::GetItemsQuery>,
) -> Result<impl IntoResponse> {
    resume_items(state, session, q).await
}

#[post("/users/forgotpassword")]
pub async fn forgot_password() -> impl IntoResponse {
    Json(serde_json::json!({
        "Action": "ContactAdmin",
        "PinFile": null,
        "PinExpirationDate": null,
    }))
}

// ===== User avatar endpoints =====

fn avatar_path(data_dir: &std::path::Path, user_id: &Uuid) -> std::path::PathBuf {
    data_dir
        .join("meta")
        .join("avatars")
        .join(user_id.to_string())
}

pub fn user_has_avatar(data_dir: &std::path::Path, user_id: &Uuid) -> bool {
    avatar_path(data_dir, user_id).exists()
}

async fn upload_avatar_for(
    data_dir: &std::path::Path,
    user_id: &Uuid,
    image: crate::api::image::JellyfinImage,
) -> anyhow::Result<()> {
    let path = avatar_path(data_dir, user_id);
    tokio::fs::create_dir_all(
        path.parent()
            .unwrap(),
    )
    .await
    .context("failed to create avatars directory")?;
    tokio::fs::write(&path, &image.bytes)
        .await
        .context("failed to write avatar file")?;
    Ok(())
}

async fn delete_avatar_for(
    data_dir: &std::path::Path,
    user_id: &Uuid,
) -> anyhow::Result<()> {
    let path = avatar_path(data_dir, user_id);
    if path.exists() {
        tokio::fs::remove_file(&path)
            .await
            .context("failed to delete avatar file")?;
    }
    Ok(())
}

async fn serve_avatar_for(
    data_dir: std::path::PathBuf,
    user_id: Uuid,
) -> Result<impl IntoResponse> {
    let path = avatar_path(&data_dir, &user_id);
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|_| {
            anyhow::anyhow!("avatar not found").context_not_found("avatar not found")
        })?;
    let content_type = crate::api::image::detect_content_type(&bytes);
    Ok(([(header::CONTENT_TYPE, content_type)], bytes).into_response())
}

// --- GET (no auth required — matches Jellyfin behaviour) ---

#[derive(Deserialize)]
pub struct UserImageQuery {
    #[serde(rename = "userId", alias = "user_id")]
    user_id: Option<Uuid>,
    tag: Option<String>,
}

#[get("/userimage")]
pub async fn get_user_image(
    State(state): State<AppState>,
    Query(q): Query<UserImageQuery>,
) -> Result<impl IntoResponse> {
    let uid = q
        .user_id
        .or_else(|| {
            q.tag
                .as_deref()
                .and_then(|t| Uuid::parse_str(t).ok())
        })
        .context_bad_request("userId required")?;
    serve_avatar_for(
        state
            .ctx
            .config
            .data_dir
            .clone(),
        uid,
    )
    .await
}

#[get("/users/{user_id}/images/{image_type}")]
pub async fn get_user_image_by_id(
    State(state): State<AppState>,
    Path((user_id, _image_type)): Path<(Uuid, String)>,
) -> Result<impl IntoResponse> {
    serve_avatar_for(
        state
            .ctx
            .config
            .data_dir
            .clone(),
        user_id,
    )
    .await
}

#[get("/users/{user_id}/images/{image_type}/{index}")]
pub async fn get_user_image_by_id_indexed(
    State(state): State<AppState>,
    Path((user_id, _image_type, _index)): Path<(Uuid, String, usize)>,
) -> Result<impl IntoResponse> {
    serve_avatar_for(
        state
            .ctx
            .config
            .data_dir
            .clone(),
        user_id,
    )
    .await
}

// --- POST (upload) ---

#[post("/userimage")]
pub async fn upload_user_image(
    State(state): State<AppState>,
    session: auth::AuthSession,
    image: crate::api::image::JellyfinImage,
) -> Result<impl IntoResponse> {
    upload_avatar_for(
        &state
            .ctx
            .config
            .data_dir,
        &session
            .user
            .id,
        image,
    )
    .await
    .context_internal("failed to save avatar")?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[post("/users/{user_id}/images/{image_type}")]
pub async fn upload_user_image_legacy(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Path((user_id, _image_type)): Path<(Uuid, String)>,
    image: crate::api::image::JellyfinImage,
) -> Result<impl IntoResponse> {
    upload_avatar_for(
        &state
            .ctx
            .config
            .data_dir,
        &user_id,
        image,
    )
    .await
    .context_internal("failed to save avatar")?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[post("/users/{user_id}/images/{image_type}/{index}")]
pub async fn upload_user_image_indexed(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Path((user_id, _image_type, _index)): Path<(Uuid, String, usize)>,
    image: crate::api::image::JellyfinImage,
) -> Result<impl IntoResponse> {
    upload_avatar_for(
        &state
            .ctx
            .config
            .data_dir,
        &user_id,
        image,
    )
    .await
    .context_internal("failed to save avatar")?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

// --- DELETE ---

#[delete("/userimage")]
pub async fn delete_user_image(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    delete_avatar_for(
        &state
            .ctx
            .config
            .data_dir,
        &session
            .user
            .id,
    )
    .await
    .context_internal("failed to delete avatar")?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[delete("/users/{user_id}/images/{image_type}")]
pub async fn delete_user_image_legacy(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Path((user_id, _image_type)): Path<(Uuid, String)>,
) -> Result<impl IntoResponse> {
    delete_avatar_for(
        &state
            .ctx
            .config
            .data_dir,
        &user_id,
    )
    .await
    .context_internal("failed to delete avatar")?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[delete("/users/{user_id}/images/{image_type}/{index}")]
pub async fn delete_user_image_indexed(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Path((user_id, _image_type, _index)): Path<(Uuid, String, usize)>,
) -> Result<impl IntoResponse> {
    delete_avatar_for(
        &state
            .ctx
            .config
            .data_dir,
        &user_id,
    )
    .await
    .context_internal("failed to delete avatar")?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

// ── Auth providers (stubs) ──────────────────────────────────────────────────

#[get("/auth/providers")]
pub async fn get_auth_providers(
    State(_state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(Vec::<serde_json::Value>::new()))
}

#[get("/auth/passwordresetproviders")]
pub async fn get_password_reset_providers(
    State(_state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    Ok(Json(Vec::<serde_json::Value>::new()))
}

#[cfg(test)]
mod e2e_tests {
    use super::*;
    use crate::integration_test::{
        AUTH_HEADER, auth_header_with_token, authenticated_server, insert_test_source,
        new_test_server,
    };
    use http::header::HeaderValue;
    use serde_json::json;

    #[tokio::test]
    async fn unified_resume_regression() {
        use crate::api::shows::test::{insert_series_with_episodes, insert_state};
        use chrono::{Duration, Utc};
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let mut user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();
        let now = Utc::now().naive_utc();
        let (mut series, mut next) =
            insert_series_with_episodes(db, "Next", &["N1", "N2"]).await;
        let (_, mut rewatch) =
            insert_series_with_episodes(db, "Rewatch", &["R1", "R2"]).await;
        let (_, mut future) =
            insert_series_with_episodes(db, "Future", &["F1", "F2"]).await;
        for ep in next
            .iter_mut()
            .chain(rewatch.iter_mut())
            .chain(future.iter_mut())
        {
            ep.released_at = Some(now - Duration::days(30));
            ep.save(db)
                .await
                .unwrap();
        }
        // This future premiere must be excluded despite a past digital date.
        future[1].released_at = Some(now + Duration::days(10));
        future[1]
            .save(db)
            .await
            .unwrap();
        let mut movie = db::Media {
            id: Uuid::new_v4(),
            title: "Resume movie".into(),
            kind: db::MediaKind::Movie,
            external_ids: db::ExternalIds {
                imdb: Some(
                    db::NonEmptyString::try_new("tt1234567".to_string()).unwrap(),
                ),
                ..Default::default()
            },
            released_at: Some(now - Duration::days(30)),
            ..Default::default()
        };
        movie
            .save(db)
            .await
            .unwrap();
        for (id, count, position, date) in [
            (next[0].id, 1, 0, now),
            (rewatch[0].id, 1, 100, now - Duration::days(20)),
            (future[0].id, 1, 0, now),
            (movie.id, 0, 100, now - Duration::days(1)),
        ] {
            insert_state(db, user.id, id, count, position, Some(date), Some(date))
                .await;
        }

        // Default-off path already paginates in the database.
        let response = server
            .get("/users/me/items/resume?StartIndex=1&Limit=1")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .await;
        response.assert_status_ok();
        let body: serde_json::Value = response.json();
        assert_eq!(
            body["Items"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            body["Items"][0]["Id"],
            rewatch[0]
                .id
                .simple()
                .to_string()
        );

        let mut config = db::Settings::get_config_or_default(db).await;
        config.enable_next_up_in_continue_watching = Some(true);
        config.filter_by_digital_release_date = false;
        db::Settings::set_config(db, &config)
            .await
            .unwrap();

        // A genuinely untouched episode has no user_media_state row at all.
        let response = server.get("/users/me/items/resume?Limit=12&Recursive=true&Fields=PrimaryImageAspectRatio&ImageTypeLimit=1&EnableImageTypes=Primary%2CBackdrop%2CThumb&EnableTotalRecordCount=false&MediaTypes=Video")
            .add_header(http::header::AUTHORIZATION, auth.clone()).await;
        response.assert_status_ok();
        let body: serde_json::Value = response.json();
        assert_eq!(
            body["Items"][0]["Id"],
            next[1]
                .id
                .simple()
                .to_string()
        );
        assert_eq!(body["TotalRecordCount"], 0);

        insert_state(db, user.id, next[1].id, 0, 0, None, None).await;
        sqlx::query("UPDATE user_media_state SET favorite = 1 WHERE user_id = ? AND media_id = ?")
            .bind(user.id).bind(next[1].id).execute(db).await.unwrap();

        // Sorting, bounded-page dedup, scope, user data and actual premiere gating.
        for (query, expected) in [
            ("Limit=1".to_string(), vec![next[1].id]),
            ("StartIndex=1&Limit=1".to_string(), vec![movie.id]),
            (
                "Limit=10".to_string(),
                vec![next[1].id, movie.id, rewatch[0].id],
            ),
            (format!("SeriesId={}", series.id), vec![next[1].id]),
            (
                format!("ParentId={}&Recursive=true", series.id),
                vec![next[1].id],
            ),
            ("IsFavorite=true".to_string(), vec![next[1].id]),
            ("IncludeItemTypes=Movie".to_string(), vec![movie.id]),
        ] {
            let response = server
                .get(&format!("/users/me/items/resume?{query}"))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .await;
            response.assert_status_ok();
            let body: serde_json::Value = response.json();
            let items = body["Items"]
                .as_array()
                .unwrap();
            let ids: Vec<&str> = items
                .iter()
                .map(|item| {
                    item["Id"]
                        .as_str()
                        .unwrap()
                })
                .collect();
            assert_eq!(
                ids,
                expected
                    .iter()
                    .map(|id| id
                        .simple()
                        .to_string())
                    .collect::<Vec<_>>(),
                "{query}"
            );
            if query == "Limit=1" {
                assert_eq!(body["TotalRecordCount"], 3);
            }
            for item in items {
                if item["Id"]
                    == next[1]
                        .id
                        .simple()
                        .to_string()
                {
                    assert_eq!(item["UserData"]["IsFavorite"], true);
                    assert_eq!(item["SeriesName"], "Next");
                }
            }
        }

        // Hide only the aggregate Next Up row.
        for (url, count) in [
            ("/shows/nextup".to_string(), 0),
            (format!("/shows/nextup?SeriesId={}", series.id), 1),
        ] {
            let response = server
                .get(&url)
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .await;
            response.assert_status_ok();
            assert_eq!(
                response.json::<serde_json::Value>()["Items"]
                    .as_array()
                    .unwrap()
                    .len(),
                count
            );
        }

        // A previously watched series can become hidden by an updated policy.
        series.certification_age = Some(18);
        series
            .save(db)
            .await
            .unwrap();
        let mut policy = user
            .policy
            .as_ref()
            .map(|p| {
                p.0.clone()
            })
            .unwrap_or_default();
        policy.max_parental_rating = Some(13);
        user.policy = Some(sqlx::types::Json(policy));
        user.save(db)
            .await
            .unwrap();
        let response = server
            .get(&format!("/users/me/items/resume?SeriesId={}", series.id))
            .add_header(http::header::AUTHORIZATION, auth)
            .await;
        response.assert_status_ok();
        assert!(
            response.json::<serde_json::Value>()["Items"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_authenticate_valid_credentials() {
        let (server, _ctx) = new_test_server()
            .await
            .unwrap();

        let resp = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "test", "Pw": "test" }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert!(
            body["AccessToken"]
                .as_str()
                .is_some_and(|t| !t.is_empty())
        );
        assert_eq!(body["User"]["Name"], "test");
    }

    #[tokio::test]
    async fn test_authenticate_valid_credentials_with_trailing_slash() {
        let (server, _ctx) = new_test_server()
            .await
            .unwrap();

        let resp = server
            .post("/users/authenticatebyname/")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "test", "Pw": "test" }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert!(
            body["AccessToken"]
                .as_str()
                .is_some_and(|token| !token.is_empty())
        );
        assert_eq!(body["User"]["Name"], "test");
    }

    #[tokio::test]
    async fn test_authenticate_wrong_password() {
        let (server, _ctx) = new_test_server()
            .await
            .unwrap();

        let resp = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "test", "Pw": "wrongpassword" }))
            .expect_failure()
            .await;

        resp.assert_status_unauthorized();
    }

    #[tokio::test]
    async fn test_authenticate_unknown_user() {
        let (server, _ctx) = new_test_server()
            .await
            .unwrap();

        let resp = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "nobody", "Pw": "test" }))
            .expect_failure()
            .await;

        resp.assert_status_unauthorized();
    }

    #[tokio::test]
    async fn test_update_display_preferences() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // POST to save display preferences
        let resp = server
            .post("/displaypreferences/usersettings")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .add_query_params(&[("userId", ""), ("client", "emby")])
            .json(&json!({
                "Id": "usersettings",
                "SortBy": "SortName",
                "RememberIndexing": false,
                "PrimaryImageHeight": 250,
                "PrimaryImageWidth": 250,
                "ScrollDirection": "Horizontal",
                "ShowBackdrop": true,
                "RememberSorting": false,
                "SortOrder": "Ascending",
                "ShowSidebar": false,
                "Client": "emby",
                "CustomPrefs": {
                    "chromecastVersion": "stable",
                    "skipForwardLength": "30000",
                    "skipBackLength": "10000",
                    "enableNextVideoInfoOverlay": "True",
                    "tvhome": "",
                    "dashboardTheme": ""
                }
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);

        // GET to verify the saved preferences are returned
        let resp = server
            .get("/displaypreferences/usersettings")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .add_query_params(&[("userId", ""), ("client", "emby")])
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(body["SortBy"], "SortName");
        assert_eq!(body["ShowBackdrop"], true);
        assert_eq!(body["ScrollDirection"], "Horizontal");
        assert_eq!(body["SortOrder"], "Ascending");
        assert_eq!(body["CustomPrefs"]["chromecastVersion"], "stable");
    }

    #[tokio::test]
    async fn display_preferences_are_kept_per_user() {
        let (server, _ctx, token) = authenticated_server().await;
        let admin = auth_header_with_token(&token);

        server
            .post("/users/new")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&admin).unwrap(),
            )
            .json(&json!({ "Name": "other", "Password": "pw" }))
            .await;
        let login = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "other", "Pw": "pw" }))
            .await;
        let other = auth_header_with_token(
            login.json::<serde_json::Value>()["AccessToken"]
                .as_str()
                .unwrap(),
        );

        // Both save the same id; the second save must not take the first one's row.
        for (auth, first) in [(&admin, "resume"), (&other, "smalllibrarytiles")] {
            server
                .post("/displaypreferences/usersettings")
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(auth).unwrap(),
                )
                .add_query_params(&[("client", "emby")])
                .json(&json!({
                    "Id": "usersettings",
                    "RememberIndexing": false,
                    "PrimaryImageHeight": 250,
                    "PrimaryImageWidth": 250,
                    "ScrollDirection": "Horizontal",
                    "ShowBackdrop": true,
                    "RememberSorting": false,
                    "SortOrder": "Ascending",
                    "ShowSidebar": false,
                    "Client": "emby",
                    "CustomPrefs": { "homesection0": first }
                }))
                .await
                .assert_status(StatusCode::NO_CONTENT);
        }

        for (auth, first) in [(&admin, "resume"), (&other, "smalllibrarytiles")] {
            let body: serde_json::Value = server
                .get("/displaypreferences/usersettings")
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(auth).unwrap(),
                )
                .add_query_params(&[("client", "emby")])
                .await
                .json();
            assert_eq!(body["CustomPrefs"]["homesection0"], first);
        }
    }

    #[tokio::test]
    async fn test_update_user_configuration() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Get user ID from /users/me
        let resp = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let user: serde_json::Value = resp.json();
        let user_id = user["Id"]
            .as_str()
            .unwrap();

        // POST user configuration
        let resp = server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "PlayDefaultAudioTrack": true,
                "SubtitleLanguagePreference": "eng",
                "DisplayMissingEpisodes": false,
                "SubtitleMode": "Default",
                "EnableLocalPassword": false,
                "HidePlayedInLatest": true,
                "RememberAudioSelections": true,
                "RememberSubtitleSelections": true,
                "EnableNextEpisodeAutoPlay": true,
                "DisplayCollectionsView": false
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);

        // GET user again to verify configuration was persisted
        let resp = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let user: serde_json::Value = resp.json();
        assert_eq!(user["Configuration"]["SubtitleLanguagePreference"], "eng");
        assert_eq!(user["Configuration"]["EnableNextEpisodeAutoPlay"], true);
        assert_eq!(user["Configuration"]["HidePlayedInLatest"], true);
    }

    #[tokio::test]
    async fn test_update_user_configuration_jellyfin_sdk_route() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let user: serde_json::Value = resp.json();
        let user_id = user["Id"]
            .as_str()
            .unwrap();

        // POST via the Jellyfin SDK-compatible route with userId query param
        let resp = server
            .post("/users/configuration")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .add_query_params(&[("userId", user_id)])
            .json(&json!({
                "PlayDefaultAudioTrack": true,
                "SubtitleLanguagePreference": "fre",
                "DisplayMissingEpisodes": false,
                "SubtitleMode": "Default",
                "EnableLocalPassword": false,
                "HidePlayedInLatest": false,
                "RememberAudioSelections": true,
                "RememberSubtitleSelections": true,
                "EnableNextEpisodeAutoPlay": false,
                "DisplayCollectionsView": true
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);

        // Verify configuration was persisted
        let resp = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let user: serde_json::Value = resp.json();
        assert_eq!(user["Configuration"]["SubtitleLanguagePreference"], "fre");
        assert_eq!(user["Configuration"]["DisplayCollectionsView"], true);
    }

    /// Continue Watching must return items ordered most-recently-played first (issue #19).
    #[tokio::test]
    async fn test_resume_items_ordered_by_last_played_at() {
        let (server, ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Create two distinct media items.
        let older = insert_test_source(&ctx.0).await;
        let newer = insert_test_source(&ctx.0).await;

        // Resolve the test user.
        let user = db::User::get_by_username(
            &ctx.0
                .db,
            "test",
        )
        .await
        .unwrap()
        .unwrap();

        // Insert user_media_state rows with explicit last_played_at so the
        // ordering is deterministic regardless of wall-clock speed.
        sqlx::query(
            "INSERT INTO user_media_state (user_id, media_id, playback_position, last_played_at) \
             VALUES (?1, ?2, 60, '2026-01-01T10:00:00Z'), (?1, ?3, 60, '2026-01-01T11:00:00Z')",
        )
        .bind(user.id)
        .bind(older.id)
        .bind(newer.id)
        .execute(&ctx.0.db)
        .await
        .unwrap();

        let resp = server
            .get("/users/me/items/resume")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let items = body["Items"]
            .as_array()
            .unwrap();
        assert_eq!(items.len(), 2, "both in-progress items must appear");
        // newer (11:00) must be first, older (10:00) second
        assert_eq!(
            items[0]["Id"]
                .as_str()
                .unwrap(),
            newer
                .id
                .simple()
                .to_string(),
            "most-recently-played item must be first"
        );
        assert_eq!(
            items[1]["Id"]
                .as_str()
                .unwrap(),
            older
                .id
                .simple()
                .to_string(),
            "least-recently-played item must be second"
        );
    }

    /// A previously fully-watched item (play_count > 0) that is being re-watched
    /// mid-stream must appear in Continue Watching.
    #[tokio::test]
    async fn resume_includes_rewatched_items() {
        let (server, ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let media = insert_test_source(&ctx.0).await;

        let user = db::User::get_by_username(
            &ctx.0
                .db,
            "test",
        )
        .await
        .unwrap()
        .unwrap();

        // Simulate a re-watch: play_count=1 (fully watched before),
        // playback_position=120 (stopped mid-stream this time).
        sqlx::query(
            "INSERT INTO user_media_state \
             (user_id, media_id, play_count, playback_position, last_played_at) \
             VALUES (?, ?, 1, 120, '2026-01-01T12:00:00Z')",
        )
        .bind(user.id)
        .bind(media.id)
        .execute(
            &ctx.0
                .db,
        )
        .await
        .unwrap();

        let resp = server
            .get("/users/me/items/resume")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let items = body["Items"]
            .as_array()
            .unwrap();
        assert_eq!(
            items.len(),
            1,
            "re-watched item with playback_position > 0 must appear in Continue Watching"
        );
        assert_eq!(
            items[0]["Id"]
                .as_str()
                .unwrap(),
            media
                .id
                .simple()
                .to_string(),
        );
    }

    /// Marking a season as played must not mark unreleased episodes when the
    /// release-date filter is enabled.
    #[tokio::test]
    async fn mark_season_played_skips_unreleased_episodes() {
        use chrono::Utc;

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let db = &guard
            .0
            .db;

        let cfg = api::ServerConfiguration {
            filter_by_digital_release_date: true,
            digital_release_buffer_days: 0,
            ..Default::default()
        };
        db::Settings::set_config(db, &cfg)
            .await
            .unwrap();

        let now = Utc::now().naive_utc();
        let future = now + chrono::Duration::days(30);

        let mut series = db::Media {
            id: uuid::Uuid::from(&db::MediaIdRaw {
                kind: db::MediaKind::Series,
                external_ids: db::ExternalIds {
                    imdb: db::NonEmptyString::try_new("tt_msp_001".to_string()).ok(),
                    ..Default::default()
                },
                season: None,
                episode: None,
            }),
            title: "TestSeries".to_string(),
            kind: db::MediaKind::Series,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt_msp_001".to_string()).ok(),
                ..Default::default()
            },
            ..Default::default()
        };
        series
            .save(db)
            .await
            .unwrap();

        let season_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:1", series.id),
        );
        let mut season = db::Media {
            id: season_id,
            title: "Season 1".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(1),
            ..Default::default()
        };
        season
            .save(db)
            .await
            .unwrap();

        let make_ep = |n: u32, released_at: Option<chrono::NaiveDateTime>| db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:{n}", season_id),
            ),
            title: format!("Ep{n}"),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(season.id),
            parent_idx: Some(1),
            idx: Some(n as i64),
            digital_released_at: released_at,
            ..Default::default()
        };

        let mut ep1 = make_ep(1, Some(now - chrono::Duration::days(7)));
        ep1.save(db)
            .await
            .unwrap();
        let mut ep2 = make_ep(2, Some(future));
        ep2.save(db)
            .await
            .unwrap();

        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();

        // Mark the season as played via the API.
        server
            .post(&format!("/users/{}/playeditems/{}", user.id, season.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        // ep1 (released) must be marked played.
        let ep1_state: Option<db::UserMediaState> = sqlx::query_as(
            "SELECT * FROM user_media_state WHERE user_id = ? AND media_id = ?",
        )
        .bind(user.id)
        .bind(ep1.id)
        .fetch_optional(db)
        .await
        .unwrap();
        assert!(
            ep1_state
                .map(|s| s.play_count > 0)
                .unwrap_or(false),
            "released episode must be marked played"
        );

        // ep2 (unreleased) must NOT be marked played.
        let ep2_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(ep2.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert_eq!(ep2_count, 0, "unreleased episode must not be marked played");
    }

    /// When all released episodes in a season are individually marked played,
    /// the season itself should cascade to played — even if an unreleased episode
    /// exists (it is excluded from the "unplayed count" check).
    #[tokio::test]
    async fn mark_episode_played_cascades_season_when_all_released_watched() {
        use chrono::Utc;

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let db = &guard
            .0
            .db;

        let cfg = api::ServerConfiguration {
            filter_by_digital_release_date: true,
            digital_release_buffer_days: 0,
            ..Default::default()
        };
        db::Settings::set_config(db, &cfg)
            .await
            .unwrap();

        let now = Utc::now().naive_utc();
        let future = now + chrono::Duration::days(30);

        let mut series = db::Media {
            id: uuid::Uuid::from(&db::MediaIdRaw {
                kind: db::MediaKind::Series,
                external_ids: db::ExternalIds {
                    imdb: db::NonEmptyString::try_new("tt_mec_001".to_string()).ok(),
                    ..Default::default()
                },
                season: None,
                episode: None,
            }),
            title: "CascadeSeries".to_string(),
            kind: db::MediaKind::Series,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt_mec_001".to_string()).ok(),
                ..Default::default()
            },
            ..Default::default()
        };
        series
            .save(db)
            .await
            .unwrap();

        let season_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:1", series.id),
        );
        let mut season = db::Media {
            id: season_id,
            title: "Season 1".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(1),
            ..Default::default()
        };
        season
            .save(db)
            .await
            .unwrap();

        let make_ep = |n: u32, released_at: Option<chrono::NaiveDateTime>| db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:{n}", season_id),
            ),
            title: format!("Ep{n}"),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(season.id),
            parent_idx: Some(1),
            idx: Some(n as i64),
            digital_released_at: released_at,
            ..Default::default()
        };

        let mut ep1 = make_ep(1, Some(now - chrono::Duration::days(7)));
        ep1.save(db)
            .await
            .unwrap();
        let mut ep2 = make_ep(2, Some(future));
        ep2.save(db)
            .await
            .unwrap();

        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();

        // Mark only ep1 (the single released episode) as played.
        server
            .post(&format!("/users/{}/playeditems/{}", user.id, ep1.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        // The season should cascade to played because all released episodes are watched.
        let season_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(season.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert_eq!(
            season_count, 1,
            "season should be marked played when all released episodes are watched"
        );

        // ep2 (unreleased) must still be unplayed.
        let ep2_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(ep2.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert_eq!(ep2_count, 0, "unreleased episode must remain unplayed");
    }

    /// Marking a whole series as played must not mark seasons that have no released
    /// episodes (e.g. a future season). Verified bug: `child_season_ids` had no threshold filter.
    #[tokio::test]
    async fn mark_series_played_skips_unreleased_seasons() {
        use chrono::Utc;

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let db = &guard
            .0
            .db;

        let cfg = api::ServerConfiguration {
            filter_by_digital_release_date: true,
            digital_release_buffer_days: 0,
            ..Default::default()
        };
        db::Settings::set_config(db, &cfg)
            .await
            .unwrap();

        let now = Utc::now().naive_utc();
        let future = now + chrono::Duration::days(30);
        let past = now - chrono::Duration::days(7);

        let mut series = db::Media {
            id: uuid::Uuid::from(&db::MediaIdRaw {
                kind: db::MediaKind::Series,
                external_ids: db::ExternalIds {
                    imdb: db::NonEmptyString::try_new("tt_mss_001".to_string()).ok(),
                    ..Default::default()
                },
                season: None,
                episode: None,
            }),
            title: "SkipUnreleasedSeries".to_string(),
            kind: db::MediaKind::Series,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt_mss_001".to_string()).ok(),
                ..Default::default()
            },
            ..Default::default()
        };
        series
            .save(db)
            .await
            .unwrap();

        let s1_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:1", series.id),
        );
        // Season 1 — has a released episode
        let mut s1 = db::Media {
            id: s1_id,
            title: "Season 1".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(1),
            ..Default::default()
        };
        s1.save(db)
            .await
            .unwrap();

        let mut ep1 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:1", s1_id),
            ),
            title: "S1E1".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(s1.id),
            parent_idx: Some(1),
            idx: Some(1),
            digital_released_at: Some(past),
            ..Default::default()
        };
        ep1.save(db)
            .await
            .unwrap();

        let s2_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:2", series.id),
        );
        // Season 2 — only has an unreleased episode
        let mut s2 = db::Media {
            id: s2_id,
            title: "Season 2".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(2),
            ..Default::default()
        };
        s2.save(db)
            .await
            .unwrap();

        let mut ep2 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:1", s2_id),
            ),
            title: "S2E1".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(s2.id),
            parent_idx: Some(2),
            idx: Some(1),
            digital_released_at: Some(future),
            ..Default::default()
        };
        ep2.save(db)
            .await
            .unwrap();

        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();

        server
            .post(&format!("/users/{}/playeditems/{}", user.id, series.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        // Season 1 must be marked played.
        let s1_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(s1.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert!(s1_count > 0, "released season must be marked played");

        // Season 2 must NOT be marked played.
        let s2_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(s2.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert_eq!(s2_count, 0, "unreleased season must not be marked played");

        // ep2 (unreleased) must NOT be marked played.
        let ep2_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(ep2.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert_eq!(ep2_count, 0, "unreleased episode must not be marked played");
    }

    /// After marking a whole series played, the series itself should show
    /// `unplayed_item_count = 0` when the release-date filter is active (unreleased
    /// episodes must not count toward the badge). Verified bug: the count query had
    /// no threshold filter.
    #[tokio::test]
    async fn mark_series_played_series_shows_as_watched() {
        use chrono::Utc;

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let db = &guard
            .0
            .db;

        let cfg = api::ServerConfiguration {
            filter_by_digital_release_date: true,
            digital_release_buffer_days: 0,
            ..Default::default()
        };
        db::Settings::set_config(db, &cfg)
            .await
            .unwrap();

        let now = Utc::now().naive_utc();
        let future = now + chrono::Duration::days(30);
        let past = now - chrono::Duration::days(7);

        let mut series = db::Media {
            id: uuid::Uuid::from(&db::MediaIdRaw {
                kind: db::MediaKind::Series,
                external_ids: db::ExternalIds {
                    imdb: db::NonEmptyString::try_new("tt_msw_001".to_string()).ok(),
                    ..Default::default()
                },
                season: None,
                episode: None,
            }),
            title: "SeriesWatchedTest".to_string(),
            kind: db::MediaKind::Series,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt_msw_001".to_string()).ok(),
                ..Default::default()
            },
            digital_released_at: Some(past),
            ..Default::default()
        };
        series
            .save(db)
            .await
            .unwrap();

        let s1_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:1", series.id),
        );
        let mut s1 = db::Media {
            id: s1_id,
            title: "Season 1".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(1),
            ..Default::default()
        };
        s1.save(db)
            .await
            .unwrap();

        let mut ep1 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:1", s1_id),
            ),
            title: "S1E1".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(s1.id),
            parent_idx: Some(1),
            idx: Some(1),
            digital_released_at: Some(past),
            ..Default::default()
        };
        ep1.save(db)
            .await
            .unwrap();

        // Unreleased episode in the same season
        let mut ep2 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:2", s1_id),
            ),
            title: "S1E2".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(s1.id),
            parent_idx: Some(1),
            idx: Some(2),
            digital_released_at: Some(future),
            ..Default::default()
        };
        ep2.save(db)
            .await
            .unwrap();

        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();

        server
            .post(&format!("/users/{}/playeditems/{}", user.id, series.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        // Fetch the series via get_by_filter with user state and release threshold.
        let threshold = cfg
            .release_date_threshold()
            .unwrap();
        let results = db::Media::get_by_filter(
            db,
            &db::MediaFilter {
                id: Some(vec![series.id]),
                include_user_state: true,
                user_id: Some(user.id),
                digital_released_before: Some(threshold),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let series_record = results
            .records
            .into_iter()
            .find(|m| m.id == series.id)
            .expect("series must be in result");

        assert_eq!(
            series_record.unplayed_item_count,
            Some(0),
            "unplayed_item_count must be 0 when unreleased episodes are excluded by threshold"
        );

        let played_at = series_record
            .user_state
            .as_ref()
            .and_then(|s| s.played_at);
        assert!(played_at.is_some(), "series must have played_at set");
    }

    /// Marking a season played should cascade to the series when all RELEASED seasons
    /// are watched — even if an unreleased season exists.
    /// Bug: `cascade_played_to_series` used `count_unplayed_children` with no threshold,
    /// so the unreleased season was counted as unplayed and cascade was suppressed.
    #[tokio::test]
    async fn mark_season_played_cascades_series_when_all_released_seasons_watched() {
        use chrono::Utc;

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let db = &guard
            .0
            .db;

        let cfg = api::ServerConfiguration {
            filter_by_digital_release_date: true,
            digital_release_buffer_days: 0,
            ..Default::default()
        };
        db::Settings::set_config(db, &cfg)
            .await
            .unwrap();

        let now = Utc::now().naive_utc();
        let future = now + chrono::Duration::days(30);
        let past = now - chrono::Duration::days(7);

        let mut series = db::Media {
            id: uuid::Uuid::from(&db::MediaIdRaw {
                kind: db::MediaKind::Series,
                external_ids: db::ExternalIds {
                    imdb: db::NonEmptyString::try_new("tt_msc_001".to_string()).ok(),
                    ..Default::default()
                },
                season: None,
                episode: None,
            }),
            title: "CascadeSeriesTest".to_string(),
            kind: db::MediaKind::Series,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt_msc_001".to_string()).ok(),
                ..Default::default()
            },
            ..Default::default()
        };
        series
            .save(db)
            .await
            .unwrap();

        let s1_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:1", series.id),
        );
        // Season 1 — has a released episode
        let mut s1 = db::Media {
            id: s1_id,
            title: "Season 1".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(1),
            ..Default::default()
        };
        s1.save(db)
            .await
            .unwrap();

        let mut ep1 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:1", s1_id),
            ),
            title: "S1E1".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(s1.id),
            parent_idx: Some(1),
            idx: Some(1),
            digital_released_at: Some(past),
            ..Default::default()
        };
        ep1.save(db)
            .await
            .unwrap();

        let s2_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:2", series.id),
        );
        // Season 2 — only has an unreleased episode (upcoming season)
        let mut s2 = db::Media {
            id: s2_id,
            title: "Season 2".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(2),
            ..Default::default()
        };
        s2.save(db)
            .await
            .unwrap();

        let mut ep2 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:1", s2_id),
            ),
            title: "S2E1".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(s2.id),
            parent_idx: Some(2),
            idx: Some(1),
            digital_released_at: Some(future),
            ..Default::default()
        };
        ep2.save(db)
            .await
            .unwrap();

        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();

        // Mark only Season 1 as played (not the series directly).
        server
            .post(&format!("/users/{}/playeditems/{}", user.id, s1.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        // The series must cascade to played because all released seasons are watched.
        let series_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(series.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert!(
            series_count > 0,
            "series must cascade to played when all released seasons are watched"
        );

        // Season 2 (unreleased) must remain unplayed.
        let s2_count: i64 =
            sqlx::query_scalar("SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?")
                .bind(user.id)
                .bind(s2.id)
                .fetch_optional(db)
                .await
                .unwrap()
                .unwrap_or(0);
        assert_eq!(s2_count, 0, "unreleased season must remain unplayed");
    }

    /// When a season is marked played with the filter active, an episode whose
    /// `digital_released_at` AND `released_at` are both NULL (anime, no TVDB air date)
    /// must NOT be marked played. Currently fails because the NULL date falls back to
    /// `'1900-01-01'` in `push_release_date_filter`, treating the episode as released.
    #[tokio::test]
    async fn null_air_date_episode_not_marked_played_when_season_marked() {
        use chrono::Utc;

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let db = &guard
            .0
            .db;

        let cfg = api::ServerConfiguration {
            filter_by_digital_release_date: true,
            digital_release_buffer_days: 0,
            ..Default::default()
        };
        db::Settings::set_config(db, &cfg)
            .await
            .unwrap();

        let now = Utc::now().naive_utc();

        let mut series = db::Media {
            id: uuid::Uuid::from(&db::MediaIdRaw {
                kind: db::MediaKind::Series,
                external_ids: db::ExternalIds {
                    imdb: db::NonEmptyString::try_new("tt_null_s_001".to_string()).ok(),
                    ..Default::default()
                },
                season: None,
                episode: None,
            }),
            title: "NullDateSeries".to_string(),
            kind: db::MediaKind::Series,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt_null_s_001".to_string()).ok(),
                ..Default::default()
            },
            ..Default::default()
        };
        series
            .save(db)
            .await
            .unwrap();

        let season_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:1", series.id),
        );
        let mut season = db::Media {
            id: season_id,
            title: "Season 1".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(1),
            ..Default::default()
        };
        season
            .save(db)
            .await
            .unwrap();

        let series_id = series.id;
        let make_ep =
            |n: u32, digital_released_at: Option<chrono::NaiveDateTime>| db::Media {
                id: crate::common::stable_media_uuid(
                    &db::MediaKind::Episode,
                    &format!("{}:{n}", season_id),
                ),
                title: format!("Ep{n}"),
                kind: db::MediaKind::Episode,
                grandparent_id: Some(series_id),
                parent_id: Some(season_id),
                parent_idx: Some(1),
                idx: Some(n as i64),
                digital_released_at,
                ..Default::default()
            };

        // ep1: released (past date)
        let mut ep1 = make_ep(1, Some(now - chrono::Duration::days(7)));
        ep1.save(db)
            .await
            .unwrap();

        // ep2: no air date at all — anime series where TVDB has no release date
        let mut ep2 = make_ep(2, None);
        ep2.save(db)
            .await
            .unwrap();

        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();

        server
            .post(&format!("/users/{}/playeditems/{}", user.id, season.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        let ep1_count: i64 = sqlx::query_scalar(
            "SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?",
        )
        .bind(user.id)
        .bind(ep1.id)
        .fetch_optional(db)
        .await
        .unwrap()
        .unwrap_or(0);
        assert!(ep1_count > 0, "released episode must be marked played");

        // ep2 has no air date — must be treated as unreleased and stay unplayed.
        let ep2_count: i64 = sqlx::query_scalar(
            "SELECT COALESCE(play_count, 0) FROM user_media_state WHERE user_id = ? AND media_id = ?",
        )
        .bind(user.id)
        .bind(ep2.id)
        .fetch_optional(db)
        .await
        .unwrap()
        .unwrap_or(0);
        assert_eq!(
            ep2_count, 0,
            "null-date episode (no TVDB air date) must not be marked played"
        );
    }

    /// With the release-date filter active, an episode with no air date (NULL
    /// `digital_released_at` and `released_at`) must not contribute to the series'
    /// `unplayed_item_count`. Currently fails because the NULL date collapses to
    /// `'1900-01-01'`, passing the threshold and being counted as unplayed.
    #[tokio::test]
    async fn null_air_date_episode_excluded_from_unplayed_count() {
        use chrono::Utc;

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let db = &guard
            .0
            .db;

        let cfg = api::ServerConfiguration {
            filter_by_digital_release_date: true,
            digital_release_buffer_days: 0,
            ..Default::default()
        };
        db::Settings::set_config(db, &cfg)
            .await
            .unwrap();

        let now = Utc::now().naive_utc();
        let mut series = db::Media {
            id: uuid::Uuid::from(&db::MediaIdRaw {
                kind: db::MediaKind::Series,
                external_ids: db::ExternalIds {
                    imdb: db::NonEmptyString::try_new("tt_null_uc_001".to_string())
                        .ok(),
                    ..Default::default()
                },
                season: None,
                episode: None,
            }),
            title: "NullDateCountSeries".to_string(),
            kind: db::MediaKind::Series,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt_null_uc_001".to_string()).ok(),
                ..Default::default()
            },
            digital_released_at: Some(now - chrono::Duration::days(365)),
            ..Default::default()
        };
        series
            .save(db)
            .await
            .unwrap();

        let season_id = crate::common::stable_media_uuid(
            &db::MediaKind::Season,
            &format!("{}:1", series.id),
        );
        let mut season = db::Media {
            id: season_id,
            title: "Season 1".to_string(),
            kind: db::MediaKind::Season,
            grandparent_id: Some(series.id),
            parent_id: Some(series.id),
            idx: Some(1),
            ..Default::default()
        };
        season
            .save(db)
            .await
            .unwrap();

        // ep1: released (past date)
        let mut ep1 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:1", season_id),
            ),
            title: "S1E1".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(season.id),
            parent_idx: Some(1),
            idx: Some(1),
            digital_released_at: Some(now - chrono::Duration::days(7)),
            ..Default::default()
        };
        ep1.save(db)
            .await
            .unwrap();

        // ep2: no air date at all — anime, TVDB has no release date
        let mut ep2 = db::Media {
            id: crate::common::stable_media_uuid(
                &db::MediaKind::Episode,
                &format!("{}:2", season_id),
            ),
            title: "S1E2".to_string(),
            kind: db::MediaKind::Episode,
            grandparent_id: Some(series.id),
            parent_id: Some(season.id),
            parent_idx: Some(1),
            idx: Some(2),
            digital_released_at: None,
            released_at: None,
            ..Default::default()
        };
        ep2.save(db)
            .await
            .unwrap();

        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();

        // Mark ep1 (the only released episode) as played via the API.
        server
            .post(&format!("/users/{}/playeditems/{}", user.id, ep1.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        // Fetch the series with the filter active — unplayed_item_count must be 0.
        let threshold = cfg
            .release_date_threshold()
            .unwrap();
        let results = db::Media::get_by_filter(
            db,
            &db::MediaFilter {
                id: Some(vec![series.id]),
                include_user_state: true,
                user_id: Some(user.id),
                digital_released_before: Some(threshold),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let series_record = results
            .records
            .into_iter()
            .find(|m| m.id == series.id)
            .expect("series must be in result");

        assert_eq!(
            series_record.unplayed_item_count,
            Some(0),
            "null-date episode must not be counted as unplayed when the release-date filter is active"
        );
    }

    // Regression: POST /Users/{userId}/Configuration was ignoring the path user_id and always
    // writing to the session user's own config. An admin updating another user's subtitle
    // preferences would silently overwrite their own instead.
    #[tokio::test]
    async fn user_configuration_admin_updates_other_user() {
        let (server, _ctx, admin_token) = authenticated_server().await;
        let admin_auth = auth_header_with_token(&admin_token);

        // Create a second non-admin user.
        let resp = server
            .post("/users/new")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&admin_auth).unwrap(),
            )
            .json(&json!({ "Name": "subtitleuser", "Password": "pass1234" }))
            .await;
        resp.assert_status_ok();
        let other: serde_json::Value = resp.json();
        let other_id = other["Id"]
            .as_str()
            .unwrap();

        // Admin updates the other user's subtitle preferences.
        let resp = server
            .post(&format!("/users/{}/configuration", other_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&admin_auth).unwrap(),
            )
            .json(&json!({
                "PlayDefaultAudioTrack": true,
                "SubtitleLanguagePreference": "fra",
                "SubtitleMode": "Always",
                "DisplayMissingEpisodes": false,
                "EnableLocalPassword": false,
                "HidePlayedInLatest": false,
                "RememberAudioSelections": false,
                "RememberSubtitleSelections": false,
                "EnableNextEpisodeAutoPlay": false,
                "DisplayCollectionsView": false
            }))
            .await;
        resp.assert_status(StatusCode::NO_CONTENT);

        // Authenticate as the other user and verify their config was updated.
        let resp = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "subtitleuser", "Pw": "pass1234" }))
            .await;
        resp.assert_status_ok();
        let other_token = resp.json::<serde_json::Value>()["AccessToken"]
            .as_str()
            .unwrap()
            .to_string();
        let other_auth = auth_header_with_token(&other_token);

        let resp = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&other_auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["Configuration"]["SubtitleLanguagePreference"], "fra",
            "admin update must write to target user, not to the admin's own config"
        );
        assert_eq!(body["Configuration"]["SubtitleMode"], "Always");
    }

    #[tokio::test]
    async fn user_configuration_non_admin_cannot_update_other_user() {
        let (server, _ctx, admin_token) = authenticated_server().await;
        let admin_auth = auth_header_with_token(&admin_token);

        // Get admin user ID.
        let resp = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&admin_auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let admin_id = resp.json::<serde_json::Value>()["Id"]
            .as_str()
            .unwrap()
            .to_string();

        // Create a non-admin user.
        let resp = server
            .post("/users/new")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&admin_auth).unwrap(),
            )
            .json(&json!({ "Name": "regularuser", "Password": "pass1234" }))
            .await;
        resp.assert_status_ok();

        let resp = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "regularuser", "Pw": "pass1234" }))
            .await;
        resp.assert_status_ok();
        let regular_token = resp.json::<serde_json::Value>()["AccessToken"]
            .as_str()
            .unwrap()
            .to_string();
        let regular_auth = auth_header_with_token(&regular_token);

        // Non-admin tries to update the admin's configuration — should be rejected.
        let resp = server
            .post(&format!("/users/{}/configuration", admin_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&regular_auth).unwrap(),
            )
            .json(&json!({
                "PlayDefaultAudioTrack": true,
                "SubtitleLanguagePreference": "deu",
                "SubtitleMode": "Default",
                "DisplayMissingEpisodes": false,
                "EnableLocalPassword": false,
                "HidePlayedInLatest": false,
                "RememberAudioSelections": false,
                "RememberSubtitleSelections": false,
                "EnableNextEpisodeAutoPlay": false,
                "DisplayCollectionsView": false
            }))
            .expect_failure()
            .await;
        resp.assert_status_unauthorized();
    }

    #[tokio::test]
    async fn user_configuration_user_updates_own() {
        let (server, _ctx, admin_token) = authenticated_server().await;
        let admin_auth = auth_header_with_token(&admin_token);

        // Create a non-admin user.
        let resp = server
            .post("/users/new")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&admin_auth).unwrap(),
            )
            .json(&json!({ "Name": "selfupdateuser", "Password": "pass1234" }))
            .await;
        resp.assert_status_ok();
        let created: serde_json::Value = resp.json();
        let self_id = created["Id"]
            .as_str()
            .unwrap();

        // Authenticate as the non-admin user.
        let resp = server
            .post("/users/authenticatebyname")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_static(AUTH_HEADER),
            )
            .json(&json!({ "Username": "selfupdateuser", "Pw": "pass1234" }))
            .await;
        resp.assert_status_ok();
        let self_token = resp.json::<serde_json::Value>()["AccessToken"]
            .as_str()
            .unwrap()
            .to_string();
        let self_auth = auth_header_with_token(&self_token);

        // Non-admin user updates their own configuration via the canonical route.
        let resp = server
            .post(&format!("/users/{}/configuration", self_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&self_auth).unwrap(),
            )
            .json(&json!({
                "PlayDefaultAudioTrack": true,
                "SubtitleLanguagePreference": "jpn",
                "SubtitleMode": "Always",
                "DisplayMissingEpisodes": true,
                "EnableLocalPassword": false,
                "HidePlayedInLatest": false,
                "RememberAudioSelections": true,
                "RememberSubtitleSelections": true,
                "EnableNextEpisodeAutoPlay": true,
                "DisplayCollectionsView": false
            }))
            .await;
        resp.assert_status(StatusCode::NO_CONTENT);

        // Verify the change was applied to the right user.
        let resp = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&self_auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(body["Configuration"]["SubtitleLanguagePreference"], "jpn");
        assert_eq!(body["Configuration"]["SubtitleMode"], "Always");
        assert_eq!(body["Configuration"]["DisplayMissingEpisodes"], true);
    }
}

#[cfg(test)]
mod played_items_signal_tests {
    use crate::{
        db,
        integration_test::{auth_header_with_token, authenticated_server},
    };
    use http::header::HeaderValue;
    use httpmock::{Method::POST, MockServer};
    use remux_sdks::remux::{HttpWebhookConfig, WebhookDestination, WebhookEvent};
    use sqlx::types::Json;
    use std::time::Duration;
    use uuid::Uuid;

    /// Every mark-played route has to reach the subscribers: a client built on
    /// `@jellyfin/sdk` marks items through `/UserPlayedItems/{id}`, the web
    /// client through `/Users/{id}/PlayedItems/{id}`. A `UserDataSaved`
    /// webhook must fire for both, for played and for unplayed.
    #[tokio::test]
    async fn every_mark_played_route_fires_user_data_saved() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let user: db::User = sqlx::query_as("SELECT * FROM users LIMIT 1")
            .fetch_one(db)
            .await
            .unwrap();
        let mut movie = db::Media {
            id: Uuid::new_v4(),
            title: "Movie".into(),
            kind: db::MediaKind::Movie,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt3400001").ok(),
                ..Default::default()
            },
            ..Default::default()
        };
        movie
            .save(db)
            .await
            .unwrap();

        let hook = MockServer::start_async().await;
        let played = hook
            .mock_async(|when, then| {
                when.method(POST)
                    .path("/hook")
                    .body_contains("\"Played\":true");
                then.status(204);
            })
            .await;
        let unplayed = hook
            .mock_async(|when, then| {
                when.method(POST)
                    .path("/hook")
                    .body_contains("\"Played\":false");
                then.status(204);
            })
            .await;
        db::Webhook {
            id: Uuid::new_v4(),
            name: "played".into(),
            enabled: true,
            destination: Json(WebhookDestination::Http(HttpWebhookConfig {
                url: hook.url("/hook"),
                ..Default::default()
            })),
            events: Json(vec![WebhookEvent::UserDataSaved]),
            send_all_properties: true,
            ..Default::default()
        }
        .save(db)
        .await
        .unwrap();

        let routes = [
            format!("/users/{}/playeditems/{}", user.id, movie.id),
            format!("/userplayeditems/{}", movie.id),
        ];
        let mut expected = 0;
        for route in &routes {
            server
                .post(route)
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .await
                .assert_status_ok();
            server
                .delete(route)
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .await
                .assert_status_ok();
            expected += 1;
            // Webhooks are delivered from a spawned task.
            for _ in 0..100 {
                if played
                    .hits_async()
                    .await
                    >= expected
                    && unplayed
                        .hits_async()
                        .await
                        >= expected
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(
                (
                    played
                        .hits_async()
                        .await,
                    unplayed
                        .hits_async()
                        .await
                ),
                (expected, expected),
                "{route} did not fire UserDataSaved for played and unplayed"
            );
        }
    }
}
