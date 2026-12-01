use super::{FilterResult, QueryBuilderExt, Settings};
use crate::{
    IntoApiError, OptionExt,
    api::{ScrollDirection, SortOrder, UpdateUserItemDataDto},
    common::get_uuid,
};
use anyhow::{Result, anyhow};
use argon2::{
    Argon2,
    password_hash::{
        PasswordHash, PasswordHasher, PasswordVerifier, SaltString, rand_core::OsRng,
    },
};
use async_trait::async_trait;
use axum::{
    Json, Router, ServiceExt,
    body::Body,
    extract::{FromRequestParts, Request},
    http::{StatusCode, request::Parts},
    middleware,
    middleware::Next,
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
};
use axum_anyhow::{ApiError, ApiResult, on_error, set_expose_errors};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};
use chrono::{Duration, Utc, prelude::*};
use config::{self, Config};
use default2;
use futures::future::BoxFuture;
use futures_util::StreamExt;
use http::Uri;
use pbkdf2::pbkdf2_hmac;
use reqwest::{self, header::LOCATION};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::Sha512;
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::{self, collections::HashMap, env, fs, path::Path, sync::Arc};
use subtle::ConstantTimeEq;
use timed;
use tower::{Layer, util::MapRequestLayer};
use tower_http::{
    cors::{Any, CorsLayer},
    services::ServeDir,
};
use tracing::{self, debug, instrument, warn};
use tracing_log::LogTracer;
use tracing_subscriber::{EnvFilter, filter::LevelFilter, fmt, prelude::*};
use url::Url;
use uuid::Uuid;

#[derive(Debug, Clone, Default, Serialize, Deserialize, sqlx::FromRow)]
pub struct User {
    pub id: Uuid,
    pub username: String,
    #[serde(skip_serializing)]
    pub password_hash: String,
    #[serde(skip_serializing)]
    pub aio_url: Option<String>,
    pub configuration: Option<sqlx::types::Json<crate::api::UserConfiguration>>,
    pub is_admin: bool,
    pub policy: Option<sqlx::types::Json<crate::api::UserPolicy>>,
}

#[derive(Debug, Clone, default2::Default, Serialize, Deserialize, sqlx::FromRow)]
pub struct UserFilter {
    pub id: Option<Vec<Uuid>>,
    pub username: Option<String>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub total_count: bool,
}

impl User {
    pub async fn save(&mut self, db: &SqlitePool) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO users (id, username, password_hash, aio_url, configuration, is_admin, policy)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(id) DO UPDATE SET
                username      = excluded.username,
                password_hash = excluded.password_hash,
                aio_url       = excluded.aio_url,
                configuration = excluded.configuration,
                is_admin      = excluded.is_admin,
                policy        = excluded.policy
            "#,
        )
        .bind(self.id)
        .bind(&self.username)
        .bind(&self.password_hash)
        .bind(&self.aio_url)
        .bind(&self.configuration)
        .bind(self.is_admin)
        .bind(&self.policy)
        .execute(db)
        .await?;

        Ok(())
    }

    pub async fn save_by_username(&mut self, db: &SqlitePool) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO users (id, username, password_hash, aio_url, configuration, is_admin, policy)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(username) DO UPDATE SET
                password_hash = excluded.password_hash,
                aio_url       = excluded.aio_url,
                is_admin      = excluded.is_admin
            "#,
        )
        .bind(self.id)
        .bind(&self.username)
        .bind(&self.password_hash)
        .bind(&self.aio_url)
        .bind(&self.configuration)
        .bind(self.is_admin)
        .bind(&self.policy)
        .execute(db)
        .await?;

        Ok(())
    }

    pub async fn save_configuration(
        db: &SqlitePool,
        id: &Uuid,
        config: &crate::api::UserConfiguration,
    ) -> Result<()> {
        let mut config = config.clone();
        if config
            .remux
            .is_none()
        {
            let stored = Self::get_by_id(db, id)
                .await?
                .and_then(|u| u.configuration)
                .map(|c| c.0);
            config.keep_remux_extension_from(stored.as_ref());
        }
        let json = sqlx::types::Json(config);
        sqlx::query(r#"UPDATE users SET configuration = ?1 WHERE id = ?2"#)
            .bind(&json)
            .bind(id)
            .execute(db)
            .await?;
        Ok(())
    }

    pub async fn get_by_id(db: &SqlitePool, id: &Uuid) -> Result<Option<Self>> {
        let row = sqlx::query_as::<_, Self>(
            r#"
        SELECT *
        FROM users
        WHERE id = ?1
        "#,
        )
        .bind(id)
        .fetch_optional(db)
        .await?;

        Ok(row)
    }

    pub async fn get_by_ids(db: &SqlitePool, ids: &[Uuid]) -> Result<Vec<Self>> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let mut results = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(500) {
            let placeholders = chunk
                .iter()
                .map(|_| "?")
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("SELECT * FROM users WHERE id IN ({placeholders})");
            let mut q = sqlx::query_as::<_, Self>(&sql);
            for id in chunk {
                q = q.bind(id);
            }
            results.extend(
                q.fetch_all(db)
                    .await?,
            );
        }
        Ok(results)
    }

    pub async fn get_by_username(
        db: &SqlitePool,
        username: &str,
    ) -> Result<Option<Self>> {
        let row = sqlx::query_as::<_, Self>(
            r#"
        SELECT *
        FROM users
        WHERE username = ?1
        "#,
        )
        .bind(username)
        .fetch_optional(db)
        .await?;

        Ok(row)
    }

    pub fn new_with_password(
        _key: String,
        username: String,
        password: &str,
        aio_url: Option<String>,
    ) -> Result<Self> {
        let password_hash = Self::hash_password(password)?;
        Ok(Self {
            id: get_uuid(),
            username,
            password_hash,
            aio_url,
            ..Default::default()
        })
    }

    pub async fn get_by_filter(
        db: &sqlx::SqlitePool,
        filter: &UserFilter,
    ) -> Result<FilterResult<User>> {
        let mut count_qb =
            sqlx::QueryBuilder::new("SELECT COUNT(*) as count FROM users WHERE 1=1");
        let mut records_qb = sqlx::QueryBuilder::new("SELECT * FROM users WHERE 1=1");

        for qb in [&mut count_qb, &mut records_qb] {
            if let Some(id) = &filter.id {
                qb.push_in("id", &id);
            }
            if let Some(username) = &filter.username {
                qb.push(" AND username = ")
                    .push_bind(username);
            }
        }

        if let Some(limit) = &filter.limit {
            records_qb
                .push(" LIMIT ")
                .push_bind(limit);
        }

        if let Some(offset) = &filter.offset {
            records_qb
                .push(" OFFSET ")
                .push_bind(offset);
        }

        let (count, records) = tokio::join!(
            async {
                let query = count_qb.build();
                let row = query
                    .fetch_one(db)
                    .await;
                row.map(|r| r.get::<i64, _>(0) as usize)
            },
            async {
                let query = records_qb.build_query_as::<User>();
                query
                    .fetch_all(db)
                    .await
            }
        );

        Ok(FilterResult {
            records: records?,
            total_count: if filter.total_count { count? } else { 0 },
        })
    }

    pub fn set_password(&mut self, password: &str) -> Result<()> {
        self.password_hash = Self::hash_password(password)?;
        Ok(())
    }

    pub fn verify_password(&self, password: &str) -> Result<bool> {
        let parsed = PasswordHash::new(&self.password_hash)
            .map_err(|e| anyhow!("invalid stored password hash: {e}"))?;

        Ok(Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok())
    }

    pub fn hash_password(password: &str) -> Result<String> {
        let salt = SaltString::generate(&mut OsRng);
        let hash = Argon2::default()
            .hash_password(password.as_bytes(), &salt)
            .map_err(|e| anyhow!("password hashing failed: {e}"))?;

        Ok(hash.to_string())
    }

    pub async fn authenticate(
        db: &SqlitePool,
        username: &str,
        password: &str,
    ) -> Result<Option<Self>> {
        let Some(user) = Self::get_by_username(db, username).await? else {
            return Ok(None);
        };

        if user.verify_password(password)? {
            Ok(Some(user))
        } else {
            Ok(None)
        }
    }

    /// Fall back to the retired Jellyfin credential store only during an
    /// explicitly configured migration window. Successful logins are upgraded
    /// to the native Argon2 credential immediately.
    pub async fn authenticate_with_legacy_fallback(
        db: &SqlitePool,
        config: &crate::Config,
        username: &str,
        password: &str,
    ) -> Result<Option<Self>> {
        let Some(mut user) = Self::get_by_username(db, username).await? else {
            return Ok(None);
        };
        if user.verify_password(password)? {
            return Ok(Some(user));
        }
        if !config.legacy_jellyfin_auth_enabled() {
            return Ok(None);
        }
        let legacy_db_path = config
            .legacy_jellyfin_db_path
            .as_deref()
            .expect("legacy auth requires a database path");
        match verify_legacy_jellyfin_password(legacy_db_path, username, password).await
        {
            Ok(true) => {
                user.set_password(password)?;
                user.save(db)
                    .await?;
                tracing::info!(user_id = %user.id, "migrated a password from the retired Jellyfin database");
                Ok(Some(user))
            }
            Ok(false) => Ok(None),
            Err(error) => {
                tracing::warn!(error = %error, "legacy Jellyfin password migration check failed");
                Ok(None)
            }
        }
    }

    pub async fn delete(db: &SqlitePool, id: &Uuid) -> Result<bool> {
        sqlx::query("DELETE FROM devices WHERE user_id = ?1")
            .bind(id)
            .execute(db)
            .await?;
        // user_media_state is intentionally not cleaned up — see schema comment
        let result = sqlx::query("DELETE FROM users WHERE id = ?1")
            .bind(id)
            .execute(db)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    pub fn can_remote_control_others(&self) -> bool {
        self.is_admin
            || self
                .policy
                .as_deref()
                .map_or(false, |p| p.enable_remote_control_of_other_users)
    }

    pub async fn get_media_state(
        &self,
        db: &SqlitePool,
        media: &super::Media,
    ) -> Result<Option<UserMediaState>> {
        Ok(UserMediaState::get_by_user_and_media(db, self, media).await?)
    }
}

async fn verify_legacy_jellyfin_password(
    database_path: &Path,
    username: &str,
    password: &str,
) -> Result<bool> {
    let options = SqliteConnectOptions::new()
        .filename(database_path)
        .read_only(true)
        .create_if_missing(false);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    let password_hash: Option<String> = sqlx::query_scalar(
        "SELECT Password FROM Users WHERE Username = ?1 COLLATE NOCASE LIMIT 1",
    )
    .bind(username)
    .fetch_optional(&pool)
    .await?;
    pool.close()
        .await;
    Ok(password_hash
        .as_deref()
        .is_some_and(|hash| verify_jellyfin_pbkdf2_sha512(hash, password)))
}

fn verify_jellyfin_pbkdf2_sha512(stored_hash: &str, password: &str) -> bool {
    let mut parts = stored_hash.split('$');
    if parts.next() != Some("") || parts.next() != Some("PBKDF2-SHA512") {
        return false;
    }
    let Some(iterations) = parts
        .next()
        .and_then(|value| value.strip_prefix("iterations="))
        .and_then(|value| {
            value
                .parse::<u32>()
                .ok()
        })
        .filter(|iterations| *iterations > 0)
    else {
        return false;
    };
    let Some(salt) = parts
        .next()
        .and_then(decode_base64)
    else {
        return false;
    };
    let Some(expected) = parts
        .next()
        .and_then(decode_base64)
    else {
        return false;
    };
    if parts
        .next()
        .is_some()
        || expected.is_empty()
    {
        return false;
    }
    let mut derived = vec![0_u8; expected.len()];
    pbkdf2_hmac::<Sha512>(password.as_bytes(), &salt, iterations, &mut derived);
    derived
        .ct_eq(&expected)
        .into()
}

fn decode_base64(value: &str) -> Option<Vec<u8>> {
    STANDARD
        .decode(value)
        .or_else(|_| STANDARD_NO_PAD.decode(value))
        .ok()
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct CustomData {
    pub id: String,
    // #[serde(with = "serde_json")]
    // pub data: Json
    //pub data: Option<HashMap<String, Option<String>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaIdRaw {
    pub kind: super::MediaKind,
    pub external_ids: super::ExternalIds,
    pub season: Option<i64>,
    pub episode: Option<i64>,
}

impl MediaIdRaw {
    pub fn canonical(&self) -> Option<String> {
        use super::MediaKind;
        match self.kind {
            MediaKind::Movie | MediaKind::Series | MediaKind::TvProgram => self
                .external_ids
                .imdb
                .as_deref()
                .map(|s| s.to_string())
                .or_else(|| {
                    self.external_ids
                        .custom_stremio_id
                        .clone()
                })
                .or_else(|| {
                    self.external_ids
                        .tmdb
                        .map(|id| format!("tmdb:{id}"))
                })
                .or_else(|| {
                    self.external_ids
                        .tvdb
                        .map(|id| format!("tvdb:{id}"))
                })
                .or_else(|| {
                    self.external_ids
                        .kitsu
                        .map(|id| format!("kitsu:{id}"))
                }),
            MediaKind::Season => {
                let anchor = self
                    .external_ids
                    .series_imdb
                    .as_deref()
                    .cloned()
                    .or_else(|| {
                        self.external_ids
                            .series_custom_stremio_id
                            .clone()
                    })?;
                Some(format!(
                    "{}:{}",
                    anchor,
                    self.season
                        .unwrap_or(0)
                ))
            }
            MediaKind::Episode => {
                let anchor = self
                    .external_ids
                    .series_imdb
                    .as_deref()
                    .cloned()
                    .or_else(|| {
                        self.external_ids
                            .series_custom_stremio_id
                            .clone()
                    })?;
                Some(format!(
                    "{}:{}:{}",
                    anchor,
                    self.season
                        .unwrap_or(0),
                    self.episode
                        .unwrap_or(0)
                ))
            }
            MediaKind::Artist => self
                .external_ids
                .deezer_artist
                .map(|id| id.to_string()),
            MediaKind::Album => self
                .external_ids
                .deezer_album
                .map(|id| id.to_string())
                .or_else(|| {
                    self.external_ids
                        .youtube_id
                        .clone()
                }),
            MediaKind::Track => self
                .external_ids
                .deezer_track
                .map(|id| id.to_string())
                .or_else(|| {
                    self.external_ids
                        .youtube_id
                        .clone()
                }),
            MediaKind::Person => self
                .external_ids
                .tmdb
                .map(|id| id.to_string()),
            _ => None,
        }
    }

    /// A compact `"{kind}:{canonical}[:{season}[:{episode}]]"` identity
    /// string — what `user_media_state.media_raw` actually stores and is
    /// matched on.
    ///
    /// Deliberately not the full JSON of `self`: two writers that each know
    /// only a *subset* of an item's external ids (e.g. Jellyfin import,
    /// which only ever sees Imdb/Tmdb/Tvdb, never a Stremio-sourced item's
    /// `custom_stremio_id`) would serialize to different JSON even when
    /// they agree on the canonical id — silently failing to match on exact
    /// string equality. This string only encodes what `canonical()` already
    /// reduced everything to, so any two callers that agree on the winning
    /// id (and, for Season/Episode, the position) always match.
    pub fn identity_key(&self) -> Option<String> {
        let canonical = self.canonical()?;
        Some(match (self.season, self.episode) {
            (Some(s), Some(e)) => format!("{}:{canonical}:{s}:{e}", self.kind),
            (Some(s), None) => format!("{}:{canonical}:{s}", self.kind),
            _ => format!("{}:{canonical}", self.kind),
        })
    }
}

impl From<&MediaIdRaw> for Uuid {
    fn from(raw: &MediaIdRaw) -> Uuid {
        crate::common::stable_media_uuid(
            &raw.kind,
            &raw.canonical()
                .unwrap_or_default(),
        )
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct UserMediaState {
    pub user_id: Uuid,
    pub media_id: Uuid,
    pub media_raw: Option<String>,
    pub stream_id: Option<Uuid>,
    pub favorite: bool,
    pub play_count: i64,
    pub played_at: Option<NaiveDateTime>,
    pub playback_position: i64,
    pub last_played_at: Option<NaiveDateTime>,
    pub subtitle_idx: Option<i64>,
    pub audio_idx: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UserMediaStateFilter {
    pub user_id: Option<Uuid>,
    pub media_id: Option<Vec<Uuid>>,
    pub played: Option<bool>,
    pub favorite: Option<bool>,
    pub watchlist: Option<bool>,
    pub ignored: Option<bool>,
    pub resumable: Option<bool>,
    /// Jellyfin's `IsLiked`: `true` keeps items rated at or above
    /// [`UserRating::LIKE_THRESHOLD`], `false` keeps every other item.
    pub liked: Option<bool>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, sqlx::FromRow)]
pub struct WatchHistory {
    pub id: i64,
    pub user_id: Uuid,
    pub media_id: Uuid,
    pub media_raw: Option<String>,
    pub event_type: String,
    pub session_id: Option<String>,
    pub play_method: Option<String>,
    pub position_ticks: i64,
    pub runtime_seconds: Option<i64>,
    pub completed: bool,
    pub created_at: Option<chrono::NaiveDateTime>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WatchHistoryFilter {
    pub user_id: Option<Uuid>,
    pub media_id: Option<Uuid>,
    pub event_type: Option<String>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub total_count: bool,
}

impl WatchHistory {
    pub fn recommendation_weight_at(&self, now: NaiveDateTime) -> Option<f32> {
        const MIN_POSITION_SECONDS: i64 = 120;
        const MIN_PROGRESS: f32 = 0.10;
        const RECENCY_HALF_LIFE_DAYS: f32 = 90.0;

        let position_seconds = self
            .position_ticks
            .max(0)
            / 10_000_000;
        let progress = self
            .runtime_seconds
            .filter(|runtime| *runtime > 0)
            .map(|runtime| (position_seconds as f32 / runtime as f32).clamp(0.0, 1.0));

        if !self.completed
            && position_seconds < MIN_POSITION_SECONDS
            && progress.unwrap_or(0.0) < MIN_PROGRESS
        {
            return None;
        }

        let engagement = if self.completed || progress.is_some_and(|value| value >= 0.9)
        {
            2.4
        } else if progress.is_some_and(|value| value >= 0.5) {
            1.4
        } else if progress.is_some_and(|value| value >= MIN_PROGRESS) {
            0.65
        } else {
            0.3
        };

        let age_days = self
            .created_at
            .map(|created_at| {
                now.signed_duration_since(created_at)
                    .num_seconds()
                    .max(0) as f32
                    / 86_400.0
            })
            .unwrap_or(0.0);
        let recency = 0.5_f32.powf(age_days / RECENCY_HALF_LIFE_DAYS);

        Some(engagement * recency)
    }

    pub async fn record_playback_stop(
        db: &SqlitePool,
        user: &User,
        media: &super::Media,
        session_id: Option<&str>,
        position_ticks: i64,
        runtime_seconds: Option<i64>,
        play_method: Option<&str>,
    ) -> Result<()> {
        let media_raw = serde_json::to_string(&media.media_id_raw()).ok();
        let completed = runtime_seconds
            .and_then(|runtime| {
                (runtime > 0)
                    .then_some(position_ticks >= (runtime * 90 / 100) * 10_000_000)
            })
            .unwrap_or(false);
        Self::record_event(
            db,
            &user.id,
            &media.id,
            media_raw.as_deref(),
            "playback_stop",
            session_id,
            play_method,
            position_ticks,
            runtime_seconds,
            completed,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_event(
        db: &SqlitePool,
        user_id: &Uuid,
        media_id: &Uuid,
        media_raw: Option<&str>,
        event_type: &str,
        session_id: Option<&str>,
        play_method: Option<&str>,
        position_ticks: i64,
        runtime_seconds: Option<i64>,
        completed: bool,
    ) -> Result<()> {
        let raw = media_raw.map(|raw| raw.to_string());
        sqlx::query(
            "INSERT INTO watch_history (user_id, media_id, media_raw, event_type, session_id, play_method, position_ticks, runtime_seconds, completed) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        )
        .bind(user_id)
        .bind(media_id)
        .bind(raw.as_deref())
        .bind(event_type)
        .bind(session_id)
        .bind(play_method)
        .bind(position_ticks)
        .bind(runtime_seconds)
        .bind(completed)
        .execute(db)
        .await?;
        Ok(())
    }

    pub async fn get_by_filter(
        db: &SqlitePool,
        filter: &WatchHistoryFilter,
    ) -> Result<FilterResult<Self>> {
        let mut count_qb = sqlx::QueryBuilder::new(
            "SELECT COUNT(*) as count FROM watch_history WHERE 1=1",
        );
        let mut records_qb =
            sqlx::QueryBuilder::new("SELECT * FROM watch_history WHERE 1=1");

        for qb in [&mut count_qb, &mut records_qb] {
            if let Some(user_id) = &filter.user_id {
                qb.push(" AND user_id = ")
                    .push_bind(user_id);
            }
            if let Some(media_id) = &filter.media_id {
                qb.push(" AND media_id = ")
                    .push_bind(media_id);
            }
            if let Some(event_type) = &filter.event_type {
                qb.push(" AND event_type = ")
                    .push_bind(event_type);
            }
        }
        records_qb.push(" ORDER BY created_at DESC");
        if let Some(limit) = filter.limit {
            records_qb
                .push(" LIMIT ")
                .push_bind(limit);
        }
        if let Some(offset) = filter.offset {
            records_qb
                .push(" OFFSET ")
                .push_bind(offset);
        }

        let (count, records) = tokio::join!(
            async {
                let query = count_qb.build();
                let row = query
                    .fetch_one(db)
                    .await;
                row.map(|r| r.get::<i64, _>(0) as usize)
            },
            async {
                let query = records_qb.build_query_as::<Self>();
                query
                    .fetch_all(db)
                    .await
            }
        );

        Ok(FilterResult {
            records: records?,
            total_count: if filter.total_count { count? } else { 0 },
        })
    }
}

#[cfg(test)]
mod watch_history_tests {
    use super::*;

    fn event(
        position_seconds: i64,
        runtime_seconds: Option<i64>,
        completed: bool,
    ) -> WatchHistory {
        WatchHistory {
            position_ticks: position_seconds * 10_000_000,
            runtime_seconds,
            completed,
            ..Default::default()
        }
    }

    #[test]
    fn recommendation_weight_ignores_trivial_stops() {
        let now = Utc::now().naive_utc();
        assert_eq!(
            event(30, Some(3_600), false).recommendation_weight_at(now),
            None
        );
    }

    #[test]
    fn recommendation_weight_accepts_meaningful_progress() {
        let now = Utc::now().naive_utc();
        assert!(
            event(90, Some(600), false)
                .recommendation_weight_at(now)
                .is_some()
        );
        assert!(
            event(120, None, false)
                .recommendation_weight_at(now)
                .is_some()
        );
        assert!(
            event(30, Some(3_600), true)
                .recommendation_weight_at(now)
                .is_some()
        );
    }

    #[test]
    fn recommendation_weight_rewards_completion_and_decays_with_age() {
        let now = Utc::now().naive_utc();
        let recent = event(5_400, Some(5_400), true);
        let mut old = recent.clone();
        old.created_at = Some(now - Duration::days(90));

        let recent_weight = recent
            .recommendation_weight_at(now)
            .unwrap();
        let old_weight = old
            .recommendation_weight_at(now)
            .unwrap();
        assert!(recent_weight > old_weight);
        assert!((old_weight - recent_weight * 0.5).abs() < 0.001);
    }
}

impl UserMediaState {
    /// The rows `user_id` already has for `media_ids`, keyed by media id. A
    /// cheap first look for bulk writers: it skips the identity match
    /// [`Self::get_or_new`] does, so a missing entry is not proof of no state.
    pub async fn get_many_by_media_ids(
        db: &SqlitePool,
        user_id: Uuid,
        media_ids: &[Uuid],
    ) -> Result<HashMap<Uuid, Self>> {
        let mut out = HashMap::with_capacity(media_ids.len());
        for chunk in media_ids.chunks(super::media::SQLITE_VAR_LIMIT - 1) {
            let mut qb = sqlx::QueryBuilder::new(
                "SELECT * FROM user_media_state WHERE user_id = ",
            );
            qb.push_bind(user_id);
            qb.push(" AND media_id IN (");
            let mut list = qb.separated(", ");
            for id in chunk {
                list.push_bind(*id);
            }
            qb.push(")");
            let rows: Vec<Self> = qb
                .build_query_as()
                .fetch_all(db)
                .await?;
            out.extend(
                rows.into_iter()
                    .map(|row| (row.media_id, row)),
            );
        }
        Ok(out)
    }

    pub async fn get_by_user_and_media(
        db: &SqlitePool,
        user: &User,
        media: &super::Media,
    ) -> Result<Option<Self>> {
        let row = sqlx::query_as::<_, Self>(
            "SELECT * FROM user_media_state WHERE user_id = ?1 AND media_id = ?2",
        )
        .bind(user.id)
        .bind(media.id)
        .fetch_optional(db)
        .await?;

        Ok(row)
    }

    /// Moves every user's state of `old_id` to the episode `new` it was
    /// renumbered to, under `new`'s identity: keeping the old one would let
    /// `remap_orphaned_for` hand it to whatever episode takes the old number.
    pub async fn move_rows(
        db: &SqlitePool,
        old_id: Uuid,
        new: &super::Media,
        series_ext: &super::ExternalIds,
    ) -> Result<()> {
        let media_raw = new
            .identity_raw(Some(series_ext))
            .identity_key();
        let rows: Vec<Self> =
            sqlx::query_as("SELECT * FROM user_media_state WHERE media_id = ?")
                .bind(old_id)
                .fetch_all(db)
                .await?;
        for row in rows {
            let user_id = row.user_id;
            let row = Self {
                media_raw: media_raw.clone(),
                ..row
            };
            Self::merge_rows(db, user_id, row, new.id).await?;
        }
        Ok(())
    }

    /// Moves `old_row` (currently sitting under some other `media_id`) onto
    /// `new_media_id` for `user_id`. A row can already exist there too — the
    /// user interacted with the reimported item before this row got
    /// remapped — in which case blindly overwriting either side with the
    /// other loses data (and a plain UPDATE would violate the
    /// `(user_id, media_id)` primary key). Instead: favourites/play counts
    /// are monotonic (OR / MAX — they should never regress), everything
    /// else defers to whichever side has the more recent `last_played_at`.
    /// Runs in a transaction so the delete+upsert can't interleave with a
    /// concurrent write to either row.
    async fn merge_rows(
        db: &SqlitePool,
        user_id: Uuid,
        old_row: Self,
        new_media_id: Uuid,
    ) -> Result<Self> {
        let mut tx = db
            .begin()
            .await?;

        let existing: Option<Self> = sqlx::query_as(
            "SELECT * FROM user_media_state WHERE user_id = ? AND media_id = ?",
        )
        .bind(user_id)
        .bind(new_media_id)
        .fetch_optional(&mut *tx)
        .await?;

        let merged = match existing {
            None => Self {
                media_id: new_media_id,
                ..old_row.clone()
            },
            Some(existing) => {
                let (primary, other) =
                    if existing.last_played_at >= old_row.last_played_at {
                        (&existing, &old_row)
                    } else {
                        (&old_row, &existing)
                    };
                Self {
                    user_id,
                    media_id: new_media_id,
                    media_raw: primary
                        .media_raw
                        .clone()
                        .or_else(|| {
                            other
                                .media_raw
                                .clone()
                        }),
                    stream_id: primary
                        .stream_id
                        .or(other.stream_id),
                    favorite: existing.favorite || old_row.favorite,
                    watchlist: existing.watchlist || old_row.watchlist,
                    ignored: existing.ignored || old_row.ignored,
                    watchlisted_at: match (
                        existing.watchlisted_at,
                        old_row.watchlisted_at,
                    ) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (a, b) => a.or(b),
                    },
                    play_count: existing
                        .play_count
                        .max(old_row.play_count),
                    played_at: existing
                        .played_at
                        .max(old_row.played_at),
                    playback_position: primary.playback_position,
                    last_played_at: existing
                        .last_played_at
                        .max(old_row.last_played_at),
                    subtitle_idx: primary.subtitle_idx,
                    audio_idx: primary.audio_idx,
                    audio_lang: primary
                        .audio_lang
                        .clone()
                        .or_else(|| {
                            other
                                .audio_lang
                                .clone()
                        }),
                    audio_lang_at: primary
                        .audio_lang_at
                        .or(other.audio_lang_at),
                    subtitle_lang: primary
                        .subtitle_lang
                        .clone()
                        .or_else(|| {
                            other
                                .subtitle_lang
                                .clone()
                        }),
                    subtitle_lang_at: primary
                        .subtitle_lang_at
                        .or(other.subtitle_lang_at),
                    rating: primary
                        .rating
                        .or(other.rating),
                }
            }
        };

        if old_row.media_id != new_media_id {
            sqlx::query(
                "DELETE FROM user_media_state WHERE user_id = ? AND media_id = ?",
            )
            .bind(user_id)
            .bind(old_row.media_id)
            .execute(&mut *tx)
            .await?;
        }

        sqlx::query(
            r#"
            INSERT INTO user_media_state (
                user_id, media_id, media_raw, stream_id, favorite, play_count,
                played_at, playback_position, last_played_at, subtitle_idx, audio_idx, rating,
                watchlist, ignored, watchlisted_at, audio_lang, audio_lang_at,
                subtitle_lang, subtitle_lang_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19)
            ON CONFLICT(user_id, media_id) DO UPDATE SET
                media_raw = excluded.media_raw,
                stream_id = excluded.stream_id,
                favorite = excluded.favorite,
                play_count = excluded.play_count,
                played_at = excluded.played_at,
                playback_position = excluded.playback_position,
                last_played_at = excluded.last_played_at,
                subtitle_idx = excluded.subtitle_idx,
                audio_idx = excluded.audio_idx,
                rating = excluded.rating,
                watchlist = excluded.watchlist,
                ignored = excluded.ignored,
                watchlisted_at = excluded.watchlisted_at,
                audio_lang = excluded.audio_lang,
                audio_lang_at = excluded.audio_lang_at,
                subtitle_lang = excluded.subtitle_lang,
                subtitle_lang_at = excluded.subtitle_lang_at
            "#,
        )
        .bind(merged.user_id)
        .bind(merged.media_id)
        .bind(&merged.media_raw)
        .bind(merged.stream_id)
        .bind(merged.favorite)
        .bind(merged.play_count)
        .bind(merged.played_at)
        .bind(merged.playback_position)
        .bind(merged.last_played_at)
        .bind(merged.subtitle_idx)
        .bind(merged.audio_idx)
        .bind(merged.rating)
        .bind(merged.watchlist)
        .bind(merged.ignored)
        .bind(merged.watchlisted_at)
        .bind(&merged.audio_lang)
        .bind(merged.audio_lang_at)
        .bind(&merged.subtitle_lang)
        .bind(merged.subtitle_lang_at)
        .execute(&mut *tx)
        .await?;

        tx.commit()
            .await?;
        Ok(merged)
    }

    pub async fn get_or_new(
        db: &SqlitePool,
        user: &User,
        media: &super::Media,
    ) -> Result<Self> {
        // Include the current UUID plus all stable UUIDs this item could have been
        // stored under (one per external ID). ORDER BY puts the current ID first so
        // no migration fires for the common case.
        let mut all_ids: Vec<Uuid> = Vec::with_capacity(6);
        all_ids.push(media.id);
        all_ids.extend(super::Media::ext_id_uuid_candidates(media));

        if let Some(ref raw_json) = media_raw_json {
            if let Some(row) = sqlx::query_as::<_, Self>(
                "SELECT * FROM user_media_state WHERE user_id = ? AND media_raw = ? LIMIT 1",
            )
            .bind(user.id)
            .bind(raw_json)
            .fetch_optional(db)
            .await?
            {
                if row.media_id != media.id {
                    return Self::merge_rows(db, user.id, row, media.id).await;
                }
                return Ok(row);
            }

            // media_raw found nothing, but a row can already exist for this
            // exact (user_id, media_id) with a stale/missing media_raw — e.g.
            // written before this scheme existed, or before backfill ran.
            // Without this, save() would upsert a blank state over it.
            if let Some(mut row) = sqlx::query_as::<_, Self>(
                "SELECT * FROM user_media_state WHERE user_id = ? AND media_id = ?",
            )
            .bind(user.id)
            .bind(media.id)
            .fetch_optional(db)
            .await?
            {
                if row
                    .media_raw
                    .is_none()
                {
                    row.media_raw = media_raw_json;
                }
                return Ok(row);
            }

            return Ok(Self {
                user_id: user.id,
                media_id: media.id,
                media_raw: media_raw_json,
                ..Default::default()
            });
        }

        // No external identity anywhere in the ancestry (item and — for
        // Season/Episode — its series both lack one). Nothing to reattach by;
        // the only sane match is the exact id this call was made with.
        if let Some(row) = sqlx::query_as::<_, Self>(
            "SELECT * FROM user_media_state WHERE user_id = ? AND media_id = ?",
        )
        .bind(user.id)
        .bind(media.id)
        .fetch_optional(db)
        .await?
        {
            return Ok(row);
        }

        Ok(Self {
            user_id: user.id,
            media_id: media.id,
            media_raw: None,
            ..Default::default()
        })
    }

    /// Persist playback position (and optionally stream-selection preferences)
    /// for a user/media pair.
    ///
    /// * `position_ticks` – current playback position in 100-nanosecond ticks.
    /// * `audio_idx` / `subtitle_idx` – stream selections to remember; pass
    ///   `None` to leave existing values unchanged.
    /// * `source_id` – the media source those selections were made on. An
    ///   index means nothing in another release, so a change of source drops
    ///   the index of the other kind that this report leaves unchanged.
    /// * `runtime_seconds` – when `Some`, the 90 % "mark as watched" threshold
    ///   is applied. Pass `None` for progress updates (no watched-check) and
    ///   `Some(media.runtime)` for stop events.
    pub async fn update_playback(
        db: &SqlitePool,
        user: &User,
        media: &super::Media,
        position_ticks: i64,
        audio_idx: Option<i64>,
        subtitle_idx: Option<i64>,
        source_id: Option<Uuid>,
        runtime_seconds: Option<i64>,
    ) -> Result<()> {
        let mut ms = Self::get_or_new(db, user, media).await?;
        let position_seconds = position_ticks / 10_000_000;
        // Only what is stored is cleared for live TV. The reported position
        // still decides completion below, as in Jellyfin's `UpdatePlayState`.
        ms.playback_position = if media
            .kind
            .supports_position_resume()
        {
            position_seconds
        } else {
            0
        };

        if (audio_idx.is_some() || subtitle_idx.is_some()) && ms.stream_id != source_id
        {
            ms.stream_id = source_id;
            ms.audio_idx = None;
            ms.subtitle_idx = None;
        }
        if let Some(idx) = audio_idx {
            ms.audio_idx = Some(idx);
        }
        if let Some(idx) = subtitle_idx {
            ms.subtitle_idx = Some(idx);
        }

        // Persist the position + stream preferences first.
        ms.save(db)
            .await?;

        // Apply the "mark as watched" threshold only on stop events.
        // Delegate to `media.mark_played` so that finishing an episode also
        // propagates to the parent season / series.
        if let Some(runtime) = runtime_seconds {
            if runtime > 0 && position_seconds >= (runtime * 90 / 100) {
                let server_config = Settings::get_config_or_default(db).await;
                media
                    .mark_played(db, user, true, server_config.release_date_threshold())
                    .await?;
                sqlx::query(
                    "UPDATE user_media_state SET playback_position = 0 \
                     WHERE user_id = ? AND media_id = ?",
                )
                .bind(user.id)
                .bind(media.id)
                .execute(db)
                .await?;
            }
        }

        Ok(())
    }

    /// The languages `user_id` last chose, for resolving the default tracks
    /// of `media_id`: its own row's when it has one, else those of the most
    /// recently played row that has one. Audio and subtitles each look on
    /// their own, so a title never chosen subtitles for still follows the
    /// user's last subtitle choice.
    pub async fn remembered_languages(
        db: &SqlitePool,
        user_id: &Uuid,
        media_id: &Uuid,
    ) -> remux_sdks::remux::RememberedLanguages {
        let audio =
            Self::remembered_language(db, user_id, media_id, "audio_lang").await;
        let subtitle =
            Self::remembered_language(db, user_id, media_id, "subtitle_lang").await;
        remux_sdks::remux::RememberedLanguages {
            audio: audio
                .as_deref()
                .and_then(remux_sdks::remux::lang_to_two_letter),
            subtitle: subtitle
                .as_deref()
                .and_then(remux_sdks::remux::RememberedSubtitle::parse),
            indexes_source: None,
        }
    }

    /// The remembered audio and subtitle indexes with the media source they
    /// were picked on. Indexes saved without their source are left out: they
    /// may come from any release of the title and point at another language
    /// in this one.
    pub fn remembered_indexes(&self) -> (Option<i64>, Option<i64>, Option<Uuid>) {
        match self.stream_id {
            Some(source) => (self.audio_idx, self.subtitle_idx, Some(source)),
            None => (None, None, None),
        }
    }

    /// `column` is one of this module's own column names, never user input.
    async fn remembered_language(
        db: &SqlitePool,
        user_id: &Uuid,
        media_id: &Uuid,
        column: &'static str,
    ) -> Option<String> {
        use crate::errors::LogErr;
        let own: Option<Option<String>> = sqlx::query_scalar(&format!(
            "SELECT {column} FROM user_media_state WHERE user_id = ?1 AND media_id = ?2"
        ))
        .bind(user_id)
        .bind(media_id)
        .fetch_optional(db)
        .await
        .log_err("failed to read the item's remembered language")
        .ok()
        .flatten();
        if let Some(own) = own.flatten() {
            return Some(own);
        }
        sqlx::query_scalar(&format!(
            "SELECT {column} FROM user_media_state \
             WHERE user_id = ?1 AND {column} IS NOT NULL \
             ORDER BY {column}_at DESC LIMIT 1"
        ))
        .bind(user_id)
        .fetch_optional(db)
        .await
        .log_err("failed to read the user's last chosen language")
        .ok()
        .flatten()
    }

    /// Record the languages the user just chose on `media`. `None` leaves that
    /// side as it was.
    pub async fn remember_languages(
        db: &SqlitePool,
        user: &User,
        media: &super::Media,
        audio: Option<&str>,
        subtitle: Option<&remux_sdks::remux::RememberedSubtitle>,
    ) -> Result<()> {
        if audio.is_none() && subtitle.is_none() {
            return Ok(());
        }
        let mut ms = Self::get_or_new(db, user, media).await?;
        let now = chrono::Utc::now().naive_utc();
        if let Some(audio) = audio {
            ms.audio_lang = Some(audio.to_string());
            ms.audio_lang_at = Some(now);
        }
        if let Some(subtitle) = subtitle {
            ms.subtitle_lang_at = Some(now);
            ms.subtitle_lang = Some(
                subtitle
                    .as_stored()
                    .to_string(),
            );
        }
        ms.save(db)
            .await
    }

    pub async fn save(&self, db: &SqlitePool) -> Result<()> {
        debug!(
            "Saving user media state for user {} and media_id {}",
            self.user_id, self.media_id
        );

        sqlx::query(
            r#"
            INSERT INTO user_media_state (
                user_id,
                media_id,
                media_raw,
                stream_id,
                favorite,
                play_count,
                played_at,
                playback_position,
                last_played_at,
                subtitle_idx,
                audio_idx
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
            ON CONFLICT(user_id, media_id)
            DO UPDATE SET
                media_raw = excluded.media_raw,
                stream_id = excluded.stream_id,
                favorite = excluded.favorite,
                play_count = excluded.play_count,
                played_at = excluded.played_at,
                playback_position = excluded.playback_position,
                last_played_at = excluded.last_played_at,
                subtitle_idx = excluded.subtitle_idx,
                audio_idx = excluded.audio_idx
            "#,
        )
        .bind(self.user_id)
        .bind(self.media_id)
        .bind(&self.media_raw)
        .bind(self.stream_id)
        .bind(self.favorite)
        .bind(self.play_count)
        .bind(self.played_at)
        .bind(self.playback_position)
        .bind(self.last_played_at)
        .bind(self.subtitle_idx)
        .bind(self.audio_idx)
        .execute(db)
        .await?;

        Ok(())
    }

    pub async fn get_by_filter(
        db: &SqlitePool,
        filter: &UserMediaStateFilter,
    ) -> Result<FilterResult<Self>> {
        let mut count_qb = sqlx::QueryBuilder::new(
            "SELECT COUNT(*) as count FROM user_media_state WHERE 1=1",
        );
        let mut records_qb =
            sqlx::QueryBuilder::new("SELECT * FROM user_media_state WHERE 1=1");

        for qb in [&mut count_qb, &mut records_qb] {
            if let Some(user_id) = &filter.user_id {
                qb.push(" AND user_id = ")
                    .push_bind(user_id);
            }
            if let Some(media_ids) = &filter.media_id {
                qb.push_in("media_id", &media_ids);
            }
            if let Some(played) = &filter.played {
                if filter
                    .resumable
                    .unwrap_or(false)
                {
                    qb.push(
                        " AND (play_count > 0 OR (play_count = 0 AND playback_position > 0))",
                    );
                } else {
                    qb.push(" AND play_count > 0");
                }
            }
            if let Some(favorite) = &filter.favorite {
                qb.push(" AND favorite = ")
                    .push_bind(favorite);
            }
            if let Some(watchlist) = &filter.watchlist {
                qb.push(" AND watchlist = ")
                    .push_bind(watchlist);
            }
            if let Some(ignored) = &filter.ignored {
                qb.push(" AND ignored = ")
                    .push_bind(ignored);
            }
        }

        if let Some(limit) = &filter.limit {
            records_qb
                .push(" LIMIT ")
                .push_bind(limit);
        }
        if let Some(offset) = &filter.offset {
            records_qb
                .push(" OFFSET ")
                .push_bind(offset);
        }

        let (count, records) = tokio::join!(
            async {
                let query = count_qb.build();
                let row = query
                    .fetch_one(db)
                    .await;
                row.map(|r| r.get::<i64, _>(0) as usize)
            },
            async {
                let query = records_qb.build_query_as::<UserMediaState>();
                query
                    .fetch_all(db)
                    .await
            }
        );

        Ok(FilterResult {
            records: records?,
            total_count: count?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct HomeSection {
    pub order: i64,
    pub kind: String,
}

#[derive(Debug, Clone, default2::Default, Serialize, Deserialize, sqlx::FromRow)]
pub struct JellyfinDisplayPrefsData {
    pub view_type: Option<String>,
    pub sort_by: Option<String>,
    pub index_by: Option<String>,
    #[default(false)]
    pub remember_indexing: bool,
    #[default(250)]
    pub primary_image_height: i64,
    #[default(250)]
    pub primary_image_width: i64,
    #[serde(default)]
    pub custom_prefs: HashMap<String, Option<String>>,
    #[default(ScrollDirection::Horizontal)]
    pub scroll_direction: ScrollDirection,
    #[default(true)]
    pub show_backdrop: bool,
    pub remember_sorting: bool,
    #[default(SortOrder::Ascending)]
    pub sort_order: SortOrder,
    pub show_sidebar: bool,
    pub home_sections: Option<Vec<HomeSection>>,
}

pub fn default_homescreen_custom_prefs() -> HashMap<String, Option<String>> {
    [
        ("homesection0", "smalllibrarytiles"),
        ("homesection1", "resume"),
        ("homesection2", "nextup"),
        ("homesection3", "latestmedia"),
        ("homesection4", "livetv"),
        ("homesection5", "none"),
        ("homesection6", "none"),
        ("homesection7", "none"),
        ("homesection8", "none"),
        ("homesection9", "none"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), Some(v.to_string())))
    .collect()
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct JellyfinDisplayPrefs {
    pub id: String,
    pub user_id: Uuid,
    pub client: Option<String>,
    pub data: sqlx::types::Json<JellyfinDisplayPrefsData>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, sqlx::FromRow)]
pub struct JellyfinDisplayPrefsFilter {
    pub id: Option<Vec<String>>,
    pub user_id: Option<Uuid>,
    pub client: Option<String>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub total_count: bool,
}

impl JellyfinDisplayPrefs {
    pub async fn save(&self, db: &SqlitePool) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO jellyfin_display_prefs (id, user_id, client, data)
            VALUES (?1, ?2, ?3, ?4)
            ON CONFLICT(id, user_id, client) DO UPDATE SET
                data = excluded.data
            "#,
        )
        .bind(&self.id)
        .bind(self.user_id)
        .bind(&self.client)
        .bind(&self.data)
        .execute(db)
        .await?;

        Ok(())
    }

    pub async fn get_by_filter(
        db: &sqlx::SqlitePool,
        filter: &JellyfinDisplayPrefsFilter,
    ) -> Result<FilterResult<Self>> {
        let mut count_qb = sqlx::QueryBuilder::new(
            "SELECT COUNT(*) as count FROM jellyfin_display_prefs WHERE 1=1",
        );
        let mut records_qb =
            sqlx::QueryBuilder::new("SELECT * FROM jellyfin_display_prefs WHERE 1=1");

        for qb in [&mut count_qb, &mut records_qb] {
            if let Some(id) = &filter.id {
                qb.push_in("id", &id);
            }
            if let Some(client) = &filter.client {
                qb.push(" AND client = ")
                    .push_bind(client);
            }
            if let Some(user_id) = &filter.user_id {
                qb.push(" AND user_id = ")
                    .push_bind(user_id);
            }
        }

        if let Some(limit) = &filter.limit {
            records_qb
                .push(" LIMIT ")
                .push_bind(limit);
        }

        if let Some(offset) = &filter.offset {
            records_qb
                .push(" OFFSET ")
                .push_bind(offset);
        }

        let (count, records) = tokio::join!(
            async {
                let query = count_qb.build();
                let row = query
                    .fetch_one(db)
                    .await;
                row.map(|r| r.get::<i64, _>(0) as usize)
            },
            async {
                let query = records_qb.build_query_as::<Self>();
                query
                    .fetch_all(db)
                    .await
            }
        );

        Ok(FilterResult {
            records: records?,
            total_count: if filter.total_count { count? } else { 0 },
        })
    }
}

#[cfg(test)]
mod pbkdf2_verify_tests {
    use super::*;
    use base64::Engine as _;

    /// Build a Jellyfin-format `$PBKDF2-SHA512$iterations=N$salt$hash` string for
    /// a known password, using the same primitives the verifier uses.
    fn jellyfin_hash(password: &str, iterations: u32, salt: &[u8]) -> String {
        let mut derived = vec![0_u8; 64];
        pbkdf2_hmac::<Sha512>(password.as_bytes(), salt, iterations, &mut derived);
        format!(
            "$PBKDF2-SHA512$iterations={iterations}${}${}",
            STANDARD.encode(salt),
            STANDARD.encode(&derived),
        )
    }

    #[test]
    fn accepts_correct_password() {
        let hash = jellyfin_hash("hunter2", 210_000, b"a-random-salt");
        assert!(verify_jellyfin_pbkdf2_sha512(&hash, "hunter2"));
    }

    #[test]
    fn rejects_wrong_password() {
        let hash = jellyfin_hash("hunter2", 210_000, b"a-random-salt");
        assert!(!verify_jellyfin_pbkdf2_sha512(&hash, "hunter3"));
        assert!(!verify_jellyfin_pbkdf2_sha512(&hash, ""));
    }

    #[test]
    fn accepts_unpadded_base64() {
        // Jellyfin hashes are sometimes stored without base64 padding; the
        // verifier must accept both padded and unpadded encodings.
        let salt = b"sixteen-byte-slt";
        let mut derived = vec![0_u8; 64];
        pbkdf2_hmac::<Sha512>(b"pw", salt, 1_000, &mut derived);
        let hash = format!(
            "$PBKDF2-SHA512$iterations=1000${}${}",
            STANDARD_NO_PAD.encode(salt),
            STANDARD_NO_PAD.encode(&derived),
        );
        assert!(verify_jellyfin_pbkdf2_sha512(&hash, "pw"));
    }

    #[test]
    fn rejects_malformed_hashes() {
        let valid_hash = jellyfin_hash("pw", 1_000, b"salt");

        // Wrong algorithm label.
        assert!(!verify_jellyfin_pbkdf2_sha512(
            &valid_hash.replace("PBKDF2-SHA512", "PBKDF2-SHA256"),
            "pw",
        ));
        // Zero iterations are rejected before any hashing happens.
        assert!(!verify_jellyfin_pbkdf2_sha512(
            "$PBKDF2-SHA512$iterations=0$c2FsdA==$c2FsdA==",
            "pw",
        ));
        // Non-numeric iteration count.
        assert!(!verify_jellyfin_pbkdf2_sha512(
            "$PBKDF2-SHA512$iterations=abc$c2FsdA==$c2FsdA==",
            "pw",
        ));
        // Not enough fields.
        assert!(!verify_jellyfin_pbkdf2_sha512(
            "$PBKDF2-SHA512$iterations=1000",
            "pw",
        ));
        // Trailing extra field.
        assert!(!verify_jellyfin_pbkdf2_sha512(
            &format!("{valid_hash}$extra"),
            "pw"
        ));
        // Outright garbage.
        assert!(!verify_jellyfin_pbkdf2_sha512("", "pw"));
        assert!(!verify_jellyfin_pbkdf2_sha512("not-a-hash", "pw"));
    }
}

/// Resolves the target user from `user_id` path param or `userId` query param.
/// Falls back to the session user when neither is present.
/// Admins may target any user; non-admins may only target themselves.
impl FromRequestParts<crate::AppState> for User {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &crate::AppState,
    ) -> Result<Self, Self::Rejection> {
        use crate::db::auth::AuthSession;
        use axum::extract::Path;

        let session = AuthSession::from_request_parts(parts, state).await?;

        let user_id = Path::<HashMap<String, String>>::from_request_parts(parts, state)
            .await
            .ok()
            .and_then(|Path(p)| {
                p.get("user_id")
                    .and_then(|s| Uuid::parse_str(s).ok())
            })
            .or_else(|| {
                parts
                    .uri
                    .query()
                    .and_then(|q| {
                        serde_urlencoded::from_str::<HashMap<String, String>>(q).ok()
                    })
                    .and_then(|m| {
                        m.get("userId")
                            .and_then(|s| Uuid::parse_str(s).ok())
                    })
            })
            .unwrap_or(
                session
                    .user
                    .id,
            );

        if user_id
            == session
                .user
                .id
        {
            return Ok(session.user);
        }

        if !session
            .user
            .is_admin
        {
            return Err(anyhow!("Forbidden").context_forbidden("Forbidden"));
        }

        User::get_by_id(
            &state
                .ctx
                .db,
            &user_id,
        )
        .await
        .map_err(|e| anyhow!(e).context_internal("db error"))?
        .context_not_found("user not found")
    }
}
