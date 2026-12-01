use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::{
    ConnectOptions as _, SqlitePool,
    sqlite::{
        SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous,
    },
};
use std::{str::FromStr, time::Duration};
use tracing::{info, warn};
use uuid::Uuid;
pub mod activity;
pub mod api_key;
pub mod auth;
pub mod image;
pub mod iptv;
pub mod media;
pub mod settings;
pub mod stream_group;
pub mod task;
pub mod translation;
pub mod user;
pub mod user_media_tracker;
pub mod webhook;
pub use activity::*;
pub use api_key::*;
pub use image::*;
pub use iptv::*;
pub use media::*;
pub use settings::*;
pub use stream_group::*;
pub use task::*;
pub use translation::*;
pub use user::*;
pub use user_media_tracker::*;
pub use webhook::*;

pub async fn connect(
    url: &str,
    slow_query_threshold_ms: u64,
    max_connections: u32,
) -> Result<SqlitePool> {
    let opts = SqliteConnectOptions::from_str(url)?
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .pragma("wal_autocheckpoint", "1000")
        .pragma("cache_size", "-16384")
        .pragma("mmap_size", "33554432")
        .pragma("temp_store", "memory")
        // Allow up to 10s of retrying when blocked by another connection's
        // write lock. This is what makes wal_checkpoint(TRUNCATE) actually
        // wait for in-flight reads to finish instead of giving up immediately.
        .busy_timeout(Duration::from_secs(10))
        .log_slow_statements(
            log::LevelFilter::Warn,
            Duration::from_millis(slow_query_threshold_ms),
        );
    // SQLite in WAL mode allows unlimited *concurrent readers* (only writers
    // serialise, and those are additionally gated by DB_WRITE_SEMAPHORE). A
    // small pool therefore does not protect the database — it just queues
    // readers. Measured: 13 concurrent `/items` requests against a 5-connection
    // pool inflated per-request latency from 57 ms to 552 ms purely from
    // waiting for a connection. Sized via `Config::db_max_connections`.
    // In-memory SQLite databases are per-connection; a pool with >1 connection
    // gives each connection its own independent database, making inserts on one
    // connection invisible to queries on another. Cap to 1 for :memory: URLs.
    let max_conns = if url.contains(":memory:") {
        1
    } else {
        max_connections
    };
    Ok(SqlitePoolOptions::new()
        .max_connections(max_conns)
        .connect_with(opts)
        .await?)
}

const LAST_PRE_SQUASH: i64 = 202606140004; // last migration on main before this PR
const SQUASH_VERSION: i64 = 202606140005; // squash migration version

async fn prepare_squash(pool: &SqlitePool) -> Result<()> {
    let last: Option<i64> = sqlx::query_scalar(
        "SELECT version FROM _sqlx_migrations \
         WHERE success = TRUE ORDER BY version DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();

    match last {
        None => {
            // Retained feature migrations predate the squash version but refer
            // to media_relations. Bootstrap it for a fresh database; the squash
            // later sees the complete table and adds the remaining indexes.
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS media_relations (\
                    relation_id TEXT NOT NULL PRIMARY KEY, \
                    left_media_id TEXT NOT NULL, \
                    right_media_id TEXT NOT NULL REFERENCES media(id) ON DELETE CASCADE, \
                    weight INTEGER, \
                    role TEXT, \
                    character TEXT\
                )",
            )
            .execute(pool)
            .await?;
        }
        Some(v) if v < LAST_PRE_SQUASH => anyhow::bail!(
            "Database schema is outdated. Please update to remux v0.8.0 first, \
             then upgrade to this version."
        ),
        Some(v) if v < SQUASH_VERSION => {
            sqlx::query("DELETE FROM _sqlx_migrations")
                .execute(pool)
                .await?;
        }
        Some(_) => {
            // The squash migration may be edited (e.g. to update seed data).
            // Patch the stored checksum to match the current file so sqlx
            // accepts it without re-executing the migration.
            if let Some(m) = sqlx::migrate!("./migrations")
                .migrations
                .iter()
                .find(|m| m.version == SQUASH_VERSION)
            {
                sqlx::query(
                    "UPDATE _sqlx_migrations SET checksum = ? WHERE version = ?",
                )
                .bind(
                    m.checksum
                        .as_ref(),
                )
                .bind(SQUASH_VERSION)
                .execute(pool)
                .await?;
            }
        }
    }
    Ok(())
}

/// Fixed bugs in this migration's own SQL after it had already shipped (a
/// 3+-way duplicate cluster sharing one relation target, then a loser whose
/// winner was itself a loser — see the file's current comments for the
/// fixes). Installs where it already ran successfully before a fix must not
/// be told "previously applied but has been modified" on upgrade: patch the
/// stored checksum to match the corrected file, exactly like `prepare_squash`
/// does for the squash migration, so they're treated as already-satisfied
/// rather than re-run or rejected. Installs where it never succeeded (the
/// bugs above, or brand new) are unaffected — they just run the fixed
/// version fresh.
const DEDUPE_EXTERNAL_IDS_VERSION: i64 = 202609080001;

async fn patch_migration_checksum(pool: &SqlitePool, version: i64) -> Result<()> {
    let already_succeeded: Option<i64> = sqlx::query_scalar(
        "SELECT version FROM _sqlx_migrations WHERE version = ? AND success = TRUE",
    )
    .bind(version)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();
    let Some(_) = already_succeeded else {
        return Ok(());
    };
    if let Some(m) = sqlx::migrate!("./migrations")
        .migrations
        .iter()
        .find(|m| m.version == version)
    {
        sqlx::query("UPDATE _sqlx_migrations SET checksum = ? WHERE version = ?")
            .bind(
                m.checksum
                    .as_ref(),
            )
            .bind(version)
            .execute(pool)
            .await?;
    }
    Ok(())
}

pub async fn migrate(pool: &SqlitePool) -> Result<()> {
    prepare_squash(pool).await?;
    patch_migration_checksum(pool, DEDUPE_EXTERNAL_IDS_VERSION).await?;
    sqlx::migrate!("./migrations")
        .set_ignore_missing(true)
        .run(pool)
        .await?;

    vacuum_if_needed(pool).await?;
    // Ensure query-planner statistics are fresh on every startup. PRAGMA optimize
    // only re-analyzes tables/indexes where stats are significantly out of date,
    // so it is fast on subsequent startups and repairs any stale stats from
    // installs that pre-date the per-task PRAGMA optimize.
    sqlx::query("PRAGMA optimize")
        .execute(pool)
        .await?;
    Ok(())
}

async fn vacuum_if_needed(pool: &SqlitePool) -> Result<()> {
    let freelist: i64 = sqlx::query_scalar("PRAGMA freelist_count")
        .fetch_one(pool)
        .await
        .unwrap_or(0);
    if freelist > 50_000 {
        info!(
            freelist_pages = freelist,
            "vacuuming database to reclaim freed pages"
        );
        let mut conn = pool
            .acquire()
            .await?;
        // VACUUM's internal sort operations use temp storage. The pool uses
        // temp_store=memory for query performance, but that causes OOM on large
        // databases during VACUUM. Switch to file-backed temp for this operation.
        sqlx::query("PRAGMA temp_store = 1")
            .execute(&mut *conn)
            .await?;
        sqlx::query("VACUUM")
            .execute(&mut *conn)
            .await?;
        sqlx::query("PRAGMA temp_store = 2")
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Populate `user_media_state.media_raw` for rows written before it existed,
/// and rebuild rows still holding the old full-JSON format (starts with `{`)
/// into the compact `identity_key()` format matching now expects — see
/// `MediaIdRaw::identity_key` for why the format changed. Idempotent: once
/// every row is in the new format, both `WHERE` guards below match nothing.
pub(crate) async fn backfill_user_media_raw(pool: &SqlitePool) -> Result<()> {
    // Old-JSON rows can be converted in place — the identity was already
    // fully captured at write time, so this needs no live `media` row.
    // That matters: this is what makes orphaned rows recoverable too — the
    // exact rows a library purge leaves behind, where `media_id` no longer
    // resolves to anything and a `Media::get_by_id`-based rebuild (below)
    // would just skip them, leaving them permanently unmatchable once the
    // item is reimported under a new id.
    let json_rows: Vec<(Uuid, Uuid, String)> = sqlx::query_as(
        "SELECT user_id, media_id, media_raw FROM user_media_state WHERE media_raw LIKE '{%'",
    )
    .fetch_all(pool)
    .await?;

    for (user_id, media_id, old_json) in json_rows {
        let Ok(raw) = serde_json::from_str::<MediaIdRaw>(&old_json) else {
            continue;
        };
        let Some(raw_json) = raw.identity_key() else {
            continue;
        };
        sqlx::query(
            "UPDATE user_media_state SET media_raw = ? WHERE user_id = ? AND media_id = ?",
        )
        .bind(raw_json)
        .bind(user_id)
        .bind(media_id)
        .execute(pool)
        .await
        .ok();
    }

    // NULL rows have no stored identity to transcode — the only source left
    // is the current media row, so these can only be backfilled while it
    // still exists. Rows whose media has since been purged stay NULL; there
    // is no data left to derive an identity from.
    let null_rows: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT user_id, media_id FROM user_media_state WHERE media_raw IS NULL",
    )
    .fetch_all(pool)
    .await?;

    for (user_id, media_id) in null_rows {
        let Ok(Some(media)) = Media::get_by_id(pool, &media_id).await else {
            continue;
        };
        let ancestor_ext = user::load_ancestor_ext(pool, &media).await;
        let raw = media.identity_raw(ancestor_ext.as_ref());
        let Some(raw_json) = raw.identity_key() else {
            continue;
        };
        sqlx::query(
            "UPDATE user_media_state SET media_raw = ? WHERE user_id = ? AND media_id = ?",
        )
        .bind(raw_json)
        .bind(user_id)
        .bind(media_id)
        .execute(pool)
        .await
        .ok();
    }

    Ok(())
}

pub async fn checkpoint_db(pool: &SqlitePool) {
    if let Err(e) = sqlx::query("PRAGMA wal_checkpoint(FULL)")
        .execute(pool)
        .await
    {
        tracing::warn!(error = %e, "WAL checkpoint failed");
    }
}

#[derive(
    Copy,
    Serialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    Deserialize,
    Hash,
    strum_macros::Display,
    strum_macros::EnumString,
)]
#[serde(rename_all = "PascalCase")]
pub enum SortOrder {
    Ascending,
    Descending,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub enum ScrollDirection {
    Horizontal,
    Vertical,
}

pub struct FilterResult<T> {
    pub records: Vec<T>,
    pub total_count: usize,
}

pub(crate) const SQLITE_BIND_LIMIT: usize = 900;

trait QueryBuilderExt<'q> {
    fn push_in<T>(&mut self, column: &str, values: &'q [T])
    where
        T: Send
            + Sync
            + for<'a> sqlx::Encode<'a, sqlx::Sqlite>
            + sqlx::Type<sqlx::Sqlite>
            + 'q;
}

impl<'q> QueryBuilderExt<'q> for sqlx::QueryBuilder<'q, sqlx::Sqlite> {
    fn push_in<T>(&mut self, column: &str, values: &'q [T])
    where
        T: Send
            + Sync
            + for<'a> sqlx::Encode<'a, sqlx::Sqlite>
            + sqlx::Type<sqlx::Sqlite>
            + 'q,
    {
        if values.is_empty() {
            return;
        };

        self.push(" AND (");
        for (idx, chunk) in values
            .chunks(SQLITE_BIND_LIMIT)
            .enumerate()
        {
            if idx > 0 {
                self.push(" OR ");
            }
            self.push(column);
            self.push(" IN (");

            let mut separated = self.separated(", ");
            for v in chunk {
                separated.push_bind(v);
            }

            self.push(")");
        }
        self.push(")");
    }
}

#[cfg(test)]
mod tests {
    /// SQL in this crate names media kinds as string literals (`kind = 'movie'`,
    /// `kind IN ('season', 'episode')`). Each must be a value `MediaKind` (or
    /// `OpendalKind`, for `opendal_files.media_kind`) actually stores, or a
    /// renamed variant would silently make a query match nothing.
    #[test]
    fn media_kind_literals_in_sql_are_real_kinds() {
        use std::str::FromStr;
        let kind_list = regex::Regex::new(
            r"(\w*kind)\s*(?:=|!=|<>|IN|NOT IN)\s*\(?\s*((?:'[a-z_]+'\s*,?\s*)+)",
        )
        .unwrap();
        let literal = regex::Regex::new(r"'([a-z_]+)'").unwrap();
        let mut checked = 0;
        let mut bad = vec![];
        let mut stack = vec![std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src"
        ))];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry
                    .unwrap()
                    .path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path
                    .extension()
                    .is_none_or(|e| e != "rs")
                {
                    continue;
                }
                let source = std::fs::read_to_string(&path).unwrap();
                for found in kind_list.captures_iter(&source) {
                    let column = &found[1];
                    for value in literal.captures_iter(&found[2]) {
                        let value = &value[1];
                        let known = match column {
                            "media_kind" => {
                                crate::addons::opendal::OpendalKind::from_str(value)
                                    .is_ok()
                            }
                            c if c.ends_with("kind")
                                && c != "program_kind"
                                && c != "collection_kind" =>
                            {
                                super::MediaKind::from_str(value).is_ok()
                            }
                            _ => true,
                        };
                        checked += 1;
                        if !known {
                            bad.push(format!(
                                "{}: {column} = '{value}'",
                                path.display()
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            checked > 50,
            "the scan found the SQL kind literals ({checked})"
        );
        assert!(bad.is_empty(), "unknown kinds in SQL: {bad:#?}");
    }

    /// X shares an imdb id with Y, and Y a tmdb id with Z, so the dedupe maps
    /// X -> Y -> Z. X's season must end up under Z, not under Y (itself a
    /// loser, whose delete would cascade the season away).
    #[tokio::test]
    async fn dedupe_follows_winner_chains() {
        let db = super::connect("sqlite::memory:", 10_000)
            .await
            .unwrap();
        // Schema as it was right before the dedupe, while duplicates could exist.
        let mut pre_dedupe = sqlx::migrate!("./migrations");
        pre_dedupe.migrations = pre_dedupe
            .migrations
            .iter()
            .filter(|m| m.version < super::DEDUPE_EXTERNAL_IDS_VERSION)
            .cloned()
            .collect();
        pre_dedupe
            .run(&db)
            .await
            .unwrap();
        sqlx::raw_sql(
            r#"
            INSERT INTO media (id, title, kind, external_ids, created_at, updated_at) VALUES
                ('z', 'Show', 'series', '{"tmdb": 1}', '2026-01-01', '2026-01-01'),
                ('y', 'Show', 'series', '{"tmdb": 1, "imdb": "tt1"}', '2026-01-02', '2026-01-02'),
                ('x', 'Show', 'series', '{"imdb": "tt1"}', '2026-01-03', '2026-01-03');
            INSERT INTO media (id, title, kind, parent_id, created_at, updated_at) VALUES
                ('season', 'Season 1', 'season', 'x', '2026-01-03', '2026-01-03');
            "#,
        )
        .execute(&db)
        .await
        .unwrap();

        sqlx::raw_sql(include_str!(
            "../../migrations/202609080001_dedupe_movie_series_external_ids.sql"
        ))
        .execute(&db)
        .await
        .unwrap();

        let parent: Option<String> =
            sqlx::query_scalar("SELECT parent_id FROM media WHERE id = 'season'")
                .fetch_optional(&db)
                .await
                .unwrap();
        assert_eq!(parent.as_deref(), Some("z"));
    }
}
