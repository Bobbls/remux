use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use tracing::info;

use super::{ProgressReporter, Task, TaskCategory, TaskService};
use crate::AppContext;

/// Rows sampled per index. SQLite's recommended bound for routine
/// re-analysis: it keeps the pass to seconds on a library this size
/// (measured 12 s over 1.6 M media rows) while still producing estimates
/// good enough for the planner.
const ANALYSIS_LIMIT: i64 = 1000;

/// Refresh the query planner's statistics.
///
/// `migrate()` already runs `PRAGMA optimize` at startup, but that only
/// re-analyzes based on changes SQLite observed **on the current connection**.
/// Growth that accumulates across restarts is therefore invisible to it, and
/// on this install the stats drifted ~100x: `sqlite_stat1` claimed ~801 rows
/// per `media.kind` when the true figure was ~83,000. The planner believed
/// `kind IN ('movie','episode')` was highly selective, chose
/// `idx_media_kind_avail_sentinel`, and evaluated the availability predicate
/// plus two correlated subqueries over ~900k rows before sorting.
///
/// Measured on 2026-10-19, the home-screen "latest unplayed" query:
///
///   before: 8.1 s, SEARCH media USING INDEX idx_media_kind_avail_sentinel
///   after:  1.4 s, SEARCH media USING COVERING INDEX idx_media_kind_created_at_id
///
/// In production that query was logged at **10.9 s to return 60 rows**, and
/// it is a large part of why connection-pool acquisition was backing up to 16
/// seconds — which slows every request, music resolution included.
pub struct AnalyzeDatabaseTask;

#[async_trait]
impl Task for AnalyzeDatabaseTask {
    fn key(&self) -> &str {
        "AnalyzeDatabase"
    }
    fn name(&self) -> &str {
        "Refresh Database Statistics"
    }
    fn description(&self) -> &str {
        "Re-samples index statistics so the query planner keeps choosing the right indexes as the library grows."
    }
    fn short_description(&self) -> &str {
        "Keeps query planner statistics fresh"
    }
    fn category(&self) -> TaskCategory {
        TaskCategory::Maintenance
    }

    async fn run(
        &self,
        ctx: AppContext,
        _tasks: Arc<TaskService>,
        progress: ProgressReporter,
    ) -> Result<()> {
        let started = std::time::Instant::now();
        // Both pragmas and ANALYZE must land on the same connection:
        // analysis_limit is per-connection, so running it through the pool
        // separately would leave ANALYZE unbounded.
        let mut conn = ctx
            .db
            .acquire()
            .await?;
        sqlx::query(&format!("PRAGMA analysis_limit={ANALYSIS_LIMIT}"))
            .execute(&mut *conn)
            .await?;
        progress.set(10.0);
        sqlx::query("ANALYZE")
            .execute(&mut *conn)
            .await?;
        progress.set(100.0);
        info!(
            elapsed_secs = started
                .elapsed()
                .as_secs_f32(),
            "refreshed database statistics"
        );
        Ok(())
    }
}
