-- Keep the query planner's statistics fresh as the library grows.
--
-- `migrate()` runs `PRAGMA optimize` at startup, but that only re-analyzes on
-- the basis of changes SQLite saw on the current connection, so drift that
-- accumulates across restarts never triggers it. On this install the stats had
-- gone ~100x stale -- sqlite_stat1 claimed ~801 rows per media.kind against a
-- true ~83,000 -- and the planner consequently treated
-- `kind IN ('movie','episode')` as highly selective. The home-screen "latest
-- unplayed" query was logged at 10.9 s to return 60 rows, and was a large part
-- of why pool acquisition backed up to 16 s.
--
-- 05:00 sits after RefreshLibrary (04:00), so the day's import is reflected in
-- the statistics rather than analyzed just before it lands.
INSERT OR IGNORE INTO task_triggers (id, task_id, kind, time_limit_hours, cron) VALUES
    ('default-analyzedatabase-daily', 'AnalyzeDatabase', 'DailyTrigger', NULL, '0 0 5 * * *');
