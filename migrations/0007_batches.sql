-- Temporary settlement guard and crash journal, not an audit log. No post text.
CREATE TABLE in_flight (
    id TEXT PRIMARY KEY,
    month TEXT NOT NULL,
    day TEXT NOT NULL,
    holds TEXT NOT NULL,
    work TEXT NOT NULL,
    settled INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

-- Aggregate diagnostics since cutover only. Do not reset the existing spend ledgers.
ALTER TABLE budget_month ADD COLUMN gross_holds INTEGER NOT NULL DEFAULT 0;
ALTER TABLE budget_month ADD COLUMN failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE budget_month ADD COLUMN unlaunched INTEGER NOT NULL DEFAULT 0;

-- Seek past skipped authors, including long runs with an identical timestamp.
-- Keep the prior names and predicates so the previous worker can still use them.
DROP INDEX posts_live_pending;
CREATE INDEX posts_live_pending ON posts (event_ms, uri)
    WHERE source = 'live' AND status = 'pending';
DROP INDEX posts_live_publishing;
CREATE INDEX posts_live_publishing ON posts (updated_at, uri)
    WHERE source = 'live' AND status = 'publishing';
DROP INDEX posts_spoiler_update;
CREATE INDEX posts_spoiler_update ON posts (updated_at, uri)
    WHERE status = 'published' AND spoilers = 1 AND spoiler_remote IS NULL AND spoiler_note IS NULL;
DROP INDEX posts_missing_spoilers;
CREATE INDEX posts_missing_spoilers ON posts (status, updated_at, uri)
    WHERE spoilers IS NULL AND spoiler_note IS NULL
    AND (status IN ('publishing', 'published') OR (status = 'pending' AND stage = 2));
