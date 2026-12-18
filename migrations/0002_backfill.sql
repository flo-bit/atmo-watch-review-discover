-- Historical candidates imported from the local backfill CLI share the posts table, so edits,
-- deletes, idempotency and publication work the same way. They never expire by age.
ALTER TABLE posts ADD COLUMN source TEXT NOT NULL DEFAULT 'live' CHECK (source IN ('live', 'backfill'));
-- Fair order set by the CLI: per-critic newest-first position, so lower ranks interleave critics.
ALTER TABLE posts ADD COLUMN bf_rank INTEGER;
CREATE INDEX posts_source_status_rank ON posts (source, status, bf_rank);

-- Gross AI cost per UTC day across all pools (holds until settled, then reported cost).
-- Summed over the last 31 days to stay under the gateway's sliding 30-day spend rule.
CREATE TABLE ai_day (
	day TEXT PRIMARY KEY,
	charged_pico INTEGER NOT NULL DEFAULT 0
);
INSERT INTO ai_day (day, charged_pico)
	SELECT strftime('%Y-%m-%d', created_at / 1000, 'unixepoch'), sum(coalesce(actual_pico, hold_pico))
	FROM ai_attempt GROUP BY 1;

-- Which budget pool an attempt was charged to: a UTC month for live, 'backfill' for the one-time pool.
ALTER TABLE ai_attempt ADD COLUMN day TEXT;
