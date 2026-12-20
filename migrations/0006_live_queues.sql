-- Only index rows that can actually be selected. Keep historical posts and their
-- URI and author indexes for deduplication, invalidations and opt-outs.
CREATE INDEX posts_live_pending ON posts (event_ms)
	WHERE source = 'live' AND status = 'pending';
CREATE INDEX posts_live_tombstones ON posts (updated_at)
	WHERE source = 'live' AND status IN ('rejected', 'dry_run');
CREATE INDEX posts_live_publishing ON posts (updated_at)
	WHERE source = 'live' AND status = 'publishing';
CREATE INDEX posts_retract ON posts (next_at) WHERE status = 'retract';
CREATE INDEX posts_missing_spoilers ON posts (updated_at)
	WHERE spoilers IS NULL AND spoiler_note IS NULL
	AND (status IN ('publishing', 'published') OR (status = 'pending' AND stage = 2));

-- Avoid maintaining broad indexes for every candidate and every status change.
DROP INDEX posts_status_next;
DROP INDEX posts_status_updated;
DROP INDEX posts_source_status_rank;
DROP INDEX posts_spoiler_todo;
