-- Faster backfill. Additive only, so a running older deployment keeps working until replaced.

-- PDS write state for rows in 'publishing':
--   NULL  never sent by this version (legacy rows with attempts > 0 are treated as unknown)
--   'sent'  an applyWrites call was made and its outcome is unknown until verified
--   'clear' verified absent on the PDS, or the PDS definitively refused the call
ALTER TABLE posts ADD COLUMN write_state TEXT;
-- Backfill AI job claim. Results are written only while the row still carries this claim,
-- so a stale job can never touch a row that was invalidated, replaced or reclaimed.
ALTER TABLE posts ADD COLUMN claim TEXT;
ALTER TABLE posts ADD COLUMN claim_until INTEGER;

-- Leases for jobs other than the main run (lease id = 1). AI reservations accept either.
CREATE TABLE job_lease (
	name TEXT PRIMARY KEY,
	token TEXT NOT NULL,
	expires_at INTEGER NOT NULL
);

-- PDS write rate-limit points reserved per UTC minute (unix seconds / 60), before each call.
-- applyWrites costs 3 per create; deleteRecord 1; legacy putRecord cost 2.
CREATE TABLE write_points (
	minute INTEGER PRIMARY KEY,
	points INTEGER NOT NULL
);
-- Seed from mentions published in the last 24 hours, at the create price.
INSERT INTO write_points (minute, points)
	SELECT updated_at / 60000, 3 * count(*) FROM posts
	WHERE status = 'published' AND updated_at >= (CAST(strftime('%s', 'now') AS INTEGER) - 86400) * 1000
	GROUP BY 1;
