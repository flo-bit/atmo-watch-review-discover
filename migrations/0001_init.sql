-- Review discovery: operational state only. The publisher PDS is authoritative for published mentions.

-- Single-writer lease. Every checkpoint commit and AI reservation is fenced on the holder's token.
CREATE TABLE lease (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	token TEXT NOT NULL,
	expires_at INTEGER NOT NULL
);

-- Inserting 0 violates the CHECK and aborts the surrounding batch (used as a fence).
CREATE TABLE fence (ok INTEGER NOT NULL CHECK (ok = 1));

-- Last fully handled Jetstream seq. Jetstream cursors are inclusive, so events <= seq are skipped.
CREATE TABLE checkpoint (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	seq INTEGER,
	updated_at INTEGER NOT NULL
);

CREATE TABLE meta (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

-- AI budget per UTC month in integer pico-USD (1 USD = 1e12).
-- reserved_pico includes in-flight holds, unknown outcomes and settled costs.
CREATE TABLE budget_month (
	month TEXT PRIMARY KEY,
	reserved_pico INTEGER NOT NULL DEFAULT 0 CHECK (reserved_pico >= 0),
	overrun_pico INTEGER NOT NULL DEFAULT 0,
	attempts INTEGER NOT NULL DEFAULT 0,
	disabled INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE ai_attempt (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	month TEXT NOT NULL,
	model TEXT NOT NULL,
	hold_pico INTEGER NOT NULL,
	actual_pico INTEGER,
	status TEXT NOT NULL CHECK (status IN ('reserved', 'settled', 'failed')),
	created_at INTEGER NOT NULL
);
CREATE INDEX ai_attempt_created ON ai_attempt (created_at);

-- One row per source post the service still has to act on or must be able to invalidate.
-- pending: candidate awaiting AI and matching (keeps text until decided)
-- publishing: decided, record write pending or unconfirmed (no text kept)
-- published: minimal lookup for edits and deletes
-- retract: published record must be deleted from the PDS
-- rejected, dry_run: short-lived tombstones that prevent re-spending on duplicate delivery
CREATE TABLE posts (
	uri TEXT PRIMARY KEY,
	did TEXT NOT NULL,
	rkey TEXT NOT NULL,
	cid TEXT NOT NULL,
	status TEXT NOT NULL CHECK (status IN ('pending', 'publishing', 'published', 'retract', 'rejected', 'dry_run')),
	stage INTEGER NOT NULL DEFAULT 0,
	text TEXT,
	link_title TEXT,
	subject_created_at TEXT NOT NULL,
	event_ms INTEGER NOT NULL,
	attempts INTEGER NOT NULL DEFAULT 0,
	next_at INTEGER NOT NULL DEFAULT 0,
	sentiment INTEGER,
	title TEXT,
	year INTEGER,
	tmdb_id INTEGER,
	-- createdAt of the mention record, fixed when publication is decided so retries are identical.
	record_created_at TEXT,
	reason TEXT,
	updated_at INTEGER NOT NULL
);
CREATE INDEX posts_status_next ON posts (status, next_at);
CREATE INDEX posts_status_updated ON posts (status, updated_at);
