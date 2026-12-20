-- posts remains the outbox, association index, legacy queue and TMDB retry queue.
CREATE TABLE live_pages (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('pending', 'seen')),
    items TEXT NOT NULL CHECK (json_valid(items))
);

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
