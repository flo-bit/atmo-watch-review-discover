-- Spoiler classification. Additive only; the running version ignores these columns.
-- spoilers:        our classification (NULL unknown, 0 no, 1 yes)
-- spoiler_remote:  what the published PDS record carries (NULL: field absent)
--                  New creates set it together with spoilers; retro updates set it after a verified putRecord.
-- spoiler_note:    terminal reason the retro job gave up on a row (source_changed, record_absent, record_changed, ai_failed)
-- spoiler_attempts: retro AI attempts, capped
ALTER TABLE posts ADD COLUMN spoilers INTEGER CHECK (spoilers IN (0, 1));
ALTER TABLE posts ADD COLUMN spoiler_remote INTEGER CHECK (spoiler_remote IN (0, 1));
ALTER TABLE posts ADD COLUMN spoiler_note TEXT;
ALTER TABLE posts ADD COLUMN spoiler_attempts INTEGER NOT NULL DEFAULT 0;
-- Retro classification queue: decided rows without a result.
CREATE INDEX posts_spoiler_todo ON posts (status, stage) WHERE spoilers IS NULL AND spoiler_note IS NULL;
-- Retro PDS updates: published rows classified as spoilers whose record does not say so yet.
CREATE INDEX posts_spoiler_update ON posts (updated_at) WHERE status = 'published' AND spoilers = 1 AND spoiler_remote IS NULL AND spoiler_note IS NULL;
