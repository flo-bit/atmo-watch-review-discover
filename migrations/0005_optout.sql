-- Opt-outs (blocks of the publisher, AI inference denials). Additive only.
-- Lets the per-run opt-out statements find an author's rows by index instead of scanning posts.
CREATE INDEX posts_did_status ON posts (did, status);
