-- Only while paused and after the checks in OPERATIONS.md. One atomic INSERT.
-- A collision must fail, never replace an existing association or uncertain write.
WITH entries AS (
    SELECT kind, j.value AS v, j.value->>'uri' AS uri
    FROM live_pages, json_each(items) j
)
INSERT INTO posts (uri, did, rkey, cid, status, stage, text, link_title,
    subject_created_at, event_ms, attempts, next_at, sentiment, reason, updated_at)
SELECT uri,
    CASE kind WHEN 'pending' THEN v->>'did' ELSE substr(uri, 6, instr(uri, '/app.bsky.feed.post/') - 6) END,
    substr(uri, instr(uri, '/app.bsky.feed.post/') + length('/app.bsky.feed.post/')),
    v->>'cid', CASE kind WHEN 'pending' THEN 'pending' ELSE 'rejected' END,
    coalesce(v->>'stage', 0), v->>'text', v->>'link_title',
    coalesce(v->>'subject_created_at', '1970-01-01T00:00:00.000Z'), coalesce(v->>'event_ms', 0),
    coalesce(v->>'attempts', 0), coalesce(v->>'next_at', 0), v->>'sentiment',
    CASE kind WHEN 'seen' THEN 'compact_reject' END,
    coalesce((v->>'until') - 21600000, v->>'event_ms')
FROM entries;
