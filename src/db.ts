import type { NewCandidate } from './jetstream';

/** Statement that aborts the whole batch unless the lease is still held by `token`. */
export function fence(db: D1Database, token: string, nowMs: number): D1PreparedStatement {
	return db
		.prepare(
			`INSERT INTO fence (ok) SELECT CASE WHEN EXISTS
				(SELECT 1 FROM lease WHERE id = 1 AND token = ?1 AND expires_at > ?2) THEN 1 ELSE 0 END`
		)
		.bind(token, nowMs);
}

export function clearFence(db: D1Database): D1PreparedStatement {
	return db.prepare('DELETE FROM fence');
}

export async function acquireLease(db: D1Database, token: string, nowMs: number, ttlMs: number): Promise<boolean> {
	const row = await db
		.prepare(
			`INSERT INTO lease (id, token, expires_at) VALUES (1, ?1, ?2)
			 ON CONFLICT (id) DO UPDATE SET token = excluded.token, expires_at = excluded.expires_at
			 WHERE lease.expires_at <= ?3
			 RETURNING token`
		)
		.bind(token, nowMs + ttlMs, nowMs)
		.first<{ token: string }>();
	return row?.token === token;
}

export async function releaseLease(db: D1Database, token: string): Promise<void> {
	await db.prepare('UPDATE lease SET expires_at = 0 WHERE id = 1 AND token = ?1').bind(token).run();
}

export async function getCheckpoint(db: D1Database): Promise<number | null> {
	const row = await db.prepare('SELECT seq FROM checkpoint WHERE id = 1').first<{ seq: number | null }>();
	return row?.seq ?? null;
}

export async function getMeta(db: D1Database, key: string): Promise<string | null> {
	const row = await db.prepare('SELECT value FROM meta WHERE key = ?1').bind(key).first<{ value: string }>();
	return row?.value ?? null;
}

export function setMeta(db: D1Database, key: string, value: string): D1PreparedStatement {
	return db
		.prepare('INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value')
		.bind(key, value);
}

export function addMetaCount(db: D1Database, key: string, n: number): D1PreparedStatement {
	return db
		.prepare(
			`INSERT INTO meta (key, value) VALUES (?1, ?2)
			 ON CONFLICT (key) DO UPDATE SET value = CAST(CAST(meta.value AS INTEGER) + ?2 AS TEXT)`
		)
		.bind(key, String(n));
}

/** URIs among `uris` that have a row. Chunked to stay under D1's bound-parameter limit. */
export async function existingUris(db: D1Database, uris: string[]): Promise<Set<string>> {
	const found = new Set<string>();
	for (let i = 0; i < uris.length; i += 90) {
		const chunk = uris.slice(i, i + 90);
		const res = await db
			.prepare(`SELECT uri FROM posts WHERE uri IN (${chunk.map((_, j) => `?${j + 1}`).join(',')})`)
			.bind(...chunk)
			.all<{ uri: string }>();
		for (const r of res.results) found.add(r.uri);
	}
	return found;
}

/**
 * Invalidate what we track for one source post: published or in-flight mentions are queued
 * for retraction, other rows are dropped. With `keepCid`, the row for that exact version is
 * left alone (a create of a new version supersedes only older ones). Always applied,
 * whether or not a new candidate fits in the pending set.
 */
export function invalidateStatements(
	db: D1Database,
	uri: string,
	nowMs: number,
	keepCid: string | null = null
): D1PreparedStatement[] {
	const other = '(?3 IS NULL OR cid != ?3)';
	return [
		// Decided but never sent to the PDS: nothing to delete there.
		db
			.prepare(
				`DELETE FROM posts WHERE uri = ?1 AND ${other} AND status = 'publishing' AND write_state IS NULL AND attempts = 0`
			)
			.bind(uri, nowMs, keepCid),
		db
			.prepare(
				`UPDATE posts SET status = 'retract', text = NULL, link_title = NULL, attempts = 0, next_at = 0, claim = NULL, write_state = NULL,
				 reason = 'source_changed', updated_at = ?2
				 WHERE uri = ?1 AND ${other} AND status IN ('published', 'publishing')`
			)
			.bind(uri, nowMs, keepCid),
		db
			.prepare(`DELETE FROM posts WHERE uri = ?1 AND ${other} AND status IN ('pending', 'rejected', 'dry_run')`)
			.bind(uri, nowMs, keepCid)
	];
}

export async function pendingCount(db: D1Database): Promise<number> {
	// Live only: imported backfill rows must never crowd out live candidates.
	const row = await db.prepare("SELECT count(*) AS n FROM posts WHERE source = 'live' AND status = 'pending'").first<{ n: number }>();
	return row?.n ?? 0;
}

/** Store a new candidate, idempotent on URI. The caller bounds how many. */
export function insertCandidate(db: D1Database, c: NewCandidate, nowMs: number): D1PreparedStatement {
	return db
		.prepare(
			`INSERT INTO posts (uri, did, rkey, cid, status, text, link_title, subject_created_at, event_ms, updated_at)
			 VALUES (?1, ?2, ?3, ?4, 'pending', ?5, ?6, ?7, ?8, ?9)
			 ON CONFLICT (uri) DO NOTHING`
		)
		.bind(c.uri, c.did, c.rkey, c.cid, c.text, c.linkTitle, c.subjectCreatedAt, c.eventMs, nowMs);
}

export interface PostRow {
	uri: string;
	did: string;
	rkey: string;
	cid: string;
	status: string;
	stage: number;
	text: string | null;
	link_title: string | null;
	subject_created_at: string;
	event_ms: number;
	attempts: number;
	sentiment: number | null;
	title: string | null;
	year: number | null;
	tmdb_id: number | null;
	record_created_at: string | null;
	source: 'live' | 'backfill';
	bf_rank: number | null;
	write_state: 'sent' | 'clear' | null;
	spoilers: 0 | 1 | null;
	spoiler_remote: 0 | 1 | null;
	spoiler_note: string | null;
	spoiler_attempts: number;
}
