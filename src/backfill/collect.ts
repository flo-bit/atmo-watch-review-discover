/**
 * Read-only collection of historical review candidates for curated critic DIDs from Hubble.
 *
 * One getRepo download per critic, streamed through @atcute/repo so only records reachable
 * from the current MST root are read. Only app.bsky.feed.post records that pass the live
 * filter (minus freshness) are kept, as small rows in a local SQLite file. The CAR itself
 * is never written to disk. No AI, no publishing, no credentials.
 */
import { DatabaseSync } from 'node:sqlite';
import { fromStream } from '@atcute/repo';
import { filterCreate } from '../filter';
import { postUri, sleep } from '../util';

export const HUBBLE_URL = 'https://hubble.microcosm.blue';
export const DEFAULT_MAX_CAR_BYTES = 256 * 1024 * 1024;
const DID_RE = /^did:(plc:[a-z2-7]{24}|web:[a-zA-Z0-9.-]+)$/;
const RKEY_RE = /^[a-zA-Z0-9._:~-]{1,512}$/;

export const SCHEMA = `
CREATE TABLE IF NOT EXISTS critics (
	did TEXT PRIMARY KEY,
	status TEXT NOT NULL DEFAULT 'todo' CHECK (status IN ('todo', 'done', 'failed', 'skipped')),
	attempts INTEGER NOT NULL DEFAULT 0,
	rev TEXT,
	posts_seen INTEGER,
	candidates INTEGER,
	car_bytes INTEGER,
	error TEXT,
	updated_at TEXT
);
CREATE TABLE IF NOT EXISTS candidates (
	uri TEXT PRIMARY KEY,
	did TEXT NOT NULL,
	rkey TEXT NOT NULL,
	cid TEXT NOT NULL,
	text TEXT NOT NULL,
	link_title TEXT,
	subject_created_at TEXT NOT NULL,
	status TEXT NOT NULL DEFAULT 'collected'
);
CREATE INDEX IF NOT EXISTS candidates_did_created ON candidates (did, subject_created_at);
`;

export function openStore(path: string): DatabaseSync {
	const db = new DatabaseSync(path);
	db.exec('PRAGMA journal_mode = WAL;');
	db.exec(SCHEMA);
	return db;
}

/** Parse a critic list: a JSON array of DIDs or of objects with a `did`, or one DID per line. */
export function parseCriticList(raw: string): string[] {
	const trimmed = raw.trim();
	let items: unknown[];
	if (trimmed.startsWith('[')) {
		items = JSON.parse(trimmed) as unknown[];
		if (!Array.isArray(items)) throw new Error('critic list must be a JSON array');
	} else {
		items = trimmed
			.split('\n')
			.map((l) => l.replace(/#.*/, '').trim())
			.filter(Boolean)
			.map((l) => l.split(/[\s,\t]+/)[0]);
	}
	const dids: string[] = [];
	for (const item of items) {
		const did = typeof item === 'string' ? item : (item as { did?: unknown } | null)?.did;
		if (typeof did !== 'string' || !DID_RE.test(did)) throw new Error(`invalid DID in critic list: ${JSON.stringify(item).slice(0, 80)}`);
		if (!dids.includes(did)) dids.push(did);
	}
	return dids;
}

export interface CollectOptions {
	userAgent: string;
	hubbleUrl?: string;
	maxCarBytes?: number;
	maxAttempts?: number;
	fetch?: typeof fetch;
	now?: () => number;
	log?: (line: string) => void;
	sleep?: (ms: number) => Promise<void>;
	/** Pause between critics, to stay polite. */
	pauseMs?: number;
}

/** A descriptive User-Agent with a contact email or Atmosphere account, as Hubble requires. */
export function validateUserAgent(ua: string | undefined): string {
	const value = (ua ?? '').trim();
	const hasContact = /[^\s@]+@[^\s@]+\.[^\s@]+/.test(value) || /\bdid:[a-z]+:[a-zA-Z0-9._:%-]+/.test(value) || /@[a-z0-9-]+(\.[a-z0-9-]+)+/i.test(value);
	if (value.length < 10 || !/[a-z]/i.test(value) || !hasContact) {
		throw new Error(
			'BACKFILL_USER_AGENT must name the project and include a contact email or Atmosphere account, ' +
				'for example "atmo-watch-review-backfill/0.1 (contact: you@example.com)"'
		);
	}
	return value;
}

export interface CriticResult {
	did: string;
	status: 'done' | 'failed' | 'skipped' | 'retry';
	postsSeen?: number;
	candidates?: number;
	bytes?: number;
	error?: string;
}

class RetryableError extends Error {
	constructor(
		message: string,
		readonly retryAfterMs: number
	) {
		super(message);
	}
}

function retryAfterMs(header: string | null, fallbackMs: number): number {
	if (!header) return fallbackMs;
	const secs = Number(header);
	if (Number.isFinite(secs) && secs >= 0) return Math.min(secs * 1000, 15 * 60_000);
	const at = Date.parse(header);
	return Number.isFinite(at) ? Math.min(Math.max(0, at - Date.now()), 15 * 60_000) : fallbackMs;
}

/** Counts bytes and aborts past the limit, without buffering. */
function limitStream(body: ReadableStream<Uint8Array>, maxBytes: number, counter: { bytes: number }) {
	return body.pipeThrough(
		new TransformStream<Uint8Array, Uint8Array>({
			transform(chunk, controller) {
				counter.bytes += chunk.byteLength;
				if (counter.bytes > maxBytes) {
					controller.error(new Error(`repo archive exceeds ${maxBytes} bytes`));
					return;
				}
				controller.enqueue(chunk);
			}
		})
	);
}

/**
 * Download and scan one repo. Candidates for this critic are replaced in one transaction
 * at the end, so an interrupted scan leaves nothing half-written.
 */
export async function collectCritic(db: DatabaseSync, did: string, opts: CollectOptions): Promise<CriticResult> {
	const f = opts.fetch ?? fetch;
	const base = (opts.hubbleUrl ?? HUBBLE_URL).replace(/\/$/, '');
	const now = opts.now ?? Date.now;
	const url = new URL(`${base}/xrpc/com.atproto.sync.getRepo`);
	url.searchParams.set('did', did);
	let res: Response;
	try {
		res = await f(url, {
			headers: { 'user-agent': opts.userAgent, accept: 'application/vnd.ipld.car' },
			redirect: 'error',
			signal: AbortSignal.timeout(10 * 60_000)
		});
	} catch (e) {
		throw new RetryableError(`network: ${String(e).slice(0, 200)}`, 30_000);
	}
	if (res.status === 429 || res.status >= 500) {
		await res.body?.cancel();
		throw new RetryableError(`HTTP ${res.status}`, retryAfterMs(res.headers.get('retry-after'), 60_000));
	}
	if (!res.ok) {
		const body = (await res.text().catch(() => '')).slice(0, 300);
		// RepoNotFound, RepoGone, deactivated or taken down: nothing to collect.
		return { did, status: 'skipped', error: `HTTP ${res.status} ${body}` };
	}
	const type = res.headers.get('content-type') ?? '';
	if (!type.includes('application/vnd.ipld.car')) {
		await res.body?.cancel();
		return { did, status: 'failed', error: `unexpected content-type ${type}` };
	}
	const declared = Number(res.headers.get('content-length') ?? '0');
	const maxBytes = opts.maxCarBytes ?? DEFAULT_MAX_CAR_BYTES;
	if (declared > maxBytes) {
		await res.body?.cancel();
		return { did, status: 'failed', error: `repo archive is ${declared} bytes, above the ${maxBytes} limit` };
	}
	if (!res.body) return { did, status: 'failed', error: 'empty body' };

	const counter = { bytes: 0 };
	const repo = fromStream(limitStream(res.body, maxBytes, counter));
	const collectedAt = now();
	const rows: { uri: string; rkey: string; cid: string; text: string; linkTitle: string | null; createdAt: string }[] = [];
	let postsSeen = 0;
	let rev: string;
	try {
		const { commit } = await repo.commit();
		if (commit.did !== did) return { did, status: 'failed', error: `archive is for ${commit.did}` };
		rev = commit.rev;
		for await (const entry of repo) {
			if (entry.collection !== 'app.bsky.feed.post') continue;
			postsSeen++;
			if (!RKEY_RE.test(entry.rkey)) continue;
			// Live filter for replies, language, validity and review cues. Freshness does not
			// apply to history, so the event time is "now" and the window is unbounded.
			const r = filterCreate(entry.record as Record<string, unknown>, collectedAt, Number.POSITIVE_INFINITY);
			if (!r.ok) continue;
			rows.push({
				uri: postUri(did, entry.rkey),
				rkey: entry.rkey,
				cid: entry.cid.$link,
				text: r.candidate.text,
				linkTitle: r.candidate.linkTitle,
				createdAt: r.candidate.subjectCreatedAt
			});
		}
		if (repo.missingBlocks.length > 0) {
			return { did, status: 'failed', error: `archive is missing ${repo.missingBlocks.length} blocks` };
		}
	} catch (e) {
		const msg = String(e).slice(0, 300);
		if (/exceeds \d+ bytes/.test(msg)) return { did, status: 'failed', error: msg };
		throw new RetryableError(`read: ${msg}`, 30_000);
	} finally {
		await repo.dispose().catch(() => {});
	}

	db.exec('BEGIN');
	try {
		// Replace this critic's unprocessed rows; keep rows already handed off for processing.
		db.prepare("DELETE FROM candidates WHERE did = ? AND status = 'collected'").run(did);
		const insert = db.prepare(
			`INSERT INTO candidates (uri, did, rkey, cid, text, link_title, subject_created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (uri) DO NOTHING`
		);
		for (const r of rows) insert.run(r.uri, did, r.rkey, r.cid, r.text, r.linkTitle, r.createdAt);
		db.prepare(
			`UPDATE critics SET status = 'done', rev = ?, posts_seen = ?, candidates = ?, car_bytes = ?, error = NULL, updated_at = ? WHERE did = ?`
		).run(rev, postsSeen, rows.length, counter.bytes, new Date(collectedAt).toISOString(), did);
		db.exec('COMMIT');
	} catch (e) {
		db.exec('ROLLBACK');
		throw e;
	}
	return { did, status: 'done', postsSeen, candidates: rows.length, bytes: counter.bytes };
}

/**
 * Collect every critic in `dids` that is not done yet, one at a time. Re-running resumes:
 * done critics are not downloaded again unless `refresh` is set.
 */
export async function collectAll(
	db: DatabaseSync,
	dids: string[],
	opts: CollectOptions & { refresh?: boolean; limit?: number }
): Promise<{ done: number; failed: number; skipped: number; pending: number }> {
	const log = opts.log ?? ((l: string) => console.log(l));
	const wait = opts.sleep ?? sleep;
	const maxAttempts = opts.maxAttempts ?? 4;
	const add = db.prepare("INSERT INTO critics (did) VALUES (?) ON CONFLICT (did) DO NOTHING");
	for (const did of dids) add.run(did);
	if (opts.refresh) {
		const reset = db.prepare("UPDATE critics SET status = 'todo', attempts = 0 WHERE did = ?");
		for (const did of dids) reset.run(did);
	}
	const todo = dids.filter((did) => {
		const row = db.prepare('SELECT status, attempts FROM critics WHERE did = ?').get(did) as { status: string; attempts: number };
		return row.status === 'todo' || (row.status === 'failed' && row.attempts < maxAttempts);
	});
	const queue = opts.limit !== undefined ? todo.slice(0, opts.limit) : todo;
	log(`${queue.length} critics to collect (${dids.length - todo.length} already done or given up)`);

	let i = 0;
	for (const did of queue) {
		i++;
		let result: CriticResult | null = null;
		for (let attempt = 1; attempt <= maxAttempts && result === null; attempt++) {
			db.prepare('UPDATE critics SET attempts = attempts + 1 WHERE did = ?').run(did);
			try {
				result = await collectCritic(db, did, opts);
			} catch (e) {
				if (!(e instanceof RetryableError) || attempt === maxAttempts) {
					result = { did, status: 'failed', error: String(e).slice(0, 300) };
					break;
				}
				const delay = Math.max(e.retryAfterMs, 5_000 * 2 ** (attempt - 1));
				log(`  ${did}: ${e.message}; retrying in ${Math.round(delay / 1000)}s`);
				await wait(delay);
			}
		}
		if (result!.status !== 'done') {
			db.prepare('UPDATE critics SET status = ?, error = ?, updated_at = ? WHERE did = ?').run(
				result!.status === 'skipped' ? 'skipped' : 'failed',
				result!.error ?? null,
				new Date().toISOString(),
				did
			);
		}
		const r = result!;
		log(
			`[${i}/${queue.length}] ${did} ${r.status}` +
				(r.status === 'done' ? ` posts=${r.postsSeen} candidates=${r.candidates} bytes=${r.bytes}` : ` ${r.error ?? ''}`)
		);
		if (i < queue.length) await wait(opts.pauseMs ?? 2_000);
	}
	const count = (s: string) => (db.prepare('SELECT count(*) AS n FROM critics WHERE status = ?').get(s) as { n: number }).n;
	return { done: count('done'), failed: count('failed'), skipped: count('skipped'), pending: count('todo') };
}

/** Read-only estimate of what a paid run would process, from collected rows. */
export function summarize(db: DatabaseSync) {
	const critics = db.prepare('SELECT status, count(*) AS n FROM critics GROUP BY status').all() as { status: string; n: number }[];
	const c = db
		.prepare("SELECT count(*) AS n, min(subject_created_at) AS oldest, max(subject_created_at) AS newest FROM candidates WHERE status = 'collected'")
		.get() as { n: number; oldest: string | null; newest: string | null };
	const bytes = db.prepare('SELECT coalesce(sum(car_bytes), 0) AS b, coalesce(sum(posts_seen), 0) AS p FROM critics').get() as { b: number; p: number };
	return { critics: Object.fromEntries(critics.map((r) => [r.status, r.n])), candidates: c.n, oldest: c.oldest, newest: c.newest, downloadedBytes: bytes.b, postsSeen: bytes.p };
}
