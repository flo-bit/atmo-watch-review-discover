/**
 * Author opt-outs, loaded as whole sets (no per-author requests):
 *
 * - Inference denial: community.lexicon.preference.ai records with inference.allow = false,
 *   from the hourly Alluvium snapshot of that collection.
 * - Blocks: accounts with an app.bsky.graph.block record naming the publisher, from
 *   Constellation backlinks. Blocks through subscribed moderation lists are not covered.
 *
 * Both form one `deny` set: never processed, and every tracked association is retracted.
 * Accounts the relay lists as having preference records but the snapshot lacks, and records
 * that cannot be read safely, form an `unknown` set: never processed, nothing retracted.
 *
 * A load is all or nothing. Any failure, truncated listing, stale snapshot or oversized set
 * returns `ok: false`, and callers then do no AI, publishing or record updates (fail closed).
 * The computed sets are cached in one D1 meta row for REFRESH_MS. The full snapshot
 * export is downloaded only when Alluvium publishes a new snapshot.
 */

export const PREF_COLLECTION = 'community.lexicon.preference.ai';
const POST_COLLECTION = 'app.bsky.feed.post';
const CACHE_KEY = 'optout_cache';
/**
 * Sets are reused for this long, then reloaded. A main run (every 2 minutes) therefore
 * reloads blocks and the relay listing each time.
 */
export const REFRESH_MS = 100_000;
/** Alluvium builds hourly and reports itself unhealthy after 3 h. */
export const MAX_SNAPSHOT_AGE_MS = 4 * 3600_000;
const MAX_EXPORT_BYTES = 32 * 1024 * 1024;
const MAX_BACKLINK_PAGES = 100;
const MAX_RELAY_PAGES = 25;
/** Per source. Together with MAX_CACHE_BYTES this keeps the cache row under D1's 2 MB limit. */
const MAX_DIDS = 15_000;
const MAX_CACHE_BYTES = 1_800_000;
const DID_RE = /^did:[a-z]+:[a-zA-Z0-9._:%-]{1,256}$/;
const UA = 'atmo-watch-review-discovery/0.1 (contact: @atmo.watch)';

export interface OptOutSources {
	alluviumUrl: string;
	constellationUrl: string;
	relayUrl: string;
	/** Account whose blockers opt out (the publisher). */
	subjectDid: string;
	/** Lowercased DIDs and domains an entityScope override must name to apply to us. */
	entities: string[];
}

export interface OptOuts {
	/** Blocked or inference denied: suppressed and retracted. */
	deny: Set<string>;
	/** deny plus unknown: excluded from all AI, publishing and record updates. */
	skip: Set<string>;
	validUntil: number;
	stats: { deny: number; unknown: number; blocks: number; prefDeny: number; snapshotAgeMin: number; refreshed: boolean };
}

export type OptOutLoad = { ok: true; sets: OptOuts } | { ok: false; reason: string };

interface Cache {
	scope: string;
	at: number;
	cursor: string;
	timeUs: number;
	prefDeny: string[];
	prefUnknown: string[];
	/** Every DID in the snapshot (verdict known). */
	prefKnown: string[];
	blocks: string[];
	relayMissing: string[];
}

class LoadError extends Error {}

// ---------------------------------------------------------------- preference semantics

type Verdict = 'deny' | 'allow' | 'unknown';

/**
 * Known scope types only: the full NSID ref or the local `#ref`, case-insensitively (both
 * casings occur in the wild). Anything else, including other NSIDs with the same suffix, is null.
 */
function scopeKind(type: unknown): 'globalscope' | 'entityscope' | 'collectionscope' | null {
	if (typeof type !== 'string') return null;
	const t = type.toLowerCase();
	for (const kind of ['globalscope', 'entityscope', 'collectionscope'] as const) {
		if (t === `${PREF_COLLECTION}#${kind}` || t === `#${kind}`) return kind;
	}
	return null;
}

/**
 * Effective inference preference of one account for this service, from all its records.
 * Overrides that apply to us (an entityScope naming us, or a collectionScope for posts)
 * win over the account-wide default: any applicable override false denies, otherwise any
 * applicable override true allows. Then the global default (any record with globalScope;
 * the key is not trusted on its own). Unrelated fields, other entities and
 * other collections never deny. A relevant value that cannot be read, or a denial under a
 * missing or unknown scope, gives `unknown` (skipped, never retracted) unless a well-formed
 * record already denies.
 */
export function preferenceVerdict(records: { rkey: string; value: unknown }[], entities: Set<string>): Verdict {
	const global: boolean[] = [];
	const override: boolean[] = [];
	let malformed = false;
	for (const { value } of records) {
		if (!value || typeof value !== 'object' || Array.isArray(value)) {
			malformed = true;
			continue;
		}
		const v = value as Record<string, unknown>;
		const scope = v.scope && typeof v.scope === 'object' ? (v.scope as Record<string, unknown>) : null;
		const kind = scopeKind(scope?.$type);
		let level: 'global' | 'override' | 'ignore' | 'unclear';
		if (kind === 'entityscope') {
			level = typeof scope?.entity === 'string' && entities.has(scope.entity.trim().toLowerCase()) ? 'override' : 'ignore';
		} else if (kind === 'collectionscope') {
			level = scope?.collection === POST_COLLECTION ? 'override' : 'ignore';
		} else if (kind === 'globalscope') {
			level = 'global';
		} else {
			// Missing or unknown scope, whatever the record key: never a basis for deletion.
			level = 'unclear';
		}
		if (level === 'ignore') continue;
		const prefs = v.preferences;
		// No preference set at all declares nothing (seen once in the snapshot).
		if (prefs === undefined) continue;
		if (!prefs || typeof prefs !== 'object' || Array.isArray(prefs)) {
			malformed = true;
			continue;
		}
		const inference = (prefs as Record<string, unknown>).inference;
		if (inference === undefined) continue;
		const allow = inference && typeof inference === 'object' ? (inference as Record<string, unknown>).allow : undefined;
		if (typeof allow !== 'boolean') {
			malformed = true;
			continue;
		}
		if (level === 'unclear') {
			// Unknown scope: a denial might be meant for us (skip, no retraction); an allowance is ignored.
			if (!allow) malformed = true;
			continue;
		}
		(level === 'global' ? global : override).push(allow);
	}
	let verdict: Verdict;
	if (override.includes(false)) verdict = 'deny';
	else if (override.includes(true)) verdict = 'allow';
	else verdict = global.includes(false) ? 'deny' : 'allow';
	return verdict === 'deny' || !malformed ? verdict : 'unknown';
}

// ---------------------------------------------------------------- sources

/** Whole refresh, all requests together. */
const LOAD_DEADLINE_MS = 40_000;

async function get(fetcher: typeof fetch, url: URL | string): Promise<Response> {
	let res: Response;
	try {
		res = await fetcher(url, {
			headers: { 'user-agent': UA, accept: 'application/json', 'accept-encoding': 'identity' },
			signal: AbortSignal.timeout(20_000)
		});
	} catch (e) {
		throw new LoadError(`${new URL(String(url)).host}: ${e instanceof Error ? e.name : 'fetch failed'}`);
	}
	if (!res.ok) {
		await res.body?.cancel();
		throw new LoadError(`${new URL(String(url)).host}${new URL(String(url)).pathname}: ${res.status}`);
	}
	return res;
}

async function getJson(fetcher: typeof fetch, url: URL | string): Promise<Record<string, unknown>> {
	const res = await get(fetcher, url);
	try {
		const body = await res.json();
		if (body && typeof body === 'object' && !Array.isArray(body)) return body as Record<string, unknown>;
	} catch {
		// fall through
	}
	throw new LoadError(`${new URL(String(url)).host}: invalid JSON`);
}

/** Read a body as text, refusing more than `max` bytes. */
async function boundedText(res: Response, max: number): Promise<string> {
	if (!res.body) return '';
	const reader = res.body.getReader();
	const decoder = new TextDecoder();
	let bytes = 0;
	let out = '';
	for (;;) {
		const { done, value } = await reader.read();
		if (done) break;
		bytes += value.byteLength;
		if (bytes > max) {
			await reader.cancel();
			throw new LoadError('alluvium export exceeds size limit');
		}
		out += decoder.decode(value, { stream: true });
	}
	return out + decoder.decode();
}

function did(value: unknown, what: string): string {
	if (typeof value !== 'string' || !DID_RE.test(value)) throw new LoadError(`${what}: malformed DID`);
	return value;
}

/** Alluvium's current snapshot head. */
async function alluviumHead(src: OptOutSources, fetcher: typeof fetch): Promise<{ cursor: string; timeUs: number }> {
	const head = await getJson(fetcher, `${src.alluviumUrl}/alluvium/head`);
	const timeUs = head.time_us;
	if ((typeof head.cursor !== 'number' && typeof head.cursor !== 'string') || typeof timeUs !== 'number' || !Number.isFinite(timeUs)) {
		throw new LoadError('alluvium head: malformed');
	}
	if (Array.isArray(head.excludes) && head.excludes.some((p) => typeof p === 'string' && (p === PREF_COLLECTION || (p.endsWith('*') && PREF_COLLECTION.startsWith(p.slice(0, -1)))))) {
		throw new LoadError('alluvium excludes the preference collection');
	}
	return { cursor: String(head.cursor), timeUs };
}

/**
 * Every current preference record in the snapshot, from one export. The response must end
 * with the end line and its record count must match; anything else is a failed load (the
 * next run tries again), never a partial set.
 */
async function alluviumPreferences(src: OptOutSources, fetcher: typeof fetch): Promise<{ byDid: Map<string, { rkey: string; value: unknown }[]>; cursor: string; timeUs: number }> {
	const byDid = new Map<string, { rkey: string; value: unknown }[]>();
	const prefix = `/${PREF_COLLECTION}/`;
	const url = new URL(`${src.alluviumUrl}/export`);
	url.searchParams.set('collection', PREF_COLLECTION);
	const text = await boundedText(await get(fetcher, url), MAX_EXPORT_BYTES);
	let lines = 0;
	for (const line of text.split('\n')) {
		if (line.trim() === '') continue;
		let row: Record<string, unknown>;
		try {
			row = JSON.parse(line);
		} catch {
			throw new LoadError('alluvium export: cut short');
		}
		if (row.end === true) {
			const { cursor, time_us: timeUs, records } = row;
			if ((typeof cursor !== 'number' && typeof cursor !== 'string') || typeof timeUs !== 'number') throw new LoadError('alluvium end line: malformed');
			if (records !== lines) throw new LoadError(`alluvium export: ${lines} records, end line says ${String(records)}`);
			return { byDid, cursor: String(cursor), timeUs };
		}
		const uri = row.uri;
		const at = typeof uri === 'string' && uri.startsWith('at://') ? uri.indexOf(prefix) : -1;
		if (at < 0) throw new LoadError('alluvium export: unexpected record');
		const d = did((uri as string).slice(5, at), 'alluvium export');
		const rkey = (uri as string).slice(at + prefix.length);
		if (!/^[a-zA-Z0-9._:~-]{1,512}$/.test(rkey)) throw new LoadError('alluvium export: unexpected record key');
		const list = byDid.get(d) ?? [];
		list.push({ rkey, value: row.record });
		byDid.set(d, list);
		if (byDid.size > MAX_DIDS) throw new LoadError('alluvium export: too many accounts');
		lines++;
	}
	throw new LoadError('alluvium export: no end line');
}

/** Distinct DIDs whose records link to `subject` at `source` (collection:path). */
async function backlinkDids(src: OptOutSources, fetcher: typeof fetch, subject: string, source: string, budget: { pages: number }): Promise<{ did: string }[]> {
	const out: { did: string }[] = [];
	const seen = new Set<string>();
	let cursor: string | null = null;
	do {
		if (budget.pages-- <= 0) throw new LoadError('constellation: too many pages');
		const url = new URL(`${src.constellationUrl}/xrpc/blue.microcosm.links.getBacklinks`);
		url.searchParams.set('subject', subject);
		url.searchParams.set('source', source);
		url.searchParams.set('limit', '100');
		if (cursor) url.searchParams.set('cursor', cursor);
		const body = await getJson(fetcher, url);
		if (!Array.isArray(body.records) || typeof body.total !== 'number' || !Number.isSafeInteger(body.total) || body.total < 0) {
			throw new LoadError('constellation: malformed response');
		}
		for (const r of body.records as Record<string, unknown>[]) {
			out.push({ did: did(r?.did, 'constellation') });
		}
		// The listing ends only on an explicit null cursor. Anything else that is not a new,
		// non-empty string cursor is a failed load. `total` counts records Constellation then
		// hides (deactivated or deleted accounts, measured: 62 of 69 for one account), so
		// fewer records than `total` is normal; more than `total` is not.
		if (body.cursor === null) cursor = null;
		else if (typeof body.cursor === 'string' && body.cursor !== '' && !seen.has(body.cursor)) cursor = body.cursor;
		else throw new LoadError('constellation: malformed cursor');
		seen.add(cursor ?? '');
		if (out.length > body.total) throw new LoadError('constellation: more records than total');
		if (out.length > MAX_DIDS) throw new LoadError('constellation: too many records');
	} while (cursor);
	return out;
}

/** Accounts blocking the subject directly (app.bsky.graph.block records naming it). */
async function blockers(src: OptOutSources, fetcher: typeof fetch): Promise<Set<string>> {
	const budget = { pages: MAX_BACKLINK_PAGES };
	return new Set((await backlinkDids(src, fetcher, src.subjectDid, 'app.bsky.graph.block:subject', budget)).map((r) => r.did));
}

/** Every DID the relay lists as holding preference records (all pages). */
async function relayPreferenceDids(src: OptOutSources, fetcher: typeof fetch): Promise<Set<string>> {
	const out = new Set<string>();
	let cursor: string | null = null;
	for (let page = 0; ; page++) {
		if (page >= MAX_RELAY_PAGES) throw new LoadError('relay: too many pages');
		const url = new URL(`${src.relayUrl}/xrpc/com.atproto.sync.listReposByCollection`);
		url.searchParams.set('collection', PREF_COLLECTION);
		url.searchParams.set('limit', '2000');
		if (cursor) url.searchParams.set('cursor', cursor);
		const body = await getJson(fetcher, url);
		if (!Array.isArray(body.repos)) throw new LoadError('relay: malformed response');
		for (const r of body.repos as Record<string, unknown>[]) out.add(did(r?.did, 'relay'));
		if (out.size > MAX_DIDS) throw new LoadError('relay: too many accounts');
		// The last page has no cursor (measured). Any other non-string cursor is a failed load.
		if (body.cursor === undefined || body.cursor === null) return out;
		if (typeof body.cursor !== 'string' || body.cursor === '' || body.cursor === cursor) throw new LoadError('relay: malformed cursor');
		cursor = body.cursor;
	}
}

// ---------------------------------------------------------------- load

function build(c: Cache, nowMs: number, refreshed: boolean): OptOuts {
	const deny = new Set([...c.prefDeny, ...c.blocks]);
	const skip = new Set([...deny, ...c.prefUnknown, ...c.relayMissing]);
	return {
		deny,
		skip,
		validUntil: Math.min(c.at + REFRESH_MS, c.timeUs / 1000 + MAX_SNAPSHOT_AGE_MS),
		stats: {
			deny: deny.size,
			unknown: skip.size - deny.size,
			blocks: c.blocks.length,
			prefDeny: c.prefDeny.length,
			snapshotAgeMin: Math.round((nowMs - c.timeUs / 1000) / 60_000),
			refreshed
		}
	};
}

function stale(timeUs: number, nowMs: number): boolean {
	return !Number.isSafeInteger(timeUs) || nowMs - timeUs / 1000 >= MAX_SNAPSHOT_AGE_MS;
}

/**
 * Current opt-out sets, from the D1 cache when it is fresh, otherwise reloaded from the
 * sources. Never returns partial sets.
 */
export async function loadOptOuts(
	db: D1Database, src: OptOutSources, fetcher: typeof fetch, nowMs: number,
	save?: (stmt: D1PreparedStatement, sets: OptOuts) => Promise<void>,
	workWindowMs = 0
): Promise<OptOutLoad> {
	const scope = JSON.stringify(src);
	let cache: Cache | null = null;
	try {
		const row = await db.prepare('SELECT value FROM meta WHERE key = ?1').bind(CACHE_KEY).first<{ value: string }>();
		const c = row ? (JSON.parse(row.value) as Cache) : null;
		const lists = c && [c.prefDeny, c.prefUnknown, c.prefKnown, c.blocks, c.relayMissing].every((list) =>
			Array.isArray(list) && list.length <= MAX_DIDS && list.every((d) => typeof d === 'string' && DID_RE.test(d))
		);
		cache = c && c.scope === scope && lists && Number.isSafeInteger(c.at) && Number.isSafeInteger(c.timeUs) && typeof c.cursor === 'string' ? c : null;
	} catch {
		cache = null;
	}
	// A late refresh on the previous tick must not leave the current run with
	// just a few seconds. Refresh early, never extend the lifetime of either source.
	if (cache && nowMs + workWindowMs < cache.at + REFRESH_MS && nowMs >= cache.at && !stale(cache.timeUs, nowMs + workWindowMs)) {
		return { ok: true, sets: build(cache, nowMs, false) };
	}
	// Every request of this refresh also stops at one shared deadline.
	const deadline = AbortSignal.timeout(LOAD_DEADLINE_MS);
	const outer = fetcher;
	fetcher = ((input: RequestInfo | URL, init: RequestInit = {}) =>
		outer(input, { ...init, signal: init.signal ? AbortSignal.any([init.signal, deadline]) : deadline })) as typeof fetch;
	try {
		const head = await alluviumHead(src, fetcher);
		if (stale(head.timeUs, nowMs) || (cache && head.timeUs < cache.timeUs)) throw new LoadError('alluvium snapshot is stale or regressed');
		const entities = new Set(src.entities);
		let pref: Pick<Cache, 'cursor' | 'timeUs' | 'prefDeny' | 'prefUnknown' | 'prefKnown'>;
		if (cache && cache.cursor === head.cursor) {
			if (stale(cache.timeUs, nowMs)) throw new LoadError('cached snapshot is stale');
			pref = cache;
		} else {
			const snap = await alluviumPreferences(src, fetcher);
			if (stale(snap.timeUs, nowMs) || snap.timeUs < head.timeUs) throw new LoadError('alluvium snapshot is stale or regressed');
			const prefDeny: string[] = [];
			const prefUnknown: string[] = [];
			for (const [d, records] of snap.byDid) {
				const v = preferenceVerdict(records, entities);
				if (v === 'deny') prefDeny.push(d);
				else if (v === 'unknown') prefUnknown.push(d);
			}
			pref = { cursor: snap.cursor, timeUs: snap.timeUs, prefDeny, prefUnknown, prefKnown: [...snap.byDid.keys()] };
		}
		const [blocked, relay] = await Promise.all([blockers(src, fetcher), relayPreferenceDids(src, fetcher)]);
		const known = new Set(pref.prefKnown);
		const next: Cache = {
			scope,
			at: nowMs,
			cursor: pref.cursor,
			timeUs: pref.timeUs,
			prefDeny: pref.prefDeny,
			prefUnknown: pref.prefUnknown,
			prefKnown: pref.prefKnown,
			blocks: [...blocked],
			relayMissing: [...relay].filter((d) => !known.has(d))
		};
		const json = JSON.stringify(next);
		if (json.length > MAX_CACHE_BYTES) throw new LoadError('opt-out sets exceed the cache size limit');
		const sets = build(next, nowMs, true);
		const stmt = db.prepare('INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value')
			.bind(CACHE_KEY, json);
		if (save) await save(stmt, sets);
		else await stmt.run();
		return { ok: true, sets };
	} catch (e) {
		return { ok: false, reason: e instanceof LoadError ? e.message : `error: ${String(e).slice(0, 200)}` };
	}
}

/**
 * Apply denials to tracked rows in one transaction: rows that may exist on the PDS move to
 * the existing retraction queue, everything else becomes a rejected tombstone so it is never
 * processed or published. Bounded by the number of tracked rows, not by the set size.
 */
export function denyStatements(db: D1Database, denyJson: string, nowMs: number): D1PreparedStatement[] {
	const inDeny = 'did IN (SELECT value FROM json_each(?1))';
	return [
		db
			.prepare(
				`UPDATE posts INDEXED BY posts_did_status SET status = 'retract', text = NULL, link_title = NULL, title = NULL, attempts = 0, next_at = 0,
				 write_state = NULL, reason = 'opted_out', updated_at = ?2
				 WHERE ${inDeny} AND status IN ('published', 'publishing')
				 AND (status = 'published' OR write_state IS NOT NULL OR attempts > 0)`
			)
			.bind(denyJson, nowMs),
		db
			.prepare(
				`UPDATE posts INDEXED BY posts_did_status SET status = 'rejected', text = NULL, link_title = NULL, title = NULL, write_state = NULL,
				 reason = 'opted_out', updated_at = ?2
				 WHERE ${inDeny} AND status IN ('pending', 'dry_run', 'publishing')`
			)
			.bind(denyJson, nowMs)
	];
}
