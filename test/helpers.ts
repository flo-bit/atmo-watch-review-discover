import { type AiRunner, runWave } from '../src/ai';
import type { AiConfig, Env } from '../src/config';
import { type BudgetLimits, type Hold, type ModelKey, reserveMany, settleMany } from '../src/budget';
import type { ConnectResult, JetstreamClient, RawStream } from '../src/jetstream';

export const T0 = Date.parse('2026-12-18T12:00:00.000Z');
export const PUBLISHER = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa';
export const AUTHOR = 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb';
export const PDS = 'https://pds.example.com';

export function baseEnv(db: D1Database, over: Partial<Env> = {}): Env {
	return {
		DB: db,
		AI: {},
		MODE: 'live',
		JETSTREAM_URL: 'wss://jetstream.example.com',
		AI_GATEWAY_ID: 'atmo-watch-reviews',
		AI_MONTHLY_LIMIT_MICRO_USD: '5000000',
		TMDB_READ_TOKEN: 'tmdb-token',
		PUBLISHER_DID: PUBLISHER,
		PUBLISHER_PDS_URL: PDS,
		PUBLISHER_APP_PASSWORD: 'app-password',
		...over
	};
}

/** Exercise the production wave code even for a single call or reservation. */
export async function runClef(db: D1Database, ai: AiRunner, cfg: AiConfig, lease: string, state: string, now: number) {
	return (await runWave(db, ai, cfg, lease, [{ model: 'clefFlash', state }], now, 'live', 1)).results[0];
}

export async function reserve(db: D1Database, opts: BudgetLimits & { model: ModelKey; holdPico: number }) {
	return (await reserveMany(db, opts, [opts]))[0];
}

export function settle(db: D1Database, hold: Hold, cost: number, releaseUnused: boolean) {
	return settleMany(db, [{ hold, cost }], releaseUnused);
}

let cidCounter = 0;
export function cid(): string {
	cidCounter++;
	return `bafyrei${String(cidCounter).padStart(10, '0')}abcdefgh`;
}

export interface EvOpts {
	seq: number;
	rkey?: string;
	did?: string;
	op?: 'create' | 'update' | 'delete';
	text?: string;
	langs?: string[];
	createdAt?: string;
	timeMs?: number;
	cid?: string;
	reply?: boolean;
	linkTitle?: string;
}

export function ev(o: EvOpts): string {
	const timeMs = o.timeMs ?? T0 - 60_000;
	const op = o.op ?? 'create';
	const payload: Record<string, unknown> = {
		$type: 'network.bsky.jetstream.subscribeEvents#commit',
		did: o.did ?? AUTHOR,
		seq: o.seq,
		time: new Date(timeMs).toISOString(),
		operation: op,
		collection: 'app.bsky.feed.post',
		rkey: o.rkey ?? `3post${o.seq}`
	};
	if (op !== 'delete') {
		payload.cid = o.cid ?? cid();
		const record: Record<string, unknown> = {
			$type: 'app.bsky.feed.post',
			text: o.text ?? 'Just watched Paddington 2 and I loved every minute of this film',
			langs: o.langs ?? ['en'],
			createdAt: o.createdAt ?? new Date(timeMs - 1000).toISOString()
		};
		if (o.reply) record.reply = { root: {}, parent: {} };
		if (o.linkTitle) {
			record.embed = { $type: 'app.bsky.embed.external', external: { uri: 'https://example.com/x', title: o.linkTitle, description: '' } };
		}
		payload.record = record;
	}
	return JSON.stringify({ $type: 'message', payload });
}

/** Fake Jetstream honouring the inclusive cursor. */
export class FakeJetstream implements JetstreamClient {
	connects: (number | null)[] = [];
	cursorTooOld = false;
	futureCursor = false;
	failConnect = false;
	/** Close the stream after this many frames on the next connection. */
	dropAfter: number | null = null;

	constructor(public frames: string[]) {}

	async connect(cursor: number | null): Promise<ConnectResult> {
		this.connects.push(cursor);
		if (this.failConnect) return { ok: false, reason: 'error', detail: 'boom' };
		if (this.cursorTooOld) return { ok: false, reason: 'cursor_too_old', detail: 'CursorTooOld' };
		if (this.futureCursor) return { ok: false, reason: 'future_cursor', detail: 'FutureCursor' };
		const list = this.frames.filter((f) => cursor === null || (JSON.parse(f).payload?.seq ?? 0) >= cursor);
		const limit = this.dropAfter ?? Infinity;
		this.dropAfter = null;
		let i = 0;
		const stream: RawStream = {
			close() {},
			[Symbol.asyncIterator]() {
				return {
					async next() {
						if (i >= list.length || i >= limit) return { value: undefined, done: true };
						return { value: list[i++], done: false };
					}
				};
			}
		};
		return { ok: true, stream };
	}
}

export interface AiBehavior {
	review?: number;
	sentimentScore?: number;
	clairicReview?: boolean;
	title?: string | null;
	inputTokens?: number;
	throwOn?: 'clef' | 'clairic' | 'spoilers';
	/** Spoiler answer, or a function of the state text. Undefined: Clairic omits the field. */
	spoilers?: boolean | null | ((state: string) => boolean);
	/** Replace usage in every response. */
	usage?: unknown;
	delayMs?: number;
}

export class FakeAi implements AiRunner {
	calls: { model: string; input: Record<string, unknown>; options: Record<string, unknown> }[] = [];
	constructor(public b: AiBehavior = {}) {}
	async run(model: string, input: unknown, options: unknown) {
		this.calls.push({ model, input: input as Record<string, unknown>, options: options as Record<string, unknown> });
		if (this.b.delayMs) await new Promise((r) => setTimeout(r, this.b.delayMs));
		const usage = 'usage' in this.b ? this.b.usage : { input_tokens: this.b.inputTokens ?? 300, output_tokens: 0 };
		if (model.includes('clef')) {
			if (this.b.throwOn === 'clef') throw new Error('3040: capacity');
			return {
				answers: {
					review: { type: 'noul', noul: this.b.review ?? 0.9 },
					sentiment: { type: 'score', score: this.b.sentimentScore ?? 3.6, probabilities: {}, legend: {}, confidence: 0.8 }
				},
				usage
			};
		}
		if (this.b.throwOn === 'clairic') throw new Error('timeout');
		const fields = (input as { fields?: Record<string, unknown> }).fields ?? {};
		const spoilers = typeof this.b.spoilers === 'function' ? this.b.spoilers(String((input as { state?: unknown }).state)) : this.b.spoilers;
		if (!('review' in fields)) {
			if (this.b.throwOn === 'spoilers') throw new Error('timeout');
			return { answers: { spoilers: { type: 'boolean', value: spoilers ?? false, valid: true } }, truncated: false, usage };
		}
		return {
			answers: {
				review: { type: 'boolean', value: this.b.clairicReview ?? true, valid: true },
				title: { type: 'text', value: this.b.title === undefined ? 'Paddington 2' : this.b.title, valid: true },
				...(spoilers === undefined ? {} : { spoilers: { type: 'boolean', value: spoilers, valid: true } })
			},
			truncated: false,
			usage
		};
	}
}

/** Deterministic fake record CID (bafyrei + 52 base32 chars) that changes with the content. */
export function recordCid(value: unknown): string {
	const text = JSON.stringify(value) ?? '';
	let h = 2166136261;
	let out = '';
	for (let i = 0; i < 52; i++) {
		for (const ch of text + i) h = Math.imul(h ^ ch.charCodeAt(0), 16777619) >>> 0;
		out += 'abcdefghijklmnopqrstuvwxyz234567'[h % 32];
	}
	return `bafyrei${out}`;
}

export interface NetState {
	tmdbResults: unknown[];
	tmdbStatus: number;
	/** uri -> {cid, did} visible on the AppView. */
	posts: Map<string, { cid: string; did: string; labels?: { val: string }[]; text?: string }>;
	pdsRecords: Map<string, unknown>;
	sessionDid: string;
	docPds: string;
	putFails: number;
	applyCalls: number;
	putCalls: Record<string, unknown>[];
	/** Answer the next N applyWrites calls with 429. */
	rateLimited: number;
	/** Clock used for 429 reset headers (tests pass their fixed clock). */
	nowMs: () => number;
	deleteFails: number;
	/** Apply the next N puts but answer 500, as if the response was lost. */
	putLoseResponse: number;
	/** Return this raw body for listRecords. */
	listBody: string | null;
	/** Raw 200 body for applyWrites (records are still stored) and deleteRecord (record is kept). */
	putResponse: string | null;
	deleteResponse: string | null;
	/** Answer every PDS request with a redirect. */
	redirect: boolean;
	requests: string[];
	/** Alluvium export of community.lexicon.preference.ai: [did, rkey, record]. */
	prefs: [string, string, unknown][];
	/** Snapshot time in ms (default: after every test clock, so never stale). */
	snapshotMs: number;
	snapshotCursor: number;
	/** Drop the export's end line, or answer opt-out sources with this status. */
	exportCut: boolean;
	optOutStatus: Partial<Record<'alluvium' | 'constellation' | 'relay', number>>;
	/** DIDs with an app.bsky.graph.block of the publisher (Constellation backlinks). */
	blockers: string[];
	/** Extra DIDs the relay lists for the preference collection (beyond `prefs`). */
	relayExtra: string[];
}

export function fakeNet(over: Partial<NetState> = {}): { fetch: typeof fetch; net: NetState } {
	const net: NetState = {
		tmdbResults: [{ id: 346648, title: 'Paddington 2', original_title: 'Paddington 2', release_date: '2017-11-09' }],
		tmdbStatus: 200,
		posts: new Map(),
		pdsRecords: new Map(),
		sessionDid: PUBLISHER,
		docPds: PDS,
		putFails: 0,
		applyCalls: 0,
		putCalls: [],
		rateLimited: 0,
		nowMs: () => T0,
		deleteFails: 0,
		putLoseResponse: 0,
		listBody: null,
		putResponse: null,
		deleteResponse: null,
		redirect: false,
		requests: [],
		prefs: [],
		snapshotMs: Date.parse('2027-01-01T00:00:00Z'),
		snapshotCursor: 1,
		exportCut: false,
		optOutStatus: {},
		blockers: [],
		relayExtra: [],
		...over
	};
	const json = (body: unknown, status = 200) =>
		new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
	const f = async (input: RequestInfo | URL, init?: RequestInit) => {
		const url = new URL(input instanceof Request ? input.url : String(input));
		net.requests.push(`${init?.method ?? 'GET'} ${url.host}${url.pathname}`);
		if (url.host === 'api.themoviedb.org') return json({ results: net.tmdbResults }, net.tmdbStatus);
		if (url.host === 'backfill.atmo.tools') {
			if (net.optOutStatus.alluvium) return json({ error: 'x' }, net.optOutStatus.alluvium);
			const timeUs = net.snapshotMs * 1000;
			if (url.pathname === '/alluvium/head') return json({ cursor: net.snapshotCursor, time_us: timeUs, excludes: ['app.bsky.*'] });
			if (url.pathname === '/export') {
				const lines = [...net.prefs]
					.sort((a, b) => (a[0] + a[1] < b[0] + b[1] ? -1 : 1))
					.map(([did, rkey, record]) => JSON.stringify({ uri: `at://${did}/community.lexicon.preference.ai/${rkey}`, cid: 'bafyreix', time_us: timeUs, record }));
				if (!net.exportCut) lines.push(JSON.stringify({ end: true, cursor: net.snapshotCursor, time_us: timeUs, records: net.prefs.length }));
				return new Response(lines.join('\n') + '\n', { status: 200, headers: { 'content-type': 'application/x-ndjson' } });
			}
		}
		if (url.host === 'constellation.microcosm.blue') {
			if (net.optOutStatus.constellation) return json({ error: 'x' }, net.optOutStatus.constellation);
			// Two records per page, to exercise pagination.
			const start = Number(url.searchParams.get('cursor') ?? '0');
			const all = url.searchParams.get('source') === 'app.bsky.graph.block:subject' && url.searchParams.get('subject') === PUBLISHER ? net.blockers : [];
			const page = all.slice(start, start + 2).map((did) => ({ did, collection: 'app.bsky.graph.block', rkey: '3block' }));
			return json({ total: all.length, records: page, cursor: start + 2 < all.length ? String(start + 2) : null });
		}
		if (url.host === 'relay1.us-east.bsky.network') {
			if (net.optOutStatus.relay) return json({ error: 'x' }, net.optOutStatus.relay);
			const dids = [...new Set([...net.prefs.map((p) => p[0]), ...net.relayExtra])];
			return json({ repos: dids.map((did) => ({ did })) });
		}
		if (url.host === 'plc.directory') {
			const did = decodeURIComponent(url.pathname.slice(1));
			return json({ id: did, service: [{ id: '#atproto_pds', type: 'AtprotoPersonalDataServer', serviceEndpoint: net.docPds }] });
		}
		if (url.pathname === '/xrpc/app.bsky.feed.getPosts') {
			const posts = url.searchParams
				.getAll('uris')
				.filter((u) => net.posts.has(u))
				.map((u) => {
					const p = net.posts.get(u)!;
					return {
						uri: u,
						cid: p.cid,
						author: { did: p.did },
						labels: p.labels ?? [],
						record: p.text === undefined ? {} : { $type: 'app.bsky.feed.post', text: p.text, langs: ['en'], createdAt: '2024-01-01T00:00:00.000Z' }
					};
				});
			return json({ posts });
		}
		if (url.origin === PDS) {
			if (net.redirect) return new Response(null, { status: 302, headers: { location: 'https://evil.example.com/' } });
			const body = init?.body ? JSON.parse(String(init.body)) : {};
			if (url.pathname.endsWith('createSession')) {
				// Unsigned JWT with a far-future exp, so the Worker can cache it like a real token.
				const payload = btoa(JSON.stringify({ exp: 4_000_000_000 })).replace(/=+$/, '');
				return json({ did: net.sessionDid, accessJwt: `e30.${payload}.sig`, handle: 'x' });
			}
			if (url.pathname.endsWith('applyWrites')) {
				net.applyCalls++;
				if (net.putFails > 0) {
					net.putFails--;
					return json({ error: 'InternalServerError' }, 500);
				}
				if (net.rateLimited > 0) {
					net.rateLimited--;
					return new Response(JSON.stringify({ error: 'RateLimitExceeded' }), {
						status: 429,
						headers: { 'content-type': 'application/json', 'ratelimit-reset': String(Math.floor(net.nowMs() / 1000) + 600) }
					});
				}
				const writes = body.writes as { $type: string; collection: string; rkey: string; value: unknown }[];
				// Like a real PDS: create on an existing key fails the whole commit.
				for (const w of writes) {
					if (w.$type.endsWith('#create') && net.pdsRecords.has(`${body.repo}/${w.collection}/${w.rkey}`)) {
						return json({ error: 'InvalidRequest', message: 'Record already exists' }, 400);
					}
				}
				for (const w of writes) net.pdsRecords.set(`${body.repo}/${w.collection}/${w.rkey}`, w.value);
				if (net.putLoseResponse > 0) {
					net.putLoseResponse--;
					return json({ error: 'UpstreamTimeout' }, 504);
				}
				if (net.putResponse !== null) return new Response(net.putResponse, { status: 200 });
				return json({
					commit: { cid: 'bafyreicommit', rev: '3abc' },
					results: writes.map((w) => ({ uri: `at://${body.repo}/${w.collection}/${w.rkey}`, cid: `bafyrei${'a'.repeat(52)}` }))
				});
			}
			if (url.pathname.endsWith('getRecord')) {
				const key = `${url.searchParams.get('repo')}/${url.searchParams.get('collection')}/${url.searchParams.get('rkey')}`;
				if (!net.pdsRecords.has(key)) return json({ error: 'RecordNotFound' }, 400);
				return json({ uri: `at://${key}`, cid: recordCid(net.pdsRecords.get(key)), value: net.pdsRecords.get(key) });
			}
			if (url.pathname.endsWith('putRecord')) {
				net.putCalls.push(body);
				const key = `${body.repo}/${body.collection}/${body.rkey}`;
				if (net.putFails > 0) {
					net.putFails--;
					return json({ error: 'InternalServerError' }, 500);
				}
				// swapRecord: refuse unless the record exists at exactly that version.
				if (body.swapRecord !== undefined && (!net.pdsRecords.has(key) || recordCid(net.pdsRecords.get(key)) !== body.swapRecord)) {
					return json({ error: 'InvalidSwap' }, 400);
				}
				net.pdsRecords.set(key, body.record);
				return json({ uri: `at://${key}`, cid: recordCid(body.record) });
			}
			if (url.pathname.endsWith('deleteRecord')) {
				if (net.deleteFails > 0) {
					net.deleteFails--;
					return json({ error: 'InternalServerError' }, 500);
				}
				if (net.deleteResponse !== null) return new Response(net.deleteResponse, { status: 200 });
				net.pdsRecords.delete(`${body.repo}/${body.collection}/${body.rkey}`);
				return json({});
			}
			if (url.pathname.endsWith('listRecords')) {
				if (net.listBody !== null) return new Response(net.listBody, { status: 200 });
				const repo = url.searchParams.get('repo');
				const coll = url.searchParams.get('collection');
				const records = [...net.pdsRecords.entries()]
					.filter(([k]) => k.startsWith(`${repo}/${coll}/`))
					.map(([k, value]) => ({ uri: `at://${k}`, value }));
				return json({ records });
			}
		}
		return json({ error: 'not found' }, 404);
	};
	return { fetch: f as typeof fetch, net };
}

/** Clock that advances by `stepMs` each call, so time-based loops terminate in tests. */
export function clock(startMs = T0, stepMs = 1): () => number {
	let t = startMs;
	return () => (t += stepMs);
}
