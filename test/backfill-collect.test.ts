import { describe, expect, it } from 'vitest';
import { collectAll, collectCritic, openStore, parseCriticList, summarize, validateUserAgent } from '../src/backfill/collect';
import { buildRepoCar, post } from './fixtures';

const DID = 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb';
const DID2 = 'did:plc:cccccccccccccccccccccccc';
const UA = 'atmo-watch-review-backfill/0.1 (contact: @atmo.watch)';
const noWait = async () => {};

function hubble(cars: Record<string, Uint8Array | (() => Response)>) {
	const calls: { url: string; ua: string | null }[] = [];
	const f = (async (input: RequestInfo | URL, init?: RequestInit) => {
		const url = new URL(String(input));
		calls.push({ url: url.toString(), ua: new Headers(init?.headers).get('user-agent') });
		const did = url.searchParams.get('did')!;
		const v = cars[did];
		if (!v) return new Response('{"error":"RepoNotFound"}', { status: 400 });
		if (typeof v === 'function') return v();
		return new Response(v, { status: 200, headers: { 'content-type': 'application/vnd.ipld.car', 'content-length': String(v.length) } });
	}) as typeof fetch;
	return { f, calls };
}

const records = [
	post('3k2aaaaaaaaa2', 'Watched Heat (1995) again, what a film'),
	post('3k2aaaaaaaab2', 'Nice weather today'),
	post('3k2aaaaaaaac2', 'Watched Heat in German', { langs: ['de'] }),
	post('3k2aaaaaaaad2', 'Watched Heat, reply', { reply: { root: {}, parent: {} } }),
	post('3k2aaaaaaaae2', 'Rewatched Alien, best film of 1979'),
	{ collection: 'app.bsky.feed.like', rkey: '3k2aaaaaaaaf2', record: { $type: 'app.bsky.feed.like', createdAt: '2024-01-01T00:00:00.000Z' } }
];

describe('critic list', () => {
	it('reads JSON arrays of DIDs or objects and plain lines', () => {
		expect(parseCriticList(JSON.stringify([DID, { did: DID2 }, DID]))).toEqual([DID, DID2]);
		expect(parseCriticList(`# critics\n${DID}\thandle\n\n${DID2} # note\n`)).toEqual([DID, DID2]);
		expect(() => parseCriticList('["alice.bsky.social"]')).toThrow();
	});
	it('requires a contactable User-Agent', () => {
		expect(() => validateUserAgent('')).toThrow();
		expect(() => validateUserAgent('my-script')).toThrow();
		expect(validateUserAgent(UA)).toBe(UA);
		expect(validateUserAgent('atmo backfill (ops@example.com)')).toBeTruthy();
	});
});

describe('collection', () => {
	it('keeps only reachable English non-reply review-like posts, regardless of age', async () => {
		const db = openStore(':memory:');
		const car = await buildRepoCar(DID, records, { orphan: { $type: 'app.bsky.feed.post', text: 'Watched orphan film', langs: ['en'], createdAt: '2024-01-01T00:00:00.000Z' } });
		const { f, calls } = hubble({ [DID]: car });
		const r = await collectAll(db, [DID], { userAgent: UA, fetch: f, sleep: noWait, log: () => {} });
		expect(r.done).toBe(1);
		expect(calls[0].ua).toBe(UA);
		expect(calls[0].url).toContain('/xrpc/com.atproto.sync.getRepo?did=');
		const rows = db.prepare('SELECT rkey, text, cid, subject_created_at FROM candidates ORDER BY rkey').all() as { rkey: string; text: string; cid: string }[];
		expect(rows.map((x) => x.rkey)).toEqual(['3k2aaaaaaaaa2', '3k2aaaaaaaae2']);
		expect(rows.every((x) => x.cid.startsWith('bafyrei'))).toBe(true);
		expect(rows.some((x) => x.text.includes('orphan'))).toBe(false);
		const critic = db.prepare('SELECT posts_seen, candidates, rev FROM critics').get() as Record<string, unknown>;
		expect(critic).toMatchObject({ posts_seen: 5, candidates: 2, rev: '3n4vxp4jpad2h' });
	});

	it('rejects an archive for a different DID', async () => {
		const db = openStore(':memory:');
		const { f } = hubble({ [DID]: await buildRepoCar(DID2, records) });
		const r = await collectCritic(db, DID, { userAgent: UA, fetch: f });
		expect(r.status).toBe('failed');
		expect(r.error).toContain(DID2);
		expect((db.prepare('SELECT count(*) AS n FROM candidates').get() as { n: number }).n).toBe(0);
	});

	it('bounds the download size', async () => {
		const db = openStore(':memory:');
		const car = await buildRepoCar(DID, records);
		const { f } = hubble({ [DID]: car });
		expect((await collectCritic(db, DID, { userAgent: UA, fetch: f, maxCarBytes: 100 })).status).toBe('failed');
		// Without a content-length header the stream limit still applies.
		const { f: f2 } = hubble({ [DID]: () => new Response(car, { headers: { 'content-type': 'application/vnd.ipld.car' } }) });
		expect((await collectCritic(db, DID, { userAgent: UA, fetch: f2, maxCarBytes: 100 })).status).toBe('failed');
	});

	it('honours 429 Retry-After and then succeeds', async () => {
		const db = openStore(':memory:');
		const car = await buildRepoCar(DID, records);
		let n = 0;
		const waits: number[] = [];
		const { f } = hubble({
			[DID]: () =>
				n++ === 0
					? new Response('slow down', { status: 429, headers: { 'retry-after': '42' } })
					: new Response(car, { headers: { 'content-type': 'application/vnd.ipld.car' } })
		});
		const r = await collectAll(db, [DID], { userAgent: UA, fetch: f, sleep: async (ms) => void waits.push(ms), log: () => {} });
		expect(r.done).toBe(1);
		expect(waits[0]).toBe(42_000);
	});

	it('skips unknown or gone repos and gives up after bounded retries', async () => {
		const db = openStore(':memory:');
		let calls = 0;
		const { f } = hubble({ [DID2]: () => (calls++, new Response('', { status: 503 })) });
		const r = await collectAll(db, [DID, DID2], { userAgent: UA, fetch: f, sleep: noWait, log: () => {}, maxAttempts: 3 });
		expect(r).toMatchObject({ skipped: 1, failed: 1 });
		expect(calls).toBe(3);
	});

	it('resumes without downloading finished critics again', async () => {
		const db = openStore(':memory:');
		const { f, calls } = hubble({ [DID]: await buildRepoCar(DID, records), [DID2]: await buildRepoCar(DID2, records) });
		await collectAll(db, [DID, DID2], { userAgent: UA, fetch: f, sleep: noWait, log: () => {}, limit: 1 });
		expect(calls.length).toBe(1);
		await collectAll(db, [DID, DID2], { userAgent: UA, fetch: f, sleep: noWait, log: () => {} });
		expect(calls.length).toBe(2);
		await collectAll(db, [DID, DID2], { userAgent: UA, fetch: f, sleep: noWait, log: () => {} });
		expect(calls.length).toBe(2);
		expect(summarize(db)).toMatchObject({ candidates: 4, critics: { done: 2 } });
	});

	it('a refresh replaces collected rows without duplicates', async () => {
		const db = openStore(':memory:');
		const { f } = hubble({ [DID]: await buildRepoCar(DID, records) });
		await collectAll(db, [DID], { userAgent: UA, fetch: f, sleep: noWait, log: () => {} });
		await collectAll(db, [DID], { userAgent: UA, fetch: f, sleep: noWait, log: () => {}, refresh: true });
		expect(summarize(db).candidates).toBe(2);
	});

	it('rejects non-CAR responses', async () => {
		const db = openStore(':memory:');
		const { f } = hubble({ [DID]: () => new Response('<html>', { headers: { 'content-type': 'text/html' } }) });
		expect((await collectCritic(db, DID, { userAgent: UA, fetch: f })).status).toBe('failed');
	});
});
