import { describe, expect, it } from 'vitest';
import { runClef } from '../src/ai';
import { budgetStatus, reserve, settle } from '../src/budget';
import { acquireLease, getCheckpoint } from '../src/db';
import { MAX_QUEUE_BYTES, wsToStream } from '../src/jetstream';
import { listMentionRkeys, login } from '../src/publisher';
import { runOnce } from '../src/run';
import { mentionRkey, postUri } from '../src/util';
import { createDb } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, PDS, PUBLISHER, T0, baseEnv, cid, clock, ev, fakeNet } from './helpers';

const URI = (rkey: string) => postUri(AUTHOR, rkey);
const END = Date.parse('2026-12-31T23:00:00Z');
const quiet = () => {};

function setup(frames: string[], opts: { ai?: FakeAi; env?: Record<string, string | undefined>; net?: Parameters<typeof fakeNet>[0] } = {}) {
	const { d1, fake } = createDb();
	const js = new FakeJetstream(frames);
	const ai = opts.ai ?? new FakeAi();
	const { fetch, net } = fakeNet(opts.net);
	const env = baseEnv(d1, opts.env);
	const run = (o: { now?: () => number } = {}) => runOnce(env, { jetstream: js, ai, fetch, now: o.now ?? clock(), log: quiet });
	return { d1, fake, js, ai, net, env, run };
}

const rows = (fake: ReturnType<typeof createDb>['fake']) =>
	fake.query<{ uri: string; status: string; cid: string }>('SELECT uri, status, cid FROM posts ORDER BY uri');

async function publishedSetup(extraEnv: Record<string, string | undefined> = {}) {
	const c = cid();
	const s = setup([ev({ seq: 1, rkey: 'a', cid: c })], { env: extraEnv });
	s.net.posts.set(URI('a'), { cid: c, did: AUTHOR });
	await s.run();
	expect(s.net.pdsRecords.size).toBe(1);
	return s;
}

describe('AI settlement', () => {
	const cfg = { gatewayId: 'gw', monthlyLimitPico: 5_000_000_000_000, backfillLimitPico: 0, windowLimitPico: 15e12, maxCallsPerRun: 10, releaseUnused: true };
	async function leased() {
		const db = createDb();
		await acquireLease(db.d1, 'tok', END, 600_000);
		return db;
	}
	const attempt = (fake: ReturnType<typeof createDb>['fake']) =>
		fake.query<{ status: string; hold_pico: number }>('SELECT status, hold_pico FROM ai_attempt')[0];

	it.each([
		['zero tokens', { input_tokens: 0 }],
		['negative tokens', { input_tokens: -5 }],
		['fractional tokens', { input_tokens: 1.5 }],
		['missing usage', undefined]
	])('keeps the full hold on %s', async (_, usage) => {
		const { d1, fake } = await leased();
		const res = await runClef(d1, new FakeAi({ usage }), cfg, 'tok', 'state', END);
		expect(res.ok).toBe(false);
		expect(attempt(fake).status).toBe('failed');
		expect((await budgetStatus(d1, END))?.reserved_pico).toBe(attempt(fake).hold_pico);
	});

	it('keeps the full hold when answers are invalid even with valid usage', async () => {
		const { d1, fake } = await leased();
		const ai = { run: async () => ({ answers: { review: { noul: 7 } }, usage: { input_tokens: 100 } }) };
		expect((await runClef(d1, ai, cfg, 'tok', 'state', END)).ok).toBe(false);
		expect((await budgetStatus(d1, END))?.reserved_pico).toBe(attempt(fake).hold_pico);
	});

	it('fails closed when settlement cannot be written', async () => {
		const { d1, fake } = await leased();
		fake.beforeStatement = (sql) => {
			if (sql.includes("status = 'settled'")) throw new Error('D1 down');
		};
		const res = await runClef(d1, new FakeAi(), cfg, 'tok', 'state', END);
		expect(res).toEqual({ ok: false, reason: 'db_error' });
		fake.beforeStatement = undefined;
		expect((await budgetStatus(d1, END))?.reserved_pico).toBe(attempt(fake).hold_pico);
	});

	it('cannot release the same hold twice', async () => {
		const { d1 } = await leased();
		const r = await reserve(d1, { model: 'clefFlash', holdPico: 1000, pool: 'live', poolLimitPico: 10_000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END });
		if (!r.ok) throw new Error('reserve');
		await settle(d1, r, 100, true);
		await expect(settle(d1, r, 100, true)).rejects.toThrow();
		expect((await budgetStatus(d1, END))?.reserved_pico).toBe(100);
	});

	it.each([4, 7, 11])('a high pass count (%i) with normal billed tokens settles normally', async (passes) => {
		const { d1, fake } = await leased();
		const ai = new FakeAi({ usage: { input_tokens: 600, output_tokens: 0, passes } });
		const res = await runClef(d1, ai, cfg, 'tok', 'state', END);
		expect(res.ok).toBe(true);
		const status = await budgetStatus(d1, END);
		expect(status?.disabled).toBe(0);
		expect(status!.reserved_pico).toBeLessThan(attempt(fake).hold_pico);
		expect(attempt(fake).status).toBe('settled');
	});

	it('pass count never replaces token usage for settlement', async () => {
		const { d1, fake } = await leased();
		const ai = new FakeAi({ usage: { passes: 2 } });
		expect((await runClef(d1, ai, cfg, 'tok', 'state', END)).ok).toBe(false);
		expect((await budgetStatus(d1, END))?.reserved_pico).toBe(attempt(fake).hold_pico);
	});

	it('repeated failing runs never reserve beyond the paced limit', async () => {
		const frames = Array.from({ length: 30 }, (_, i) =>
			ev({ seq: i + 1, rkey: `r${i}`, did: `did:plc:${'f'.repeat(23)}${String.fromCharCode(97 + (i % 26))}` })
		);
		const ai = new FakeAi({ throwOn: 'clef' });
		const s = setup(frames, { ai, env: { AI_MONTHLY_LIMIT_MICRO_USD: '10000' } });
		for (let i = 0; i < 5; i++) await s.run({ now: clock(T0 + i * 3600_000) });
		const status = await budgetStatus(s.d1, T0);
		expect(ai.calls.length).toBeGreaterThan(0);
		expect(status!.reserved_pico).toBeLessThanOrEqual(Math.floor((10_000 * 1_000_000 * 18) / 31));
		expect(ai.calls.length).toBe(status!.attempts);
	});
});

describe('invalidation when a URI is recreated', () => {
	it('retracts the old version even when the pending set is full', async () => {
		const s = await publishedSetup({ MAX_PENDING: '10' });
		// Fill pending.
		s.fake.sqlite.exec(
			`INSERT INTO posts (uri, did, rkey, cid, status, text, subject_created_at, event_ms, updated_at)
			 SELECT 'at://x/app.bsky.feed.post/f' || value, 'did:plc:x', 'f', 'c', 'pending', 't', '2026-12-18T00:00:00Z', ${T0}, 0
			 FROM json_each('[1,2,3,4,5,6,7,8,9,10]')`
		);
		s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }), ev({ seq: 3, rkey: 'a', cid: cid() }));
		s.env.MODE = 'ingest';
		await s.run({ now: clock(T0 + 60_000) });
		expect(s.net.pdsRecords.size).toBe(0);
		expect(rows(s.fake).some((r) => r.uri === URI('a'))).toBe(false);
	});

	it('a recreate in a later batch with a new CID retracts the old version', async () => {
		const s = await publishedSetup();
		s.js.frames.push(ev({ seq: 2, rkey: 'a', cid: cid() }));
		s.env.MODE = 'ingest';
		await s.run({ now: clock(T0 + 60_000) });
		expect(s.net.pdsRecords.size).toBe(0);
	});
});

describe('Jetstream info frames', () => {
	const info = (name: string) =>
		JSON.stringify({ $type: 'message', payload: { $type: 'network.bsky.jetstream.subscribeEvents#info', name, message: 'x' } });

	it.each(['FutureCursor', 'OutdatedCursor'])('stops on #info %s after upgrade without committing anything', async (name) => {
		const s = setup([ev({ seq: 10, rkey: 'a' })], { env: { MODE: 'ingest' } });
		await s.run();
		s.js.connect = async () => {
			const frames = [info(name), ev({ seq: 500, rkey: 'b' }), ev({ seq: 501, rkey: 'c' })];
			let i = 0;
			return {
				ok: true,
				stream: {
					close() {},
					[Symbol.asyncIterator]() {
						return { next: async () => (i < frames.length ? { value: frames[i++], done: false } : { value: undefined, done: true }) };
					}
				}
			};
		};
		const r = await s.run();
		expect(r.stopped).toBe(name === 'FutureCursor' ? 'future_cursor' : 'stream_error:info:OutdatedCursor');
		expect(await getCheckpoint(s.d1)).toBe(10);
		expect(rows(s.fake).map((x) => x.uri)).toEqual([URI('a')]);
	});

	it('an info frame after some events still discards the uncommitted batch', async () => {
		const s = setup([ev({ seq: 10, rkey: 'a' }), info('FutureCursor'), ev({ seq: 11, rkey: 'b' })], { env: { MODE: 'ingest' } });
		const r = await s.run();
		expect(r.stopped).toBe('future_cursor');
		expect(await getCheckpoint(s.d1)).toBeNull();
		expect(rows(s.fake).length).toBe(0);
	});
});

describe('AI over-hold detection with malformed answers', () => {
	const cfg = { gatewayId: 'gw', monthlyLimitPico: 5_000_000_000_000, backfillLimitPico: 0, windowLimitPico: 15e12, maxCallsPerRun: 10, releaseUnused: true };

	it.each([
		['huge usage', { input_tokens: 10_000_000 }],
		['huge usage and passes', { input_tokens: 10_000_000, passes: 11 }]
	])('disables the month on %s even when answers are malformed, and keeps the hold', async (_, usage) => {
		const { d1, fake } = createDb();
		await acquireLease(d1, 'tok', END, 600_000);
		const ai = { run: async () => ({ answers: { nonsense: true }, usage }) };
		const res = await runClef(d1, ai, cfg, 'tok', 'state', END);
		expect(res.ok).toBe(false);
		const status = await budgetStatus(d1, END);
		const att = fake.query<{ hold_pico: number }>('SELECT hold_pico FROM ai_attempt')[0];
		expect(status?.disabled).toBe(1);
		expect(status!.reserved_pico).toBeGreaterThanOrEqual(att.hold_pico);
	});

	it('malformed answers with normal usage keep the full hold but do not disable', async () => {
		const { d1, fake } = createDb();
		await acquireLease(d1, 'tok', END, 600_000);
		const ai = { run: async () => ({ answers: {}, usage: { input_tokens: 100 } }) };
		await runClef(d1, ai, cfg, 'tok', 'state', END);
		const status = await budgetStatus(d1, END);
		expect(status?.disabled).toBe(0);
		expect(status?.reserved_pico).toBe(fake.query<{ hold_pico: number }>('SELECT hold_pico FROM ai_attempt')[0].hold_pico);
	});
});

describe('PDS write responses', () => {
	async function decided(net: Parameters<typeof fakeNet>[0]) {
		const c = cid();
		const s = setup([ev({ seq: 1, rkey: 'a', cid: c })], { net });
		s.net.posts.set(URI('a'), { cid: c, did: AUTHOR });
		await s.run();
		return s;
	}

	it.each([
		['HTML', '<html>ok</html>'],
		['empty body', ''],
		['JSON array', '[]'],
		['wrong uri', JSON.stringify({ uri: `at://${PUBLISHER}/watch.atmo.movie.mention/other`, cid: `bafyrei${'a'.repeat(52)}` })],
		['other repo', JSON.stringify({ uri: `at://${AUTHOR}/watch.atmo.movie.mention/x`, cid: `bafyrei${'a'.repeat(52)}` })],
		['missing cid', '{"uri":"URI"}'],
		['bad cid', '{"uri":"URI","cid":"bafyx"}']
	])('a 2xx put with %s is not treated as published', async (_, body) => {
		const rkey = await mentionRkey(URI('a'));
		const s = await decided({ putResponse: body.replace('URI', `at://${PUBLISHER}/watch.atmo.movie.mention/${rkey}`) });
		expect(rows(s.fake)[0].status).toBe('publishing');
	});

	it.each([
		['HTML', '<html>deleted</html>'],
		['empty body', ''],
		['JSON null', 'null']
	])('a 2xx delete with %s keeps the retraction pending', async (_, body) => {
		const s = await decided({});
		expect(rows(s.fake)[0].status).toBe('published');
		s.net.deleteResponse = body;
		s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }));
		await s.run({ now: clock(T0 + 60_000) });
		expect(rows(s.fake)[0].status).toBe('retract');
		s.net.deleteResponse = null;
		await s.run({ now: clock(T0 + 3 * 3600_000) });
		expect(rows(s.fake).length).toBe(0);
		expect(s.net.pdsRecords.size).toBe(0);
	});

	it('an empty JSON object is a valid delete response', async () => {
		const s = await decided({});
		s.net.deleteResponse = '{}';
		s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }));
		await s.run({ now: clock(T0 + 60_000) });
		expect(rows(s.fake).length).toBe(0);
	});
});

describe('PDS response handling', () => {
	it.each([
		['not JSON', 'oops'],
		['missing records', '{}'],
		['records not an array', '{"records":{}}'],
		['foreign repo', `{"records":[{"uri":"at://did:plc:other/watch.atmo.movie.mention/x"}]}`]
	])('a malformed 200 list (%s) never erases tracking', async (_, body) => {
		const s = await publishedSetup();
		s.net.listBody = body;
		s.env.MODE = 'retract';
		await expect(s.run({ now: clock(T0 + 60_000) })).rejects.toThrow();
		expect(rows(s.fake).filter((r) => r.status === 'published').length).toBe(1);
	});

	it('an empty well-formed list finishes shutdown', async () => {
		const s = await publishedSetup();
		s.net.pdsRecords.clear();
		s.env.MODE = 'retract';
		await s.run({ now: clock(T0 + 60_000) });
		expect(rows(s.fake).length).toBe(0);
	});

	it('refuses redirects, including on login', async () => {
		const { fetch, net } = fakeNet({ redirect: true });
		await expect(login({ did: PUBLISHER, pdsUrl: PDS, appPassword: 'x' }, fetch)).rejects.toThrow(/redirect/);
		expect(net.requests.filter((r) => r.includes('evil')).length).toBe(0);
		await expect(listMentionRkeys({ did: PUBLISHER, pdsUrl: PDS, accessJwt: 'j', expMs: 0 }, 10, fetch)).rejects.toThrow(/redirect/);
	});

	it('keeps createdAt stable when a put response is lost', async () => {
		const c = cid();
		const s = setup([ev({ seq: 1, rkey: 'a', cid: c })], { net: { putLoseResponse: 1 } });
		s.net.posts.set(URI('a'), { cid: c, did: AUTHOR });
		await s.run();
		const first = JSON.stringify([...s.net.pdsRecords.values()][0]);
		await s.run({ now: clock(T0 + 3600_000) });
		expect(JSON.stringify([...s.net.pdsRecords.values()][0])).toBe(first);
		expect(rows(s.fake)[0].status).toBe('published');
	});
});

describe('pinned identity and source', () => {
	it('refuses to run when the publisher DID changes', async () => {
		const s = await publishedSetup();
		s.env.PUBLISHER_DID = `did:plc:${'h'.repeat(24)}`;
		const r = await s.run({ now: clock(T0 + 60_000) });
		expect(r.status).toBe('pin_mismatch');
		expect(s.net.requests.filter((x) => x.includes('createSession')).length).toBe(1);
	});

	it('refuses to run when the Jetstream host changes', async () => {
		const s = setup([ev({ seq: 1, rkey: 'a' })], { env: { MODE: 'ingest' } });
		await s.run();
		s.env.JETSTREAM_URL = 'wss://jetstream.us-west.bsky.network';
		const r = await s.run();
		expect(r.status).toBe('pin_mismatch');
		expect(s.js.connects.length).toBe(1);
	});

	it('does not skip ahead on FutureCursor', async () => {
		const s = setup([ev({ seq: 10, rkey: 'a' })], { env: { MODE: 'ingest' } });
		await s.run();
		s.js.futureCursor = true;
		const r = await s.run();
		expect(r.stopped).toBe('future_cursor');
		expect(await getCheckpoint(s.d1)).toBe(10);
	});

	it('stops without committing when the stream serves events before the cursor', async () => {
		const s = setup([ev({ seq: 10, rkey: 'a' })], { env: { MODE: 'ingest' } });
		await s.run();
		// A misbehaving source ignores the cursor and replays from the start.
		s.js.frames = [ev({ seq: 3, rkey: 'x' }), ev({ seq: 11, rkey: 'b' })];
		s.js.connect = async () => {
			const frames = s.js.frames;
			let i = 0;
			return {
				ok: true,
				stream: {
					close() {},
					[Symbol.asyncIterator]() {
						return { next: async () => (i < frames.length ? { value: frames[i++], done: false } : { value: undefined, done: true }) };
					}
				}
			};
		};
		const r = await s.run();
		expect(r.stopped).toBe('seq_before_cursor');
		expect(await getCheckpoint(s.d1)).toBe(10);
		expect(rows(s.fake).map((x) => x.uri)).toEqual([URI('a')]);
	});
});

describe('burst and queue bounds', () => {
	it('closes the socket when unconsumed frames exceed the byte bound', async () => {
		const listeners: Record<string, ((e: { data: string }) => void)[]> = {};
		let closed = false;
		const ws = {
			addEventListener: (t: string, f: (e: { data: string }) => void) => (listeners[t] ??= []).push(f),
			close: () => {
				closed = true;
			}
		} as unknown as WebSocket;
		const stream = wsToStream(ws);
		const frame = 'x'.repeat(100_000);
		const n = Math.ceil(MAX_QUEUE_BYTES / (frame.length * 3)) + 5;
		for (let i = 0; i < n; i++) listeners.message.forEach((f) => f({ data: frame }));
		expect(closed).toBe(true);
		let got = 0;
		for await (const _ of stream) got++;
		expect(got).toBeLessThan(n);
		expect(got * frame.length * 3).toBeLessThanOrEqual(MAX_QUEUE_BYTES);
	});

	it('a 5,000-event import burst from one account costs no AI and no stored rows', async () => {
		const frames = Array.from({ length: 5000 }, (_, i) =>
			ev({ seq: i + 1, rkey: `imp${i}`, createdAt: '2021-05-01T00:00:00.000Z', text: 'watched a great film' })
		);
		const s = setup(frames);
		const r = await s.run();
		expect(r.events).toBe(5000);
		expect(s.ai.calls.length).toBe(0);
		expect(rows(s.fake).length).toBe(0);
		expect(await getCheckpoint(s.d1)).toBe(5000);
	});
});
