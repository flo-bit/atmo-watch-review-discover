import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { budgetStatus, reserveMany } from '../src/budget';
import { acquireLease, getCheckpoint, getMeta, releaseLease } from '../src/db';
import { MAX_SNAPSHOT_AGE_MS } from '../src/optout';
import { LiveQueue } from '../src/queue';
import { runOnce } from '../src/run';
import { postUri } from '../src/util';
import { createDb, tracked } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, T0, baseEnv, cid, ev, fakeNet } from './helpers';

function setup() {
	const { d1, fake } = createDb();
	const { fetch, net } = fakeNet();
	const env = baseEnv(d1);
	const js = new FakeJetstream([]);
	const ai = new FakeAi({ spoilers: true });
	const uri = postUri(AUTHOR, 'a');
	const version = cid();
	js.frames.push(ev({ seq: 1, rkey: 'a', cid: version }));
	net.posts.set(uri, { cid: version, did: AUTHOR });
	const run = (now = T0) => runOnce(env, { jetstream: js, ai, fetch, now: () => now, log: () => {} });
	return { d1, fake, fetch, net, env, js, ai, uri, version, run };
}

it('rolls back checkpoint and pages together and discards the failed in-memory copy', async () => {
	const s = setup();
	s.fake.beforeStatement = (sql) => { if (sql.includes('INSERT INTO live_pages')) throw new Error('D1'); };
	expect((await s.run()).stopped).toBe('flush_failed');
	expect(await getCheckpoint(s.d1)).toBeNull();
	expect(s.ai.calls).toHaveLength(0);
	s.fake.beforeStatement = undefined;
	expect((await s.run()).published).toBe(1);
});

it('deduplicates later sequences exactly for six hours, retaining no rejected text or post row', async () => {
	const s = setup();
	s.ai.b.review = 0;
	await s.run();
	expect(s.fake.query('SELECT * FROM posts')).toHaveLength(0);
	const [{ items }] = s.fake.query<{ items: string }>('SELECT items FROM live_pages');
	expect(JSON.parse(items)).toEqual([{ uri: s.uri, cid: s.version, until: T0 + 21600000 }]);
	s.js.frames.push(ev({ seq: 2, rkey: 'a', cid: s.version }));
	await s.run(T0 + 21600000);
	expect(s.ai.calls).toHaveLength(1);
	s.js.frames.push(ev({ seq: 3, rkey: 'a', cid: s.version }));
	await s.run(T0 + 21600001);
	expect(s.ai.calls).toHaveLength(2);
});

it('bounds retries even across repeated deaths after settlement, and does not replay a successful stage', async () => {
	const s = setup();
	for (let i = 0; i < 4; i++) {
		s.fake.beforeStatement = (sql) => {
			if (sql.includes('DELETE FROM in_flight') && s.ai.calls.length >= 2) throw new Error('crash');
		};
		const time = T0 + i * 3600000;
		await expect(s.run(time)).rejects.toThrow('crash');
		expect(s.fake.query('SELECT settled FROM in_flight')).toEqual([{ settled: 1 }]);
		expect(s.fake.query('SELECT * FROM posts')).toHaveLength(0);
		s.fake.beforeStatement = undefined;
		expect((await s.run(time + 120000)).recovered).toBe(1);
	}
	s.fake.beforeStatement = undefined;
	await s.run(T0 + 5 * 3600000);
	expect(s.ai.calls.filter((c) => c.model.includes('clef'))).toHaveLength(1);
	expect(s.ai.calls).toHaveLength(5);
	expect(tracked(s.fake)[0].status).toBe('rejected');
	expect(s.net.applyCalls).toBe(0);
	expect((await budgetStatus(s.d1, T0))!.attempts).toBe(5);
});

it('recovers a pre-launch reservation without refund, including a spoiler wave', async () => {
	const s = setup();
	s.env.MODE = 'ingest';
	await s.run();
	const reserve = async (pool: 'live' | 'backfill') => {
		await acquireLease(s.d1, 'dead', T0, 1000);
		const held = await reserveMany(s.d1, { pool, poolLimitPico: 1e12, windowCapPico: 1e12, leaseToken: 'dead', nowMs: T0 },
			[{ model: 'clefFlash', holdPico: 123 }], [{ uri: s.uri, cid: s.version }]);
		expect(held[0].ok).toBe(true);
	};
	await reserve('live');
	expect((await s.run(T0 + 2000)).recovered).toBe(1);
	expect((await budgetStatus(s.d1, T0))!.reserved_pico).toBe(123);
	expect((await LiveQueue.load(s.d1, T0)).pending.get(s.uri)?.attempts).toBe(1);
	s.env.MODE = 'live';
	s.ai.b.spoilers = undefined;
	await s.run(T0 + 200000);
	await reserve('backfill');
	expect((await s.run(T0 + 400000)).recovered).toBe(1);
	expect(s.fake.query('SELECT spoiler_attempts FROM posts')).toEqual([{ spoiler_attempts: 1 }]);
	expect((await budgetStatus(s.d1, 'backfill'))!.reserved_pico).toBe(123);
});

it('fences result writes after lease loss; a later delete invalidates the recovered page', async () => {
	const s = setup();
	const original = s.ai.run.bind(s.ai);
	s.ai.run = async (...args) => {
		s.fake.sqlite.exec("UPDATE lease SET token = 'replacement'");
		return original(...args);
	};
	await expect(s.run()).rejects.toThrow(/CHECK/);
	expect((await LiveQueue.load(s.d1, T0)).pending.get(s.uri)?.stage).toBe(0);
	await releaseLease(s.d1, 'replacement');
	s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }));
	expect((await s.run(T0 + 120000)).invalidated).toBe(1);
	expect(tracked(s.fake)).toHaveLength(0);
	expect(s.ai.calls).toHaveLength(1);
});

it('retains the full wave hold and backs off after a failed settlement', async () => {
	const s = setup();
	s.fake.beforeStatement = (sql) => { if (sql.includes('UPDATE in_flight SET settled')) throw new Error('D1'); };
	expect((await s.run()).ai).toEqual({ clef_db_error: 1 });
	s.fake.beforeStatement = undefined;
	expect(s.fake.query('SELECT gross_holds = reserved_pico AS charged FROM budget_month')).toEqual([{ charged: 1 }]);
	expect(s.fake.query('SELECT * FROM in_flight')).toHaveLength(0);
	await s.run(T0 + 1000);
	expect(s.ai.calls).toHaveLength(1);
	expect((await s.run(T0 + 120000)).published).toBe(1);
});

it('pages past unknown authors without publishing or retracting their queued records', async () => {
	const s = setup();
	s.net.relayExtra = ['did:plc:unknown'];
	s.fake.sqlite.exec(`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<60)
		INSERT INTO posts (uri,did,rkey,cid,status,subject_created_at,event_ms,updated_at,tmdb_id)
		SELECT 'at://did:plc:unknown/app.bsky.feed.post/'||i,'did:plc:unknown',i,'bafyreiold','publishing','2026',0,i,1 FROM seq`);
	expect((await s.run()).published).toBe(1);
	expect(s.fake.query("SELECT count(*) AS n FROM posts WHERE status = 'publishing'")).toEqual([{ n: 60 }]);
});

it('keeps a TMDB retry with its answer, without repeating either inference', async () => {
	const s = setup();
	s.net.tmdbStatus = 500;
	await s.run();
	expect(s.fake.query('SELECT stage, attempts, spoilers FROM posts')).toEqual([{ stage: 2, attempts: 1, spoilers: 1 }]);
	s.net.tmdbStatus = 200;
	expect((await s.run(T0 + 180000)).published).toBe(1);
	expect(s.ai.calls).toHaveLength(2);
	expect(s.fake.query('SELECT text, spoiler_remote FROM posts')).toEqual([{ text: null, spoiler_remote: 1 }]);
});

it('persists outstanding denials independently of refresh, even after expiry or an unblock', async () => {
	const s = setup();
	s.net.snapshotMs = T0;
	await s.run();
	s.net.blockers = [AUTHOR];
	s.fake.beforeStatement = (sql) => { if (sql.includes('UPDATE posts INDEXED')) throw new Error('interrupted apply'); };
	expect((await s.run(T0 + 120000)).optOut?.available).toBe(false);
	expect(await getMeta(s.d1, 'optout_due')).toBe(JSON.stringify([AUTHOR]));
	expect(await getMeta(s.d1, 'optout_applied')).toBeNull();
	s.fake.beforeStatement = undefined;
	s.net.blockers = [];
	s.js.frames.push(ev({ seq: 2, rkey: 'new', did: 'did:plc:new' }));
	const r = await s.run(T0 + MAX_SNAPSHOT_AGE_MS + 1);
	expect(r.optOut?.available).toBe(false);
	expect(r.retracted).toBe(1);
	expect(await getMeta(s.d1, 'optout_due')).toBeNull();
	expect(s.ai.calls).toHaveLength(2);
	s.net.snapshotMs = T0 + MAX_SNAPSHOT_AGE_MS + 1;
	// A head cannot give a stale cached export a new lease on life.
	expect((await s.run(s.net.snapshotMs)).optOut?.available).toBe(false);
	s.net.snapshotCursor++;
	expect((await s.run(s.net.snapshotMs)).optOut?.available).toBe(true);
	expect(await getMeta(s.d1, 'optout_applied')).toBe('[]');
});

it('applies unchanged denials only to new pages, including after an unavailable run, and handles re-blocks', async () => {
	const s = setup();
	s.net.blockers = [AUTHOR];
	await s.run();
	let updates = 0;
	s.fake.beforeStatement = (sql) => { if (sql.includes('UPDATE posts INDEXED')) updates++; };
	s.net.optOutStatus.relay = 500;
	s.js.frames.push(ev({ seq: 2, rkey: 'b' }));
	await s.run(T0 + 120000);
	expect((await LiveQueue.load(s.d1, T0)).pending.size).toBe(1);
	s.net.optOutStatus.relay = undefined;
	await s.run(T0 + 240000);
	expect((await LiveQueue.load(s.d1, T0)).pending.size).toBe(0);
	expect(s.ai.calls).toHaveLength(0);
	expect(updates).toBe(0);
	s.net.blockers = [];
	await s.run(T0 + 360000);
	s.net.blockers = [AUTHOR];
	await s.run(T0 + 480000);
	expect(updates).toBe(2);
});

it('does not send later calls or publish after a snapshot ages out mid-wave', async () => {
	const s = setup();
	s.js.frames.push(ev({ seq: 2, rkey: 'b' }));
	s.net.snapshotMs = T0 - MAX_SNAPSHOT_AGE_MS + 500;
	let now = T0;
	const original = s.ai.run.bind(s.ai);
	s.ai.run = async (...args) => { now += 1000; return original(...args); };
	await runOnce(s.env, { ai: s.ai, fetch: s.fetch, jetstream: s.js, now: () => now, log: () => {} });
	expect(s.ai.calls).toHaveLength(1);
	expect(s.net.applyCalls).toBe(0);
	expect((await budgetStatus(s.d1, T0))?.attempts).toBe(1);
});

it('pages large inputs, updates the right page and never evicts on capacity overflow', async () => {
	const s = setup();
	s.env.MODE = 'ingest';
	s.env.MAX_PENDING = '1000';
	s.js.frames = Array.from({ length: 1020 }, (_, i) => ev({ seq: i + 1, did: `did:plc:a${i}`, text: `Watched this film ${'a'.repeat(2960)}` }));
	expect((await s.run()).dropped).toBe(20);
	expect(await getMeta(s.d1, 'dropped_pending_full')).toBe('20');
	const pages = s.fake.query<{ bytes: number }>('SELECT length(CAST(items AS BLOB)) AS bytes FROM live_pages');
	expect(pages.length).toBeGreaterThan(16);
	expect(pages.every((p) => p.bytes < 200000)).toBe(true);
	s.js.frames = [ev({ seq: 1021, did: 'did:plc:a333', rkey: '3post334', op: 'update' })];
	expect((await s.run()).invalidated).toBe(1);
	expect((await LiveQueue.load(s.d1, T0)).pending.size).toBe(999);
	expect((await s.run(T0 + 86400000)).expired).toBe(999);
	expect(tracked(s.fake)).toHaveLength(0);
});

it('waits for the old version to retract before processing a replacement', async () => {
	const s = setup();
	await s.run();
	s.net.deleteFails = 1;
	const next = cid();
	s.net.posts.set(s.uri, { did: AUTHOR, cid: next });
	s.js.frames.push(ev({ seq: 2, rkey: 'a', cid: next }));
	await s.run(T0 + 120000);
	expect(s.ai.calls).toHaveLength(2);
	expect((await LiveQueue.load(s.d1, T0)).pending.get(s.uri)?.cid).toBe(next);
	const r = await s.run(T0 + 360000);
	expect(r).toMatchObject({ published: 1, retracted: 1 });
	expect(tracked(s.fake)[0].cid).toBe(next);
});

it('drains 1,860 old pending rows without losing stage, retry or replay state', async () => {
	const s = setup();
	s.env.CANDIDATES_PER_RUN = '200';
	s.env.AI_MAX_CALLS_PER_RUN = '200';
	s.ai.b.review = 0;
	s.fake.sqlite.exec(`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<1860)
		INSERT INTO posts (uri,did,rkey,cid,status,stage,subject_created_at,event_ms,updated_at,text)
		SELECT 'at://did:plc:x/app.bsky.feed.post/'||i,'did:plc:x',i,'bafyreiold','pending',i=1,'2026',${T0}-i,0,'Not a review' FROM seq`);
	for (let i = 0; i < 10; i++) await s.run(T0 + 120000*i);
	expect(s.ai.calls).toHaveLength(1861);
	expect(s.ai.calls.filter((x) => x.model.includes('clairic'))).toHaveLength(1);
	expect(tracked(s.fake).filter((r) => r.status === 'rejected')).toHaveLength(1861);
});

it('supports paused rollback of both unprocessed pages and dedup keys without overwriting existing rows', async () => {
	const s = setup();
	s.ai.b.review = 0;
	await s.run();
	s.ai.b.review = 1;
	s.env.AI_MAX_CALLS_PER_RUN = '1';
	s.js.frames.push(ev({ seq: 2, rkey: 'b' }));
	await s.run(T0 + 120000);
	const restore = readFileSync(join(import.meta.dirname, '../ops/restore-pages.sql'), 'utf8');
	s.fake.sqlite.exec(restore);
	expect(s.fake.query('SELECT rkey, did, status, stage, sentiment, updated_at FROM posts ORDER BY rkey')).toEqual([
		{ rkey: 'a', did: AUTHOR, status: 'rejected', stage: 0, sentiment: null, updated_at: T0 },
		{ rkey: 'b', did: AUTHOR, status: 'pending', stage: 1, sentiment: 80, updated_at: T0 - 60000 }
	]);
	expect(() => s.fake.sqlite.exec(restore)).toThrow(/UNIQUE/);
	s.fake.sqlite.exec('DELETE FROM live_pages');
	expect(tracked(s.fake)).toHaveLength(2);
});
