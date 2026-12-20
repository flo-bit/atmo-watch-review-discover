import { expect, it } from 'vitest';
import { budgetStatus, reserveMany } from '../src/budget';
import { acquireLease, getCheckpoint, getMeta, releaseLease } from '../src/db';
import { MAX_SNAPSHOT_AGE_MS } from '../src/optout';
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

it('rolls back checkpoint and pending rows together on failure', async () => {
	const s = setup();
	s.fake.beforeStatement = (sql) => { if (sql.includes('INSERT INTO posts')) throw new Error('D1'); };
	expect((await s.run()).stopped).toBe('flush_failed');
	expect(await getCheckpoint(s.d1)).toBeNull();
	expect(s.ai.calls).toHaveLength(0);
	s.fake.beforeStatement = undefined;
	expect((await s.run()).published).toBe(1);
});

it('deduplicates later sequences exactly for six hours, retaining no rejected text', async () => {
	const s = setup();
	s.ai.b.review = 0;
	await s.run();
	expect(tracked(s.fake)).toEqual([{ uri: s.uri, cid: s.version, status: 'rejected', text: null, reason: 'not_review' }]);
	s.js.frames.push(ev({ seq: 2, rkey: 'a', cid: s.version }));
	await s.run(T0 + 21600000);
	expect(s.ai.calls).toHaveLength(1);
	s.js.frames.push(ev({ seq: 3, rkey: 'a', cid: s.version }));
	await s.run(T0 + 21600001);
	expect(tracked(s.fake)).toHaveLength(0);
	s.js.frames.push(ev({ seq: 4, rkey: 'a', cid: s.version }));
	await s.run(T0 + 21600002);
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
		expect(s.fake.query('SELECT status, stage FROM posts')).toEqual([{ status: 'pending', stage: 1 }]);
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
	expect(s.fake.query('SELECT attempts FROM posts')).toEqual([{ attempts: 1 }]);
	s.env.MODE = 'live';
	s.ai.b.spoilers = undefined;
	await s.run(T0 + 200000);
	await reserve('backfill');
	expect((await s.run(T0 + 400000)).recovered).toBe(1);
	expect(s.fake.query('SELECT spoiler_attempts FROM posts')).toEqual([{ spoiler_attempts: 1 }]);
	expect((await budgetStatus(s.d1, 'backfill'))!.reserved_pico).toBe(123);
});

it('fences result writes after lease loss; a later delete invalidates the recovered candidate', async () => {
	const s = setup();
	const original = s.ai.run.bind(s.ai);
	s.ai.run = async (...args) => {
		s.fake.sqlite.exec("UPDATE lease SET token = 'replacement'");
		return original(...args);
	};
	await expect(s.run()).rejects.toThrow(/CHECK/);
	expect(s.fake.query('SELECT stage FROM posts')).toEqual([{ stage: 0 }]);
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

it('seeks one window per tick through tied skipped timestamps across all work queues', async () => {
	const s = setup();
	Object.assign(s.env, { BACKFILL_LIMIT_MICRO_USD: '10000000', SPOILER_RETRO_PER_RUN: '50', SPOILER_UPDATES_PER_RUN: '20' });
	s.net.relayExtra = ['did:plc:a', 'did:plc:z'];
	// Pending sorts descending, all other queues ascending. The only eligible
	// entries are behind 220 unknown authors' rows in each ordering.
	for (const [prefix, status, spoilers] of [
		['pending', 'pending', 0], ['create', 'publishing', 0], ['update', 'published', 1], ['missing', 'published', null]
	] as const) {
		const did = status === 'pending' ? 'did:plc:z' : 'did:plc:a';
		s.fake.sqlite.prepare(`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<220)
			INSERT INTO posts (uri,did,rkey,cid,status,subject_created_at,event_ms,updated_at,spoilers)
			SELECT 'at://${did}/app.bsky.feed.post/${prefix}'||i,'${did}',i,'unknowncid',?,'2026',?,0,? FROM seq`)
			.run(status, T0 - 60000, spoilers);
	}
	for (const rkey of ['update', 'missing']) {
		const uri = postUri(AUTHOR, rkey);
		s.fake.sqlite.prepare(`INSERT INTO posts (uri,did,rkey,cid,status,subject_created_at,event_ms,updated_at,spoilers,text)
			VALUES (?,?,?,'bafyreiold','published','2026',0,0,?,'Watched Paddington 2, great film')`)
			.run(uri, AUTHOR, rkey, rkey === 'update' ? 1 : null);
	}
	for (let run = 0; run < 3; run++) {
		const selects: string[] = [];
		s.fake.beforeStatement = (sql) => {
			if (sql.includes('SELECT * FROM posts INDEXED BY')) selects.push(sql);
		};
		const r = await s.run(T0 + run * 120000);
		expect(selects).toHaveLength(6); // pending, publishing, update, one per fallback priority
		for (const sql of selects) {
			expect(sql).not.toContain('OFFSET');
			const plans = s.fake.query<{ detail: string }>(`EXPLAIN QUERY PLAN ${sql}`);
			expect(plans.some((p) => p.detail.includes('TEMP B-TREE'))).toBe(false);
		}
		expect(r.published).toBe(run === 2 ? 1 : 0);
		expect(s.ai.calls).toHaveLength(run === 2 ? 3 : 0);
	}
	expect(s.fake.query("SELECT count(*) AS n FROM posts WHERE did IN ('did:plc:a','did:plc:z')")).toEqual([{ n: 880 }]);
	expect(s.fake.query("SELECT spoiler_note FROM posts WHERE rkey = 'update'")).toEqual([{ spoiler_note: 'record_absent' }]);
	expect(s.fake.query("SELECT spoilers FROM posts WHERE rkey = 'missing'")).toEqual([{ spoilers: 1 }]);
	expect(s.fake.query("SELECT key FROM meta WHERE key LIKE 'scan:%'")).toEqual([]);
});

it('bounds delayed rows too and returns to a newly eligible head after the tail', async () => {
	const s = setup();
	s.fake.sqlite.exec(`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<110)
		INSERT INTO posts (uri,did,rkey,cid,status,subject_created_at,event_ms,updated_at,next_at,text)
		SELECT 'at://did:plc:x/app.bsky.feed.post/'||i,'did:plc:x',i,'bafyreiold','pending','2026',${T0},0,${T0 + 300000},'A movie review' FROM seq`);
	await s.run();
	expect(s.ai.calls).toHaveLength(0);
	expect(await getMeta(s.d1, 'scan:pending')).not.toBeNull();
	expect((await s.run(T0 + 120000)).published).toBe(1);
	expect(await getMeta(s.d1, 'scan:pending')).toBeNull();
	s.ai.b.review = 0;
	expect((await s.run(T0 + 360000)).ai?.clef).toBe(20);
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

it('rejects new rows for previously denied authors even through an unavailable run, and handles re-blocks', async () => {
	const s = setup();
	s.net.blockers = [AUTHOR];
	await s.run();
	let updates = 0;
	s.fake.beforeStatement = (sql) => { if (sql.includes('UPDATE posts INDEXED')) updates++; };
	s.net.optOutStatus.relay = 500;
	s.js.frames.push(ev({ seq: 2, rkey: 'b' }));
	await s.run(T0 + 120000);
	expect(tracked(s.fake)[1]).toMatchObject({ status: 'rejected', text: null, reason: 'opted_out' });
	s.net.optOutStatus.relay = undefined;
	await s.run(T0 + 240000);
	expect(tracked(s.fake).every((r) => r.status === 'rejected')).toBe(true);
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

it('bounds large inputs and never evicts pending work on capacity overflow', async () => {
	const s = setup();
	s.env.MODE = 'ingest';
	s.env.MAX_PENDING = '1000';
	s.js.frames = Array.from({ length: 1020 }, (_, i) => ev({ seq: i + 1, did: `did:plc:a${i}`, text: `Watched this film ${'a'.repeat(2960)}` }));
	expect((await s.run()).dropped).toBe(20);
	expect(await getMeta(s.d1, 'dropped_pending_full')).toBe('20');
	expect(tracked(s.fake)).toHaveLength(1000);
	s.js.frames = [ev({ seq: 1021, did: 'did:plc:a333', rkey: '3post334', op: 'update' })];
	expect((await s.run()).invalidated).toBe(1);
	expect(tracked(s.fake)).toHaveLength(999);
	expect((await s.run(T0 + 86400000)).expired).toBe(999);
	expect(tracked(s.fake)).toHaveLength(0);
});

it('keeps the old retraction even when a replacement is skipped and reported', async () => {
	const s = setup();
	await s.run();
	s.net.deleteFails = 1;
	const next = cid();
	s.net.posts.set(s.uri, { did: AUTHOR, cid: next });
	s.js.frames.push(ev({ seq: 2, rkey: 'a', cid: next }));
	expect((await s.run(T0 + 120000)).droppedRecreate).toBe(1);
	expect(s.ai.calls).toHaveLength(2);
	expect(tracked(s.fake)[0]).toMatchObject({ cid: s.version, status: 'retract' });
	expect(await s.run(T0 + 360000)).toMatchObject({ published: 0, retracted: 1 });
	expect(tracked(s.fake)).toHaveLength(0);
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

it('refreshes a 95-second-old cache before work and fails closed if that refresh fails', async () => {
	for (const unavailable of [false, true]) {
		const s = setup();
		s.env.MODE = 'ingest';
		await s.run();
		s.env.MODE = 'live';
		if (unavailable) s.net.optOutStatus.relay = 500;
		let now = T0 + 95000;
		const original = s.ai.run.bind(s.ai);
		s.ai.run = async (...args) => { now += 6000; return original(...args); };
		const result = await runOnce(s.env, { ai: s.ai, fetch: s.fetch, jetstream: s.js, now: () => now, log: () => {} });
		expect(result.optOut).toMatchObject(unavailable ? { available: false } : { available: true, refreshed: true });
		expect(s.ai.calls).toHaveLength(unavailable ? 0 : 2);
		expect(result.published).toBe(unavailable ? 0 : 1);
	}
});
