import { describe, expect, it } from 'vitest';
import { runWave } from '../src/ai';
import { BACKFILL_BUCKET, budgetStatus, windowChargedPico } from '../src/budget';
import { acquireLease } from '../src/db';
import { runBackfillAi, runOnce } from '../src/run';
import { mentionRkey, postUri } from '../src/util';
import { availablePoints, reservePoints, tierCaps } from '../src/writes';
import { createDb } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, PUBLISHER, T0, baseEnv, clock, fakeNet } from './helpers';

const END = Date.parse('2026-12-31T23:00:00Z');
const quiet = () => {};
const cfg = { gatewayId: 'atmo-watch-reviews', monthlyLimitPico: 5e12, backfillLimitPico: 10e12, windowLimitPico: 15e12, maxCallsPerRun: 400, releaseUnused: true };

function insertBackfill(fake: ReturnType<typeof createDb>['fake'], n: number, opts: { status?: string; did?: (i: number) => string } = {}) {
	for (let i = 0; i < n; i++) {
		const did = opts.did?.(i) ?? `did:plc:${String(i).padStart(24, 'q')}`;
		const uri = postUri(did, `3k${String(i).padStart(11, 'a')}`);
		fake.sqlite
			.prepare(
				`INSERT INTO posts (uri, did, rkey, cid, status, text, subject_created_at, event_ms, updated_at, source, bf_rank, tmdb_id, record_created_at)
				 VALUES (?, ?, ?, ?, ?, 'Watched Paddington 2, loved this film', '2024-01-01T00:00:00.000Z', 0, 0, 'backfill', ?, ?, ?)`
			)
			.run(uri, did, `3k${String(i).padStart(11, 'a')}`, `bafyrei${String(i).padStart(10, 'c')}`, opts.status ?? 'pending', i + 1, opts.status === 'publishing' ? 346648 : null, opts.status === 'publishing' ? '2026-12-18T00:00:00.000Z' : null);
	}
}

function setup(env: Record<string, string | undefined> = {}, ai = new FakeAi()) {
	const { d1, fake } = createDb();
	const { fetch, net } = fakeNet();
	const e = baseEnv(d1, { BACKFILL_LIMIT_MICRO_USD: '10000000', BACKFILL_CANDIDATES_PER_RUN: '300', AI_MAX_CALLS_PER_RUN: '700', ...env });
	const js = new FakeJetstream([]);
	return {
		d1,
		fake,
		net,
		ai,
		env: e,
		bf: (now = clock()) => runBackfillAi(e, { ai, fetch, now, log: quiet }),
		main: (now = clock()) => runOnce(e, { jetstream: js, ai, fetch, now, log: quiet })
	};
}

/** Counts D1 round trips (prepare().run/all/first and batch each count once). */
function countQueries(fake: ReturnType<typeof createDb>['fake']) {
	let n = 0;
	const origBatch = fake.batch.bind(fake);
	fake.batch = async (stmts) => {
		n++;
		fake.inBatch = true;
		try {
			return await origBatch(stmts);
		} finally {
			fake.inBatch = false;
		}
	};
	fake.beforeStatement = () => {
		if (!fake.inBatch) n++;
	};
	return () => n;
}

describe('waves', () => {
	it('runs at most N calls at once and stays within the paced pool', async () => {
		const { d1 } = createDb();
		await acquireLease(d1, 'tok', END, 600_000);
		let active = 0;
		let peak = 0;
		const ai = {
			run: async () => {
				active++;
				peak = Math.max(peak, active);
				await new Promise((r) => setTimeout(r, 2));
				active--;
				return { answers: { review: { noul: 0.9 }, sentiment: { score: 3 } }, usage: { input_tokens: 300 } };
			}
		};
		const tasks = Array.from({ length: 40 }, () => ({ model: 'clefFlash' as const, state: 'x' }));
		const r = await runWave(d1, ai, cfg, 'tok', tasks, END, 'backfill', 6);
		expect(peak).toBeLessThanOrEqual(6);
		expect(r.results.every((x) => x.ok)).toBe(true);
		expect((await budgetStatus(d1, BACKFILL_BUCKET))!.reserved_pico).toBe(40 * 300 * 38_000);
	});

	it('a gateway cap costs one probe call and releases the unlaunched holds', async () => {
		const { d1, fake } = createDb();
		await acquireLease(d1, 'tok', END, 600_000);
		let calls = 0;
		const ai = {
			run: async () => {
				calls++;
				throw new Error('429 Too Many Requests: spend limit');
			}
		};
		const tasks = Array.from({ length: 50 }, () => ({ model: 'clefFlash' as const, state: 'x' }));
		const r = await runWave(d1, ai, cfg, 'tok', tasks, END, 'backfill', 6);
		expect(calls).toBe(1);
		expect(r.stop).toBe('gateway_cap');
		const holds = fake.query<{ status: string; hold_pico: number }>('SELECT status, hold_pico FROM ai_attempt');
		expect(holds.filter((h) => h.status === 'failed').length).toBe(1);
		// Only the launched call keeps its hold.
		expect((await budgetStatus(d1, BACKFILL_BUCKET))!.reserved_pico).toBe(holds.find((h) => h.status === 'failed')!.hold_pico);
		expect(await windowChargedPico(d1, END)).toBe(holds.find((h) => h.status === 'failed')!.hold_pico);
	});

	it('denied holds are never called and later tasks do not overspend', async () => {
		const { d1 } = createDb();
		await acquireLease(d1, 'tok', END, 600_000);
		const ai = new FakeAi();
		const tasks = Array.from({ length: 20 }, () => ({ model: 'clefFlash' as const, state: 'x' }));
		const r = await runWave(d1, ai, { ...cfg, backfillLimitPico: 3 * 700_000_000 }, 'tok', tasks, END, 'backfill', 6);
		expect(ai.calls.length).toBeLessThan(20);
		expect(r.results.filter((x) => x.ok).length).toBe(ai.calls.length);
		expect((await budgetStatus(d1, BACKFILL_BUCKET))!.reserved_pico).toBeLessThanOrEqual(3 * 700_000_000);
	});

	it('a failed settlement batch keeps every launched hold and trusts no result', async () => {
		const { d1, fake } = createDb();
		await acquireLease(d1, 'tok', END, 600_000);
		const tasks = Array.from({ length: 5 }, () => ({ model: 'clefFlash' as const, state: 'x' }));
		const ai = new FakeAi();
		const run = runWave(d1, ai, cfg, 'tok', tasks, END, 'backfill', 6);
		fake.beforeStatement = (sql) => {
			if (sql.includes("status = 'settled'") && ai.calls.length === 5) throw new Error('D1 down');
		};
		const r = await run;
		fake.beforeStatement = undefined;
		expect(r.results.some((x) => x.ok)).toBe(false);
		const held = fake.query<{ n: number }>("SELECT sum(hold_pico) AS n FROM ai_attempt WHERE status = 'reserved'")[0].n;
		expect((await budgetStatus(d1, BACKFILL_BUCKET))!.reserved_pico).toBe(held);
	});
});

describe('separate backfill AI job', () => {
	it('processes 300 candidates within the per-invocation D1 query limit', async () => {
		const s = setup({ MODE: 'dry-run', PUBLISHER_DID: undefined, OPTOUT_SUBJECT_DID: PUBLISHER, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined, AI_CONCURRENCY: '8' });
		insertBackfill(s.fake, 300);
		const queries = countQueries(s.fake);
		const r = await s.bf();
		expect(r.candidates).toBe(300);
		expect(s.ai.calls.length).toBe(600);
		expect(queries()).toBeLessThan(200);
		expect(s.fake.query<{ n: number }>("SELECT count(*) AS n FROM posts WHERE status = 'dry_run'")[0].n).toBe(300);
	});

	it('never touches live rows or the PDS', async () => {
		const s = setup();
		insertBackfill(s.fake, 3);
		await s.bf();
		expect(s.net.requests.filter((r) => r.includes('pds.example.com') || r.includes('jetstream')).length).toBe(0);
	});

	it('pauses AI while the publish backlog is large', async () => {
		const s = setup({ BACKFILL_MAX_WRITE_BACKLOG: '5' });
		insertBackfill(s.fake, 5, { status: 'publishing' });
		insertBackfill(s.fake, 3, { did: (i) => `did:plc:${String(i).padStart(24, 'z')}` });
		const r = await s.bf();
		expect(r.stopped).toBe('write_backlog');
		expect(s.ai.calls.length).toBe(0);
	});

	it('overlapping jobs do not process the same rows', async () => {
		const s = setup();
		insertBackfill(s.fake, 10);
		const [a, b] = await Promise.all([s.bf(), s.bf()]);
		expect([a.status, b.status].sort()).toEqual(['busy', 'done']);
	});

	it('a stale job cannot write results to an invalidated or reclaimed row', async () => {
		const s = setup({ MODE: 'dry-run', PUBLISHER_DID: undefined, OPTOUT_SUBJECT_DID: PUBLISHER, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined });
		insertBackfill(s.fake, 2);
		const ai = new FakeAi();
		const run = ai.run.bind(ai);
		// While the job's AI calls are in flight, the source is deleted and the other row reclaimed.
		ai.run = async (...args: Parameters<typeof ai.run>) => {
			if (ai.calls.length === 0) {
				s.fake.sqlite.exec("DELETE FROM posts WHERE bf_rank = 1");
				s.fake.sqlite.exec("UPDATE posts SET claim = 'someone-else' WHERE bf_rank = 2");
			}
			return run(...args);
		};
		await runBackfillAi(s.env, { ai, fetch: fakeNet().fetch, now: clock(), log: quiet });
		const rows = s.fake.query<{ bf_rank: number; status: string; stage: number }>('SELECT bf_rank, status, stage FROM posts');
		expect(rows).toEqual([{ bf_rank: 2, status: 'pending', stage: 0 }]);
	});

	it('a crashed job’s claims expire and rows are picked up again', async () => {
		const s = setup({ MODE: 'dry-run', PUBLISHER_DID: undefined, OPTOUT_SUBJECT_DID: PUBLISHER, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined });
		insertBackfill(s.fake, 2);
		s.fake.sqlite.exec(`UPDATE posts SET claim = 'dead', claim_until = ${T0 + 60_000}`);
		await s.bf(clock(T0));
		expect(s.ai.calls.length).toBe(0);
		await s.bf(clock(T0 + 120_000));
		expect(s.ai.calls.length).toBe(4);
	});
});

describe('PDS write points', () => {
	const limits = { hour: 4800, day: 34500 };

	it('reserves per tier with headroom for live and deletes', async () => {
		const { d1 } = createDb();
		expect(tierCaps(limits, 'backfill')).toEqual({ hour: 4200, day: 31500 });
		expect(await reservePoints(d1, limits, 'backfill', 4200, T0)).toBe(true);
		expect(await reservePoints(d1, limits, 'backfill', 3, T0)).toBe(false);
		expect(await reservePoints(d1, limits, 'live', 300, T0)).toBe(true);
		expect(await reservePoints(d1, limits, 'live', 300, T0)).toBe(false);
		expect(await reservePoints(d1, limits, 'delete', 300, T0)).toBe(true);
		expect(await reservePoints(d1, limits, 'delete', 1, T0)).toBe(false);
	});

	it('the hour window rolls and the day window is enforced', async () => {
		const { d1 } = createDb();
		expect(await reservePoints(d1, limits, 'backfill', 4200, T0)).toBe(true);
		expect(await availablePoints(d1, limits, 'backfill', T0 + 61 * 60_000)).toBe(4200);
		// The day cap (31,500) allows 7 full hours of 4,200, not 8.
		for (let h = 1; h < 7; h++) expect(await reservePoints(d1, limits, 'backfill', 4200, T0 + h * 61 * 60_000)).toBe(true);
		expect(await reservePoints(d1, limits, 'backfill', 4200, T0 + 7 * 61 * 60_000)).toBe(false);
		expect(await availablePoints(d1, limits, 'backfill', T0 + 7 * 61 * 60_000)).toBe(31500 - 7 * 4200);
	});

	it('seeding old usage counts against the windows', async () => {
		const { d1, fake } = createDb();
		fake.sqlite.exec(`INSERT INTO write_points (minute, points) VALUES (${Math.floor(T0 / 60_000) - 30}, 4000)`);
		expect(await availablePoints(d1, limits, 'backfill', T0)).toBe(200);
	});

	it('publishes about 1,400 creates per hour at the default caps', async () => {
		const s = setup({ PUBLISH_PER_RUN: '200', BACKFILL_PUBLISH_PER_RUN: '200' });
		insertBackfill(s.fake, 1500, { status: 'publishing' });
		for (const r of s.fake.query<{ uri: string; cid: string; did: string }>('SELECT uri, cid, did FROM posts')) s.net.posts.set(r.uri, { cid: r.cid, did: r.did });
		for (let i = 0; i < 30; i++) await s.main(clock(T0 + i * 120_000));
		expect(s.net.pdsRecords.size).toBe(1400);
		expect(s.net.applyCalls).toBeLessThanOrEqual(30);
	});
});

describe('applyWrites outcomes', () => {
	async function decided(n: number, net: Partial<ReturnType<typeof fakeNet>['net']> = {}) {
		const s = setup({ PUBLISH_PER_RUN: '50', BACKFILL_PUBLISH_PER_RUN: '50' });
		Object.assign(s.net, net);
		insertBackfill(s.fake, n, { status: 'publishing' });
		for (const r of s.fake.query<{ uri: string; cid: string; did: string }>('SELECT uri, cid, did FROM posts')) s.net.posts.set(r.uri, { cid: r.cid, did: r.did });
		return s;
	}
	const statuses = (s: { fake: ReturnType<typeof createDb>['fake'] }) =>
		s.fake.query<{ status: string; write_state: string | null }>('SELECT status, write_state FROM posts ORDER BY bf_rank');

	it('a lost response is verified with getRecord and never sent twice', async () => {
		const s = await decided(3, { putLoseResponse: 1 });
		await s.main();
		expect(statuses(s).every((x) => x.status === 'publishing' && x.write_state === 'sent')).toBe(true);
		const before = s.net.applyCalls;
		await s.main(clock(T0 + 600_000));
		expect(s.net.applyCalls).toBe(before);
		expect(statuses(s).every((x) => x.status === 'published')).toBe(true);
		expect(s.fake.query<{ p: number }>('SELECT sum(points) AS p FROM write_points')[0].p).toBe(9);
	});

	it('a 429 backs off without retry storms and charges points once', async () => {
		const s = await decided(3, { rateLimited: 1 });
		await s.main();
		expect(statuses(s).every((x) => x.write_state === 'clear')).toBe(true);
		await s.main(clock(T0 + 60_000));
		expect(s.net.applyCalls).toBe(1);
		await s.main(clock(T0 + 11 * 60_000));
		expect(s.net.applyCalls).toBe(2);
		expect(statuses(s).every((x) => x.status === 'published')).toBe(true);
	});

	it('a source deleted during the call is retracted, not marked published', async () => {
		const s = await decided(1);
		const f = s.net;
		const uri = s.fake.query<{ uri: string }>('SELECT uri FROM posts')[0].uri;
		const orig = s.env;
		void orig;
		// Simulate invalidation landing while applyWrites is in flight.
		const fakeApply = s.fake.batch.bind(s.fake);
		let armed = true;
		s.fake.batch = async (stmts) => {
			const r = await fakeApply(stmts);
			if (armed && f.applyCalls === 1) {
				armed = false;
				s.fake.sqlite.exec(`UPDATE posts SET status = 'retract', write_state = NULL WHERE uri = '${uri}'`);
			}
			return r;
		};
		await s.main();
		await s.main(clock(T0 + 120_000));
		expect(s.fake.query('SELECT * FROM posts').length).toBe(0);
		expect(s.net.pdsRecords.size).toBe(0);
	});

	it('never overwrites or deletes someone else’s record on a key conflict', async () => {
		const s = await decided(1);
		const row = s.fake.query<{ uri: string }>('SELECT uri FROM posts')[0];
		const key = `${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(row.uri)}`;
		const foreign = { $type: 'watch.atmo.movie.mention', subject: { uri: postUri(AUTHOR, 'other'), cid: 'bafyreix' } };
		s.net.pdsRecords.set(key, foreign);
		await s.main();
		await s.main(clock(T0 + 600_000));
		expect(s.net.pdsRecords.get(key)).toEqual(foreign);
		expect(s.fake.query<{ status: string; reason: string }>('SELECT status, reason FROM posts')[0]).toEqual({ status: 'rejected', reason: 'rkey_conflict' });
		expect(s.net.requests.some((r) => r.includes('deleteRecord'))).toBe(false);
	});

	it('an existing matching record (from the old version) is adopted, not rewritten', async () => {
		const s = await decided(1);
		const row = s.fake.query<{ uri: string; cid: string }>('SELECT uri, cid FROM posts')[0];
		s.fake.sqlite.exec("UPDATE posts SET attempts = 1");
		s.net.pdsRecords.set(`${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(row.uri)}`, {
			$type: 'watch.atmo.movie.mention',
			subject: { uri: row.uri, cid: row.cid }
		});
		await s.main();
		expect(s.net.applyCalls).toBe(0);
		expect(statuses(s)[0].status).toBe('published');
	});

	it('live mentions go first and backfill waits when points are short', async () => {
		const s = await decided(5, {});
		s.fake.sqlite.exec(`INSERT INTO write_points (minute, points) VALUES (${Math.floor(T0 / 60_000)}, 4200)`);
		await s.main();
		expect(s.net.applyCalls).toBe(0);
		expect(await availablePoints(s.d1, { hour: 4800, day: 34500 }, 'live', T0)).toBe(500);
	});

	it('retractions reserve delete points and still run when backfill is out of points', async () => {
		const s = await decided(1);
		await s.main();
		s.fake.sqlite.exec(`INSERT INTO write_points (minute, points) VALUES (${Math.floor(T0 / 60_000) + 1}, 4400)`);
		s.fake.sqlite.exec("UPDATE posts SET status = 'retract'");
		await s.main(clock(T0 + 90_000));
		expect(s.net.pdsRecords.size).toBe(0);
	});
});

describe('deployment wiring', () => {
	it('the backfill cron in wrangler.jsonc matches the handler routing', async () => {
		const { readFileSync } = await import('node:fs');
		const { join } = await import('node:path');
		const { BACKFILL_AI_CRON } = await import('../src/run');
		const raw = String(readFileSync(join(import.meta.dirname, '..', 'wrangler.jsonc')));
		const crons = JSON.parse(raw.replace(/^\s*\/\/.*$/gm, '')).triggers.crons as string[];
		expect(crons).toEqual(['*/2 * * * *', BACKFILL_AI_CRON]);
	});
});
