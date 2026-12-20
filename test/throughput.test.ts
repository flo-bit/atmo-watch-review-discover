import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { runWave } from '../src/ai';
import { budgetStatus, windowChargedPico } from '../src/budget';
import { acquireLease } from '../src/db';
import worker from '../src/index';
import { runOnce } from '../src/run';
import { mentionRkey, postUri } from '../src/util';
import { availablePoints, reservePoints, tierCaps } from '../src/writes';
import { createDb } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, PUBLISHER, T0, baseEnv, clock, fakeNet } from './helpers';

const END = Date.parse('2026-12-31T23:00:00Z');
const cfg = { gatewayId: 'atmo-watch-reviews', monthlyLimitPico: 5e12, backfillLimitPico: 10e12, windowLimitPico: 15e12, maxCallsPerRun: 400, releaseUnused: true };
const tasks = Array.from({ length: 50 }, () => ({ model: 'clefFlash' as const, state: 'x' }));

async function leased() {
	const db = createDb();
	await acquireLease(db.d1, 'tok', END, 600_000);
	return db;
}

describe('waves', () => {
	it('limits concurrency, reserves before the first call and charges gross cost once', async () => {
		const { d1, fake } = await leased();
		let active = 0;
		let peak = 0;
		const ai = {
			run: async () => {
				if (peak === 0) {
					expect(fake.query('SELECT json_array_length(holds) AS n FROM in_flight WHERE settled = 0')).toEqual([{ n: 50 }]);
					expect((await budgetStatus(d1, END))?.attempts).toBe(50);
				}
				active++;
				peak = Math.max(peak, active);
				await new Promise((r) => setTimeout(r, 2));
				active--;
				return { answers: { review: { noul: 0.9 }, sentiment: { score: 3 } }, usage: { input_tokens: 300 } };
			}
		};
		const changes = () => fake.query<{ n: number }>('SELECT total_changes() AS n')[0].n;
		const before = changes();
		const r = await runWave(d1, ai, cfg, 'tok', tasks, END, 'live', 6);
		expect(peak).toBe(6);
		expect(r.results.every((x) => x.ok)).toBe(true);
		expect(changes() - before).toBe(8); // init + reserve + settle, independent of wave size
		expect((await budgetStatus(d1, END))!.reserved_pico).toBe(50 * 300 * 38_000);
		expect(await windowChargedPico(d1, END)).toBe(50 * 300 * 38_000);
	});

	it('a gateway cap costs one probe and releases only unlaunched holds', async () => {
		const { d1, fake } = await leased();
		let calls = 0;
		const ai = { run: async () => {
			calls++;
			throw new Error('429 Too Many Requests: spend limit');
		} };
		const r = await runWave(d1, ai, { ...cfg, releaseUnused: false }, 'tok', tasks, END, 'live', 6);
		expect(calls).toBe(1);
		expect(r.stop).toBe('gateway_cap');
		const holds = fake.query<{ hold_pico: number }>("SELECT json_extract(holds, '$[0]') AS hold_pico FROM in_flight");
		expect(holds).toHaveLength(1);
		expect(fake.query('SELECT failures, unlaunched FROM budget_month')).toEqual([{ failures: 1, unlaunched: 49 }]);
		expect(await budgetStatus(d1, END)).toMatchObject({ reserved_pico: holds[0].hold_pico, attempts: 1 });
		expect(await windowChargedPico(d1, END)).toBe(holds[0].hold_pico);
	});

	it('denied holds are never called and later tasks do not overspend', async () => {
		const { d1 } = await leased();
		const ai = new FakeAi();
		const r = await runWave(d1, ai, { ...cfg, monthlyLimitPico: 3 * 700_000_000 }, 'tok', tasks, END, 'live', 6);
		expect(ai.calls.length).toBeLessThan(20);
		expect(r.results.filter((x) => x.ok).length).toBe(ai.calls.length);
		expect((await budgetStatus(d1, END))!.reserved_pico).toBeLessThanOrEqual(3 * 700_000_000);
	});

	it('a failed settlement batch keeps every launched hold and trusts no result', async () => {
		const { d1, fake } = await leased();
		const ai = new FakeAi();
		fake.beforeStatement = (sql) => {
			if (sql.includes('UPDATE ai_day') && ai.calls.length === 5) throw new Error('D1 down');
		};
		const r = await runWave(d1, ai, cfg, 'tok', tasks.slice(0, 5), END, 'live', 6);
		expect(r.stop).toBe('db_error');
		expect(r.results.some((x) => x.ok)).toBe(false);
		const held = fake.query<{ n: number }>("SELECT sum(value) AS n FROM in_flight, json_each(holds) WHERE settled = 0")[0].n;
		expect((await budgetStatus(d1, END))!.reserved_pico).toBe(held);
		expect(await windowChargedPico(d1, END)).toBe(held);
	});
});

const limits = { hour: 4800, day: 34500 };

describe('PDS write points', () => {
	it('reserves per tier with headroom for live and deletes', async () => {
		const { d1 } = createDb();
		expect(tierCaps(limits, 'spoilers')).toEqual({ hour: 4200, day: 31500 });
		expect(await reservePoints(d1, limits, 'spoilers', 4200, T0)).toBe(true);
		expect(await reservePoints(d1, limits, 'spoilers', 3, T0)).toBe(false);
		expect(await reservePoints(d1, limits, 'live', 300, T0)).toBe(true);
		expect(await reservePoints(d1, limits, 'live', 300, T0)).toBe(false);
		expect(await reservePoints(d1, limits, 'delete', 300, T0)).toBe(true);
		expect(await reservePoints(d1, limits, 'delete', 1, T0)).toBe(false);
	});

	it('uses rolling windows, including old usage', async () => {
		const { d1, fake } = createDb();
		fake.sqlite.exec(`INSERT INTO write_points (minute, points) VALUES (${Math.floor(T0 / 60_000) - 30}, 4000)`);
		expect(await availablePoints(d1, limits, 'spoilers', T0)).toBe(200);
		expect(await reservePoints(d1, limits, 'spoilers', 200, T0)).toBe(true);
		expect(await availablePoints(d1, limits, 'spoilers', T0 + 61 * 60_000)).toBe(4200);
		for (let h = 1; h < 7; h++) expect(await reservePoints(d1, limits, 'spoilers', 4200, T0 + h * 61 * 60_000)).toBe(true);
		expect(await reservePoints(d1, limits, 'spoilers', 4200, T0 + 7 * 61 * 60_000)).toBe(false);
		expect(await availablePoints(d1, limits, 'spoilers', T0 + 7 * 61 * 60_000)).toBe(31500 - 7 * 4200);
	});
});

function decided(n: number, overrides: Partial<ReturnType<typeof fakeNet>['net']> = {}) {
	const { d1, fake } = createDb();
	const { fetch, net } = fakeNet(overrides);
	const env = baseEnv(d1, { PUBLISH_PER_RUN: '200' }); // old setting still caps live at 25
	for (let i = 0; i < n; i++) {
		const uri = postUri(AUTHOR, `r${i}`);
		const cid = `bafyrei${String(i).padStart(10, 'c')}`;
		fake.sqlite.prepare(
			`INSERT INTO posts (uri, did, rkey, cid, status, subject_created_at, event_ms, updated_at, tmdb_id, record_created_at)
			 VALUES (?, ?, ?, ?, 'publishing', '2026-12-18T00:00:00.000Z', 0, ?, 346648, '2026-12-18T01:00:00.000Z')`
		).run(uri, AUTHOR, `r${i}`, cid, i);
		net.posts.set(uri, { cid, did: AUTHOR });
	}
	return {
		d1, fake, net,
		main: (now = clock()) => runOnce(env, { jetstream: new FakeJetstream([]), ai: new FakeAi(), fetch, now, log: () => {} }),
		statuses: () => fake.query<{ status: string; write_state: string | null }>('SELECT status, write_state FROM posts')
	};
}

describe('applyWrites outcomes', () => {
	it('publishes in bounded batches with one session', async () => {
		const s = decided(30);
		await s.main();
		expect(s.net.pdsRecords.size).toBe(25);
		await s.main(clock(T0 + 120_000));
		expect(s.net.pdsRecords.size).toBe(30);
		expect(s.net.requests.filter((r) => r.includes('createSession'))).toHaveLength(1);
		expect(s.net.applyCalls).toBe(2);
	});

	it('a lost response is verified with getRecord and never sent twice', async () => {
		const s = decided(3, { putLoseResponse: 1 });
		await s.main();
		expect(s.statuses().every((x) => x.status === 'publishing' && x.write_state === 'sent')).toBe(true);
		await s.main(clock(T0 + 600_000));
		expect(s.net.applyCalls).toBe(1);
		expect(s.statuses().every((x) => x.status === 'published')).toBe(true);
		expect(s.fake.query<{ p: number }>('SELECT sum(points) AS p FROM write_points')[0].p).toBe(9);
	});

	it('a 429 backs off without retry storms and charges points once', async () => {
		const s = decided(3, { rateLimited: 1 });
		await s.main();
		expect(s.statuses().every((x) => x.write_state === 'clear')).toBe(true);
		await s.main(clock(T0 + 60_000));
		expect(s.net.applyCalls).toBe(1);
		await s.main(clock(T0 + 11 * 60_000));
		expect(s.net.applyCalls).toBe(2);
		expect(s.statuses().every((x) => x.status === 'published')).toBe(true);
	});

	it('a source deleted during the call is retracted, not marked published', async () => {
		const s = decided(1);
		s.fake.beforeStatement = (sql) => {
			if (s.net.applyCalls === 1 && sql.includes("SET status = 'published'")) {
				s.fake.sqlite.exec("UPDATE posts SET status = 'retract', write_state = NULL");
			}
		};
		expect((await s.main()).published).toBe(0);
		expect(s.statuses()).toHaveLength(0);
		expect(s.net.pdsRecords.size).toBe(0);
	});

	it('never overwrites or deletes someone else’s record on a key conflict', async () => {
		const s = decided(1);
		const key = `${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(postUri(AUTHOR, 'r0'))}`;
		const foreign = { $type: 'watch.atmo.movie.mention', subject: { uri: postUri(AUTHOR, 'other'), cid: 'bafyreix' } };
		s.net.pdsRecords.set(key, foreign);
		await s.main();
		await s.main(clock(T0 + 600_000));
		expect(s.net.pdsRecords.get(key)).toEqual(foreign);
		expect(s.fake.query('SELECT status, reason FROM posts')[0]).toEqual({ status: 'rejected', reason: 'rkey_conflict' });
		expect(s.net.requests.some((r) => r.includes('deleteRecord'))).toBe(false);
	});

	it('an existing matching record from the old version is adopted, not rewritten', async () => {
		const s = decided(1);
		const row = s.fake.query<{ uri: string; cid: string }>('SELECT uri, cid FROM posts')[0];
		s.fake.sqlite.exec('UPDATE posts SET attempts = 1');
		s.net.pdsRecords.set(`${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(row.uri)}`, {
			$type: 'watch.atmo.movie.mention', subject: { uri: row.uri, cid: row.cid }
		});
		await s.main();
		expect(s.net.applyCalls).toBe(0);
		expect(s.statuses()[0].status).toBe('published');
	});

	it('retractions can still reserve points when live creates cannot', async () => {
		const s = decided(2);
		s.fake.sqlite.exec(`INSERT INTO write_points (minute, points) VALUES (${Math.floor(T0 / 60_000)}, 4697)`);
		await s.main();
		expect(s.net.pdsRecords.size).toBe(1);
		s.fake.sqlite.exec("UPDATE posts SET status = 'retract' WHERE status = 'published'");
		expect((await s.main(clock(T0 + 90_000))).stopped).toBe('write_points_live');
		expect(s.net.pdsRecords.size).toBe(0);
	});
});

it('schedules one cron and ignores a retired trigger during rollout', async () => {
	for (const name of ['wrangler.jsonc', 'wrangler.smoke.jsonc']) {
		const raw = readFileSync(join(import.meta.dirname, '..', name), 'utf8');
		expect(JSON.parse(raw.replace(/^\s*\/\/.*$/gm, '')).triggers.crons).toEqual(['*/2 * * * *']);
	}
	const { d1 } = createDb();
	await worker.scheduled({ cron: '1-59/2 * * * *' } as ScheduledController, baseEnv(d1), {
		waitUntil() { throw new Error('unexpected run'); }
	} as unknown as ExecutionContext);
});
