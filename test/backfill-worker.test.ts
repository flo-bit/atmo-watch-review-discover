import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, describe, expect, it } from 'vitest';
import { runClef } from '../src/ai';
import { BACKFILL_BUCKET, budgetStatus, reserve, windowChargedPico } from '../src/budget';
import { parseConfig } from '../src/config';
import { acquireLease } from '../src/db';
import { collectAll, openStore } from '../src/backfill/collect';
import { exportImportSql } from '../src/backfill/export';
import { runBackfillAi, runOnce } from '../src/run';
import { postUri } from '../src/util';
import { createDb } from './d1';
import { buildRepoCar, post } from './fixtures';
import { FakeAi, FakeJetstream, PUBLISHER, T0, baseEnv, clock, fakeNet } from './helpers';

const A = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaab';
const B = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaac';
const UA = 'atmo-watch-review-backfill/0.1 (contact: @atmo.watch)';
const dir = mkdtempSync(join(tmpdir(), 'rd-bf-'));
afterAll(() => rmSync(dir, { recursive: true, force: true }));

/** Collect two critics from fixture CARs, export SQL, apply it to a fresh Worker D1. */
async function imported(perCritic = 3, extraEnv: Record<string, string | undefined> = {}) {
	const store = openStore(':memory:');
	const cars: Record<string, Uint8Array> = {};
	for (const did of [A, B]) {
		cars[did] = await buildRepoCar(
			did,
			Array.from({ length: perCritic }, (_, i) =>
				post(`3k2aaaaaaa${String.fromCharCode(97 + i)}2`, `Watched Paddington 2 again, loved this film (${i})`, {
					createdAt: new Date(Date.UTC(2024, 0, 1 + i)).toISOString()
				})
			)
		);
	}
	const f = (async (u: RequestInfo | URL) => {
		const did = new URL(String(u)).searchParams.get('did')!;
		return new Response(cars[did], { headers: { 'content-type': 'application/vnd.ipld.car' } });
	}) as typeof fetch;
	await collectAll(store, [A, B], { userAgent: UA, fetch: f, sleep: async () => {}, log: () => {} });
	const file = join(dir, `import-${Math.random()}.sql`);
	const n = exportImportSql(store, file, { nowMs: T0 });
	const { d1, fake } = createDb();
	fake.sqlite.exec(readFileSync(file, 'utf8'));
	const ai = new FakeAi();
	const { fetch, net } = fakeNet();
	const env = baseEnv(d1, { BACKFILL_LIMIT_MICRO_USD: '10000000', ...extraEnv });
	const js = new FakeJetstream([]);
	const run = (now = clock()) => runOnce(env, { jetstream: js, ai, fetch, now, log: () => {} });
	/** One odd-minute backfill AI job, then one main run (publishing), like production. */
	const cycle = async (now = clock()) => {
		const bf = await runBackfillAi(env, { ai, fetch, now, log: () => {} });
		const main = await runOnce(env, { jetstream: js, ai, fetch, now, log: () => {} });
		return { bf, main };
	};
	return { store, file, n, d1, fake, ai, net, env, run, cycle };
}

const rows = (fake: ReturnType<typeof createDb>['fake']) =>
	fake.query<{ uri: string; status: string; source: string; bf_rank: number; did: string }>(
		'SELECT uri, status, source, bf_rank, did FROM posts ORDER BY bf_rank, did'
	);

describe('export and import', () => {
	it('imports candidates as pending backfill rows with fair newest-first ranks', async () => {
		const { n, fake } = await imported();
		expect(n).toBe(6);
		const r = rows(fake);
		expect(r.every((x) => x.source === 'backfill' && x.status === 'pending')).toBe(true);
		// Rank 1 for each critic is their newest post.
		expect(r.slice(0, 2).map((x) => x.did).sort()).toEqual([A, B]);
		expect(r[0].uri.endsWith('3k2aaaaaaac2')).toBe(true);
	});

	it('re-importing the same file or a refreshed export never duplicates or resets rows', async () => {
		const { file, fake, store } = await imported();
		fake.sqlite.exec("UPDATE posts SET status = 'published' WHERE bf_rank = 1");
		fake.sqlite.exec(readFileSync(file, 'utf8'));
		expect(rows(fake).length).toBe(6);
		expect(rows(fake).filter((x) => x.status === 'published').length).toBe(2);
		// Nothing left to export locally.
		expect(exportImportSql(store, join(dir, 'empty.sql'))).toBe(0);
	});

	it('never overwrites a post the live service already tracks', async () => {
		const { file } = await imported();
		const { d1, fake } = createDb();
		const uri = postUri(A, '3k2aaaaaaac2');
		fake.sqlite.exec(
			`INSERT INTO posts (uri, did, rkey, cid, status, subject_created_at, event_ms, updated_at) VALUES ('${uri}', '${A}', '3k2aaaaaaac2', 'c', 'published', '2024-03-01T00:00:00Z', 0, 0)`
		);
		fake.sqlite.exec(readFileSync(file, 'utf8'));
		expect(fake.query<{ source: string }>('SELECT source FROM posts WHERE uri = ?', uri)[0].source).toBe('live');
		void d1;
	});

	it('escapes quotes in text', async () => {
		const store = openStore(':memory:');
		store
			.prepare("INSERT INTO candidates (uri, did, rkey, cid, text, subject_created_at) VALUES (?, ?, ?, ?, ?, ?)")
			.run(postUri(A, 'x'), A, 'x', 'c', "it's '); DROP TABLE posts; --", '2024-01-01T00:00:00Z');
		const file = join(dir, 'q.sql');
		exportImportSql(store, file);
		const { fake } = createDb();
		fake.sqlite.exec(readFileSync(file, 'utf8'));
		expect(fake.query<{ text: string }>('SELECT text FROM posts')[0].text).toBe("it's '); DROP TABLE posts; --");
	});
});

describe('worker processing of backfill rows', () => {
	it('does nothing with backfill rows while the one-time pool is zero (default)', async () => {
		const s = await imported(3, { BACKFILL_LIMIT_MICRO_USD: undefined });
		await s.cycle();
		expect(s.ai.calls.length).toBe(0);
		expect(rows(s.fake).every((x) => x.status === 'pending')).toBe(true);
	});

	it('processes in fair rank order and charges the backfill pool, not the live month', async () => {
		const s = await imported(3, { BACKFILL_CANDIDATES_PER_RUN: '2', MODE: 'dry-run', PUBLISHER_DID: undefined, OPTOUT_SUBJECT_DID: PUBLISHER, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined });
		await s.cycle();
		const done = rows(s.fake).filter((x) => x.status !== 'pending');
		expect(done.map((x) => x.bf_rank)).toEqual([1, 1]);
		expect((await budgetStatus(s.d1, BACKFILL_BUCKET))!.reserved_pico).toBeGreaterThan(0);
		expect(await budgetStatus(s.d1, T0)).toBeNull();
	});

	it('historical rows never expire by age', async () => {
		const s = await imported(3, { BACKFILL_LIMIT_MICRO_USD: '0' });
		await s.cycle(clock(T0 + 30 * 86_400_000));
		expect(rows(s.fake).length).toBe(6);
	});

	it('publishes at a bounded pace with one session and the normal record shape', async () => {
		const s = await imported(12, { BACKFILL_CANDIDATES_PER_RUN: '50', AI_MAX_CALLS_PER_RUN: '100', BACKFILL_PUBLISH_PER_RUN: '10' });
		for (const r of rows(s.fake)) s.net.posts.set(r.uri, { cid: s.fake.query<{ cid: string }>('SELECT cid FROM posts WHERE uri = ?', r.uri)[0].cid, did: r.did });
		await s.cycle();
		expect(s.net.pdsRecords.size).toBe(10);
		const rec = [...s.net.pdsRecords.values()][0] as Record<string, unknown>;
		expect(rec).toMatchObject({ $type: 'watch.atmo.movie.mention', tmdbId: 346648 });
		expect(String(rec.subjectCreatedAt)).toMatch(/^2024-/);
		await s.cycle(clock(T0 + 120_000));
		expect(s.net.pdsRecords.size).toBe(20);
		expect(s.net.requests.filter((x) => x.includes('createSession')).length).toBe(1);
		// One applyWrites call per run, not one write per record.
		expect(s.net.applyCalls).toBe(2);
	});

	it('a dry-run decision is published later without new AI calls', async () => {
		const s = await imported(1, { MODE: 'dry-run', PUBLISHER_DID: undefined, OPTOUT_SUBJECT_DID: PUBLISHER, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined });
		await s.cycle();
		const calls = s.ai.calls.length;
		expect(rows(s.fake).every((x) => x.status === 'dry_run')).toBe(true);
		Object.assign(s.env, { MODE: 'live', PUBLISHER_DID: PUBLISHER, PUBLISHER_PDS_URL: 'https://pds.example.com', PUBLISHER_APP_PASSWORD: 'x' });
		for (const r of rows(s.fake)) s.net.posts.set(r.uri, { cid: s.fake.query<{ cid: string }>('SELECT cid FROM posts WHERE uri = ?', r.uri)[0].cid, did: r.did });
		await s.cycle(clock(T0 + 7 * 3600_000));
		expect(s.ai.calls.length).toBe(calls);
		expect(s.net.pdsRecords.size).toBe(2);
	});

	it('does not publish a historical post whose CID changed or that is gone', async () => {
		const s = await imported(1);
		s.net.posts.set(rows(s.fake)[0].uri, { cid: 'bafyreiother', did: A });
		await s.cycle();
		expect(s.net.pdsRecords.size).toBe(0);
	});
});

describe('budgets and gateway', () => {
	const END = Date.parse('2026-12-31T23:00:00Z');
	async function leased() {
		const db = createDb();
		await acquireLease(db.d1, 'tok', END, 600_000);
		return db;
	}

	it('the backfill pool is one-time and persists across months', async () => {
		const { d1 } = await leased();
		const opts = { model: 'clefFlash' as const, leaseToken: 'tok', pool: 'backfill' as const, poolLimitPico: 1000, windowCapPico: 1e15 };
		expect((await reserve(d1, { ...opts, holdPico: 800, nowMs: END })).ok).toBe(true);
		await acquireLease(d1, 'tok2', END + 40 * 86_400_000, 600_000);
		const later = await reserve(d1, { ...opts, leaseToken: 'tok2', holdPico: 300, nowMs: END + 40 * 86_400_000 });
		expect(later).toEqual({ ok: false, reason: 'budget' });
	});

	it('the shared window caps live and backfill together', async () => {
		const { d1 } = await leased();
		const base = { model: 'clefFlash' as const, leaseToken: 'tok', nowMs: END, windowCapPico: 1000 };
		expect((await reserve(d1, { ...base, pool: 'live', poolLimitPico: 1e15, holdPico: 700 })).ok).toBe(true);
		expect((await reserve(d1, { ...base, pool: 'backfill', poolLimitPico: 1e15, holdPico: 400 })).ok).toBe(false);
		expect((await reserve(d1, { ...base, pool: 'backfill', poolLimitPico: 1e15, holdPico: 300 })).ok).toBe(true);
		expect(await windowChargedPico(d1, END)).toBe(1000);
	});

	it('backfill only gets the window left after a full live month', async () => {
		const { d1 } = await leased();
		const cfg = { gatewayId: 'atmo-watch-reviews', monthlyLimitPico: 5e12, backfillLimitPico: 10e12, windowLimitPico: 15e12, maxCallsPerRun: 10, releaseUnused: true };
		d1; // window used by a previous live month
		await (d1 as unknown as { prepare: (s: string) => { run: () => Promise<unknown> } })
			.prepare(`INSERT INTO ai_day (day, charged_pico) VALUES ('2026-12-20', ${10e12 - 1000})`)
			.run();
		const res = await runClef(d1, new FakeAi(), cfg, 'tok', 'state', END, 'backfill');
		expect(res).toEqual({ ok: false, reason: 'budget' });
		expect((await runClef(d1, new FakeAi(), cfg, 'tok', 'state', END, 'live')).ok).toBe(true);
	});

	it('settles at gross reported cost without padding', async () => {
		const { d1, fake } = await leased();
		const cfg = { gatewayId: 'atmo-watch-reviews', monthlyLimitPico: 5e12, backfillLimitPico: 0, windowLimitPico: 15e12, maxCallsPerRun: 10, releaseUnused: true };
		await runClef(d1, new FakeAi({ inputTokens: 1000 }), cfg, 'tok', 'state', END);
		expect((await budgetStatus(d1, END))!.reserved_pico).toBe(1000 * 38_000);
		expect(await windowChargedPico(d1, END)).toBe(1000 * 38_000);
		void fake;
	});

	it('a gateway cap error stops all AI work for the run', async () => {
		const s = await imported(3);
		s.ai.run = async () => {
			throw new Error('AiError: 429 Too Many Requests: spend limit reached');
		};
		const { bf } = await s.cycle();
		expect(bf.ai).toMatchObject({ bf_clef_gateway_cap: 1 });
	});

	it('only the configured gateway is accepted, and limits cannot be raised', () => {
		const { d1 } = createDb();
		expect(parseConfig(baseEnv(d1, { AI_GATEWAY_ID: 'other' })).errors.join()).toMatch(/atmo-watch-reviews/);
		expect(parseConfig(baseEnv(d1, { AI_MONTHLY_LIMIT_MICRO_USD: '8000001' })).errors.length).toBeGreaterThan(0);
		expect(parseConfig(baseEnv(d1, { BACKFILL_LIMIT_MICRO_USD: '10000001' })).errors.length).toBeGreaterThan(0);
		expect(parseConfig(baseEnv(d1, { AI_WINDOW_LIMIT_MICRO_USD: '15000001' })).errors.length).toBeGreaterThan(0);
		expect(parseConfig(baseEnv(d1)).ai).toMatchObject({ backfillLimitPico: 0, windowLimitPico: 15e12 });
	});
});
