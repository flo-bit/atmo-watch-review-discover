import { describe, expect, it } from 'vitest';
import { MODELS, budgetStatus, pacedCapPico, reserveMany, settleMany, windowChargedPico, worstCasePico } from '../src/budget';
import { LIVE_MAX_MICRO_USD, PICO_PER_MICRO, parseConfig } from '../src/config';
import { acquireLease } from '../src/db';
import { createDb } from './d1';
import { FakeAi, T0, baseEnv, reserve, runClef, settle } from './helpers';

const LIMIT = 5_000_000 * PICO_PER_MICRO;
const END_OF_MONTH = Date.parse('2026-12-31T23:00:00Z');

async function leased() {
	const { d1, fake } = createDb();
	await acquireLease(d1, 'tok', END_OF_MONTH, 600_000);
	return { d1, fake };
}

describe('config', () => {
	it('never allows a limit above the hard ceiling', () => {
		const { d1 } = createDb();
		const cfg = parseConfig(baseEnv(d1, { AI_MONTHLY_LIMIT_MICRO_USD: String(LIVE_MAX_MICRO_USD + 1) }));
		expect(cfg.errors.some((e) => e.includes('AI_MONTHLY_LIMIT_MICRO_USD'))).toBe(true);
	});

	it('rejects other gateways and oversized window or spoiler budgets', () => {
		const { d1 } = createDb();
		expect(parseConfig(baseEnv(d1, { AI_GATEWAY_ID: 'other' })).errors.join()).toMatch(/atmo-watch-reviews/);
		expect(parseConfig(baseEnv(d1, { BACKFILL_LIMIT_MICRO_USD: '10000001' })).errors.length).toBeGreaterThan(0);
		expect(parseConfig(baseEnv(d1, { AI_WINDOW_LIMIT_MICRO_USD: '15000001' })).errors.length).toBeGreaterThan(0);
		expect(parseConfig(baseEnv(d1)).ai).toMatchObject({ backfillLimitPico: 0, windowLimitPico: 15e12 });
	});

	it('requires an explicit limit and gateway for AI modes', () => {
		const { d1 } = createDb();
		const cfg = parseConfig(baseEnv(d1, { AI_MONTHLY_LIMIT_MICRO_USD: undefined, AI_GATEWAY_ID: '' }));
		expect(cfg.errors.join()).toMatch(/AI_MONTHLY_LIMIT_MICRO_USD/);
		expect(cfg.errors.join()).toMatch(/AI_GATEWAY_ID/);
	});

	it('defaults to off with no AI and no publishing', () => {
		const { d1 } = createDb();
		const cfg = parseConfig({ DB: d1 });
		expect(cfg.mode).toBe('off');
		expect(cfg.errors).toEqual([]);
	});

	it('rejects unknown modes instead of guessing', () => {
		const { d1 } = createDb();
		expect(parseConfig(baseEnv(d1, { MODE: 'Live' })).errors.length).toBeGreaterThan(0);
	});
});

describe('budget', () => {
	it('holds the worst case, bounded by the context window', () => {
		const small = worstCasePico('clefFlash', 500);
		const huge = worstCasePico('clefFlash', 10_000_000);
		expect(Number.isSafeInteger(small)).toBe(true);
		expect(huge).toBe(MODELS.clefFlash.passes * 3 * MODELS.clefFlash.contextTokens * MODELS.clefFlash.picoPerToken);
		expect(worstCasePico('clairicFlash', 500)).toBeGreaterThan(small);
	});

	it('paces cumulatively by UTC day', () => {
		expect(pacedCapPico(LIMIT, Date.parse('2026-12-01T00:00:00Z'))).toBe(Math.floor(LIMIT / 31));
		expect(pacedCapPico(LIMIT, END_OF_MONTH)).toBe(LIMIT);
		expect(pacedCapPico(LIMIT * 10, END_OF_MONTH)).toBe(8_000_000 * PICO_PER_MICRO);
	});

	it('denies a reservation that would cross the limit and never exceeds it', async () => {
		const { d1 } = await leased();
		const limit = 1000;
		const ok = await reserve(d1, { model: 'clefFlash', holdPico: 600, pool: 'live', poolLimitPico: limit, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		expect(ok.ok).toBe(true);
		const denied = await reserve(d1, { model: 'clefFlash', holdPico: 401, pool: 'live', poolLimitPico: limit, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		expect(denied).toEqual({ ok: false, reason: 'budget' });
		const exact = await reserve(d1, { model: 'clefFlash', holdPico: 400, pool: 'live', poolLimitPico: limit, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		expect(exact.ok).toBe(true);
		const status = await budgetStatus(d1, END_OF_MONTH);
		expect(status?.reserved_pico).toBe(1000);
		expect(status?.attempts).toBe(2);
	});

	it('concurrent reservations cannot overspend', async () => {
		const { d1 } = await leased();
		const results = await Promise.all(
			Array.from({ length: 50 }, () =>
				reserve(d1, { model: 'clefFlash', holdPico: 100, pool: 'live', poolLimitPico: 1000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH })
			)
		);
		expect(results.filter((r) => r.ok).length).toBe(10);
		expect((await budgetStatus(d1, END_OF_MONTH))?.reserved_pico).toBe(1000);
	});

	it('requires the current lease', async () => {
		const { d1 } = await leased();
		const r = await reserve(d1, { model: 'clefFlash', holdPico: 1, pool: 'live', poolLimitPico: 1000, windowCapPico: 1e15, leaseToken: 'other', nowMs: END_OF_MONTH });
		expect(r.ok).toBe(false);
		const expired = await reserve(d1, { model: 'clefFlash', holdPico: 1, pool: 'live', poolLimitPico: 1000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH + 3600_000 });
		expect(expired.ok).toBe(false);
	});

	it('fails closed on database errors', async () => {
		const { d1, fake } = await leased();
		fake.beforeStatement = () => {
			throw new Error('D1_ERROR');
		};
		const r = await reserve(d1, { model: 'clefFlash', holdPico: 1, pool: 'live', poolLimitPico: 1000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		expect(r).toEqual({ ok: false, reason: 'db_error' });
	});

	it('a zero limit blocks every attempt', async () => {
		const { d1 } = await leased();
		const r = await reserve(d1, { model: 'clefFlash', holdPico: 1, pool: 'live', poolLimitPico: 0, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		expect(r.ok).toBe(false);
	});

	it('a new UTC month starts from zero', async () => {
		const { d1 } = createDb();
		await acquireLease(d1, 'tok', END_OF_MONTH, 10 * 86_400_000);
		await reserve(d1, { model: 'clefFlash', holdPico: 1000, pool: 'live', poolLimitPico: 1000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		const jan = Date.parse('2027-01-05T12:00:00Z');
		const r = await reserve(d1, { model: 'clefFlash', holdPico: 100, pool: 'live', poolLimitPico: 1000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: jan });
		expect(r.ok).toBe(true);
	});

	it('settles to the reported gross cost and disables the month on an overrun', async () => {
		const { d1 } = await leased();
		const r = await reserve(d1, { model: 'clefFlash', holdPico: 1000, pool: 'live', poolLimitPico: 10_000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		if (!r.ok) throw new Error('reserve');
		await settle(d1, r, 100, true);
		expect((await budgetStatus(d1, END_OF_MONTH))?.reserved_pico).toBe(100);
		const r2 = await reserve(d1, { model: 'clefFlash', holdPico: 1000, pool: 'live', poolLimitPico: 10_000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		if (!r2.ok) throw new Error('reserve');
		await settle(d1, r2, 1500, true);
		const s = await budgetStatus(d1, END_OF_MONTH);
		expect(s?.disabled).toBe(1);
		expect(s?.overrun_pico).toBe(500);
		const r3 = await reserve(d1, { model: 'clefFlash', holdPico: 1, pool: 'live', poolLimitPico: 10_000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		expect(r3.ok).toBe(false);
	});

	it('keeps the full hold when release is disabled', async () => {
		const { d1 } = await leased();
		const r = await reserve(d1, { model: 'clefFlash', holdPico: 1000, pool: 'live', poolLimitPico: 10_000, windowCapPico: 1e15, leaseToken: 'tok', nowMs: END_OF_MONTH });
		if (!r.ok) throw new Error('reserve');
		await settle(d1, r, 100, false);
		expect((await budgetStatus(d1, END_OF_MONTH))?.reserved_pico).toBe(1000);
	});
});

describe('wave accounting', () => {
	const opts = { leaseToken: 'tok', pool: 'live' as const, poolLimitPico: 10000, windowCapPico: 10000, nowMs: END_OF_MONTH };
	const request = (holdPico: number) => ({ model: 'clefFlash' as const, holdPico });

	it('keeps historical spend in both the one-time pool and rolling window', async () => {
		const { d1 } = await leased();
		const all = { ...opts, ...request(800), pool: 'backfill' as const, poolLimitPico: 1000 };
		expect((await reserve(d1, all)).ok).toBe(true);
		const rs = await reserveMany(d1, { ...opts, windowCapPico: 1000 }, [request(201), request(200)]);
		expect(rs.map((r) => r.ok)).toEqual([false, true]);
		expect(await windowChargedPico(d1, END_OF_MONTH)).toBe(1000);
		const nowMs = END_OF_MONTH + 40 * 86_400_000;
		await acquireLease(d1, 'later', nowMs, 600_000);
		expect(await windowChargedPico(d1, nowMs)).toBe(0);
		expect((await reserve(d1, { ...all, nowMs, leaseToken: 'later' })).ok).toBe(false);
	});

	it('settles mixed outcomes once, including a net refund with a gross overrun', async () => {
		const { d1, fake } = await leased();
		const holds = await reserveMany(d1, opts, [100, 200, 300, 400].map(request));
		const costs = [125, 25, 'failed', 'unlaunched'] as const;
		const outcomes = holds.map((hold, i) => {
			if (!hold.ok) throw new Error('reserve');
			return { hold, cost: costs[i] };
		});
		const changes = () => fake.query<{ n: number }>('SELECT total_changes() AS n')[0].n;
		const before = changes();
		await settleMany(d1, outcomes, true);
		expect(changes() - before).toBe(6); // four audit rows, one month, one day
		expect(await budgetStatus(d1, END_OF_MONTH)).toMatchObject({ reserved_pico: 450, attempts: 3, overrun_pico: 25, disabled: 1 });
		expect(await windowChargedPico(d1, END_OF_MONTH)).toBe(450);
		expect(fake.query('SELECT actual_pico, status FROM ai_attempt ORDER BY id')).toEqual([
			{ actual_pico: 125, status: 'settled' }, { actual_pico: 25, status: 'settled' },
			{ actual_pico: null, status: 'failed' }, { actual_pico: 0, status: 'settled' }
		]);
	});

	it('rolls back the entire wave on a duplicate, a mismatched hold or a missing day', async () => {
		const { d1, fake } = await leased();
		const [a, b] = await reserveMany(d1, opts, [request(100), request(200)]);
		if (!a.ok || !b.ok) throw new Error('reserve');
		const first = { hold: a, cost: 50 };
		await expect(settleMany(d1, [first, first], true)).rejects.toThrow();
		await expect(settleMany(d1, [first, { hold: { ...b, holdPico: 201 }, cost: 10 }], true)).rejects.toThrow();
		fake.sqlite.exec('DELETE FROM ai_day');
		await expect(settleMany(d1, [first, { hold: b, cost: 10 }], true)).rejects.toThrow();
		expect(await budgetStatus(d1, END_OF_MONTH)).toMatchObject({ reserved_pico: 300, attempts: 2 });
		expect(fake.query("SELECT id FROM ai_attempt WHERE status = 'reserved'")).toHaveLength(2);
	});
});

describe('guarded AI calls', () => {
	const cfg = { gatewayId: 'gw', monthlyLimitPico: LIMIT, backfillLimitPico: 0, windowLimitPico: 15e12, maxCallsPerRun: 10, releaseUnused: true };

	it('reserves before calling and keeps the full hold when the call fails or times out', async () => {
		const { d1, fake } = await leased();
		const ai = new FakeAi({ throwOn: 'clef' });
		const res = await runClef(d1, ai, cfg, 'tok', 'state', END_OF_MONTH);
		expect(res).toEqual({ ok: false, reason: 'error' });
		expect(ai.calls.length).toBe(1);
		const [att] = fake.query<{ status: string; hold_pico: number }>('SELECT status, hold_pico FROM ai_attempt');
		expect(att.status).toBe('failed');
		expect((await budgetStatus(d1, END_OF_MONTH))?.reserved_pico).toBe(att.hold_pico);
	});

	it('never calls the model when the reservation is denied', async () => {
		const { d1 } = await leased();
		const ai = new FakeAi();
		const res = await runClef(d1, ai, { ...cfg, monthlyLimitPico: 10 }, 'tok', 'state', END_OF_MONTH);
		expect(res).toEqual({ ok: false, reason: 'budget' });
		expect(ai.calls.length).toBe(0);
	});

	it('disables gateway retries and caching', async () => {
		const { d1 } = await leased();
		const ai = new FakeAi();
		await runClef(d1, ai, cfg, 'tok', 'state', END_OF_MONTH);
		const gw = ai.calls[0].options.gateway as Record<string, unknown>;
		expect(gw.id).toBe('gw');
		expect(gw.retries).toEqual({ maxAttempts: 1 });
		expect(gw.skipCache).toBe(true);
	});

	it('a response without usage keeps the full hold', async () => {
		const { d1, fake } = await leased();
		const ai = { run: async () => ({ answers: {} }) };
		const res = await runClef(d1, ai, cfg, 'tok', 'state', END_OF_MONTH);
		expect(res.ok).toBe(false);
		const [att] = fake.query<{ status: string }>('SELECT status FROM ai_attempt');
		expect(att.status).toBe('failed');
	});

	it('stops at the ceiling under a flood of calls', async () => {
		const { d1 } = await leased();
		const ai = new FakeAi();
		const hold = worstCasePico('clefFlash', 2000);
		const small = { ...cfg, monthlyLimitPico: hold * 3, releaseUnused: false };
		const results = await Promise.all(Array.from({ length: 20 }, () => runClef(d1, ai, small, 'tok', 'state', END_OF_MONTH)));
		expect(results.filter((r) => r.ok).length).toBeLessThanOrEqual(3);
		expect(ai.calls.length).toBeLessThanOrEqual(3);
		expect((await budgetStatus(d1, END_OF_MONTH))!.reserved_pico).toBeLessThanOrEqual(hold * 3);
	});
});

it('T0 is mid-month so pacing tests elsewhere have headroom', () => {
	expect(new Date(T0).getUTCDate()).toBe(18);
});
