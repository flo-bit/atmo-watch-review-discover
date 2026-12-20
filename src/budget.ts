import { LIVE_MAX_MICRO_USD, PICO_PER_MICRO } from './config';
import { daysInUtcMonth, utcDay, utcMonth } from './util';

/** Gross integer pico-USD per input token. Never assume a free allowance. */
export const MODELS = {
	clefFlash: {
		id: '@cf/cloudflare/clef-flash',
		picoPerToken: 38_000,
		contextTokens: 24_576,
		passes: 1
	},
	clairicFlash: {
		id: '@cf/cloudflare/clairic-flash',
		picoPerToken: 100_000,
		contextTokens: 65_536,
		// Hold three passes. usage.passes counts decode steps, not billed tokens.
		passes: 3
	}
} as const;

export type ModelKey = keyof typeof MODELS;

/**
 * Assumptions, not provider guarantees: input tokens <= UTF-8 bytes + template allowance,
 * no pass bills more than its context, and at most RETRY_FACTOR internal attempts.
 * A reported overrun disables the pool on settlement, not while calls are in flight.
 */
const TEMPLATE_TOKENS = 4096;
const RETRY_FACTOR = 3;

export function worstCasePico(model: ModelKey, requestBytes: number): number {
	const m = MODELS[model];
	const perPass = Math.min(m.contextTokens, requestBytes + TEMPLATE_TOKENS);
	return m.passes * RETRY_FACTOR * perPass * m.picoPerToken;
}

export function actualPico(model: ModelKey, inputTokens: number): number {
	return inputTokens * MODELS[model].picoPerToken;
}

/** By the end of UTC day d of an n-day month, allow at most d/n of the limit. */
export function pacedCapPico(monthlyLimitPico: number, nowMs: number): number {
	const limit = Math.min(monthlyLimitPico, LIVE_MAX_MICRO_USD * PICO_PER_MICRO);
	const day = new Date(nowMs).getUTCDate();
	return Math.floor((limit * day) / daysInUtcMonth(nowMs));
}

// Only spoiler fallback uses the remaining historical pool. Never reset that ledger.
export const BACKFILL_BUCKET = 'backfill';
export type Pool = 'live' | typeof BACKFILL_BUCKET;
export interface BudgetLimits {
	pool: Pool;
	poolLimitPico: number;
	windowCapPico: number;
	leaseToken: string;
	nowMs: number;
}

export type Hold = { ok: true; id: number; month: string; day: string; holdPico: number };
type Reservation = Hold | { ok: false; reason: 'budget' | 'db_error' };

/** Today and 30 preceding UTC days cover the gateway's sliding 30 days. */
function windowStartDay(nowMs: number): string {
	return utcDay(nowMs - 30 * 86_400_000);
}

/**
 * One batch per wave. Initialize each ledger just once, then check each hold in order:
 * a small call may still fit after a larger one is denied. Only an inserted attempt
 * charges the pool and day. Any database error denies the entire wave.
 */
export async function reserveMany(
	db: D1Database,
	limits: BudgetLimits,
	requests: { model: ModelKey; holdPico: number }[]
): Promise<Reservation[]> {
	if (!requests.length) return [];
	const { pool, poolLimitPico, windowCapPico, leaseToken, nowMs } = limits;
	const month = pool === 'live' ? utcMonth(nowMs) : BACKFILL_BUCKET;
	const cap = pool === 'live' ? pacedCapPico(poolLimitPico, nowMs) : poolLimitPico;
	const day = utcDay(nowMs);
	const start = windowStartDay(nowMs);
	try {
		const stmts = [
			db.prepare('INSERT INTO budget_month (month) VALUES (?1) ON CONFLICT (month) DO NOTHING').bind(month),
			db.prepare('INSERT INTO ai_day (day) VALUES (?1) ON CONFLICT (day) DO NOTHING').bind(day)
		];
		for (const { model, holdPico } of requests) {
			if (!Number.isSafeInteger(holdPico) || holdPico <= 0) throw new Error('invalid hold');
			stmts.push(
				db.prepare(
					`INSERT INTO ai_attempt (month, model, hold_pico, status, created_at, day)
					 SELECT ?1, ?6, ?2, 'reserved', ?5, ?9 FROM budget_month
					 WHERE month = ?1 AND disabled = 0 AND reserved_pico + ?2 <= ?3
					 AND EXISTS (SELECT 1 FROM lease WHERE id = 1 AND token = ?4 AND expires_at > ?5)
					 AND (SELECT coalesce(sum(charged_pico), 0) FROM ai_day WHERE day >= ?7) + ?2 <= ?8
					 RETURNING id`
				).bind(month, holdPico, cap, leaseToken, nowMs, model, start, windowCapPico, day),
				db.prepare('UPDATE budget_month SET reserved_pico = reserved_pico + ?2, attempts = attempts + 1 WHERE month = ?1 AND changes() = 1')
					.bind(month, holdPico),
				db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1 AND changes() = 1').bind(day, holdPico)
			);
		}
		const [, , ...out] = await db.batch(stmts);
		return requests.map(({ holdPico }, i) => {
			const [ins, poolRow, dayRow] = out.slice(i * 3, i * 3 + 3);
			const row = (ins.results as { id: number }[])[0];
			if (!row) return { ok: false, reason: 'budget' };
			if (poolRow.meta.changes !== 1 || dayRow.meta.changes !== 1) throw new Error('reservation incomplete');
			return { ok: true, id: row.id, month, day, holdPico };
		});
	} catch {
		return requests.map(() => ({ ok: false, reason: 'db_error' }));
	}
}

/** Only provably unlaunched calls get a zero-cost settlement. Failures keep the full hold. */
export interface Settlement {
	hold: Hold;
	cost: number | 'failed' | 'unlaunched';
}

/**
 * Keep per-attempt audit rows but update the two shared ledgers once per wave. The
 * CHECK on fence aborts the transaction if ANY hold has already been used, is missing
 * or doesn't match. A successful check inserts no rows. Deltas use the reservation
 * day and pool even across midnight. Track overruns separately from net refunds.
 */
export async function settleMany(db: D1Database, results: Settlement[], releaseUnused: boolean): Promise<void> {
	if (!results.length) return;
	const { month, day } = results[0].hold;
	const stmts: D1PreparedStatement[] = [];
	const requireOne = () => db.prepare('INSERT INTO fence (ok) SELECT 0 WHERE changes() != 1');
	let delta = 0;
	let overrun = 0;
	let unlaunched = 0;
	for (const { hold, cost } of results) {
		if (hold.month !== month || hold.day !== day) throw new Error('mixed settlement ledgers');
		const actual = cost === 'unlaunched' ? 0 : cost === 'failed' ? null : cost;
		if (cost === 'unlaunched') {
			delta -= hold.holdPico;
			unlaunched++;
		} else if (typeof cost === 'number') {
			if (!Number.isSafeInteger(cost) || cost <= 0) throw new Error('invalid reported cost');
			const diff = cost - hold.holdPico;
			if (diff > 0) overrun += diff;
			if (diff > 0 || releaseUnused) delta += diff;
		}
		stmts.push(
			db.prepare(
				`UPDATE ai_attempt SET status = ?2, actual_pico = ?3
				 WHERE id = ?1 AND status = 'reserved' AND month = ?4 AND day = ?5 AND hold_pico = ?6`
			).bind(hold.id, actual === null ? 'failed' : 'settled', actual, month, day, hold.holdPico),
			requireOne()
		);
	}
	if (!Number.isSafeInteger(delta) || !Number.isSafeInteger(overrun)) throw new Error('invalid wave cost');
	if (delta || overrun || unlaunched) {
		stmts.push(
			db.prepare(
				`UPDATE budget_month SET reserved_pico = reserved_pico + ?2, attempts = attempts - ?3,
				 overrun_pico = overrun_pico + ?4, disabled = CASE WHEN ?4 > 0 THEN 1 ELSE disabled END WHERE month = ?1`
			).bind(month, delta, unlaunched, overrun),
			requireOne()
		);
	}
	if (delta) {
		stmts.push(db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1').bind(day, delta), requireOne());
	}
	await db.batch(stmts);
}

export async function budgetStatus(db: D1Database, bucket: number | string) {
	const key = typeof bucket === 'number' ? utcMonth(bucket) : bucket;
	return db
		.prepare('SELECT month, reserved_pico, overrun_pico, attempts, disabled FROM budget_month WHERE month = ?1')
		.bind(key)
		.first<{ month: string; reserved_pico: number; overrun_pico: number; attempts: number; disabled: number }>();
}

export async function windowChargedPico(db: D1Database, nowMs: number): Promise<number> {
	const row = await db
		.prepare('SELECT coalesce(sum(charged_pico), 0) AS n FROM ai_day WHERE day >= ?1')
		.bind(windowStartDay(nowMs))
		.first<{ n: number }>();
	return row?.n ?? 0;
}
