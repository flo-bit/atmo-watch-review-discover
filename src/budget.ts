import { LIVE_MAX_MICRO_USD, PICO_PER_MICRO } from './config';
import { daysInUtcMonth, utcDay, utcMonth } from './util';

/**
 * Gross integer pico-USD per input token at published Workers AI rates (postpaid billing
 * through the gateway). Neither model bills output tokens. The daily free allowance is not
 * assumed: budgets count gross cost, so real charges can only be lower.
 */
export const MODELS = {
	clefFlash: {
		id: '@cf/cloudflare/clef-flash',
		picoPerToken: 38_000, // $0.038 / M input tokens
		contextTokens: 24_576,
		passes: 1
	},
	clairicFlash: {
		id: '@cf/cloudflare/clairic-flash',
		picoPerToken: 100_000, // $0.10 / M input tokens
		contextTokens: 65_536,
		// Expected: one pass for the title text field and one for review. Held as three.
		// usage.passes counts decode steps and is not a billing signal; observed responses
		// report 4 to 11 with normal input_tokens, so it is never compared with this.
		passes: 3
	}
} as const;

export type ModelKey = keyof typeof MODELS;

/**
 * ASSUMPTIONS, not documented provider guarantees:
 * - hidden prompt and schema tokens per pass stay below TEMPLATE_TOKENS,
 * - input tokens do not exceed request UTF-8 bytes plus that allowance,
 * - provider-internal retries bill at most RETRY_FACTOR times a pass,
 * - a pass never bills more than the model's context window.
 * Settlement checks each reported usage against the hold and disables AI for the month
 * when an assumption is observed to be wrong. That bounds damage to one attempt per
 * concurrent caller, not to zero.
 */
const TEMPLATE_TOKENS = 4096;
const RETRY_FACTOR = 3;

/** Hold for one attempt under the assumptions above. */
export function worstCasePico(model: ModelKey, requestBytes: number): number {
	const m = MODELS[model];
	const perPass = Math.min(m.contextTokens, requestBytes + TEMPLATE_TOKENS);
	return m.passes * RETRY_FACTOR * perPass * m.picoPerToken;
}

export function actualPico(model: ModelKey, inputTokens: number): number {
	return inputTokens * MODELS[model].picoPerToken;
}

/**
 * Cumulative pacing cap for the live pool: by the end of UTC day d of an n-day month, at
 * most d/n of the monthly limit may be reserved.
 */
export function pacedCapPico(monthlyLimitPico: number, nowMs: number): number {
	const limit = Math.min(monthlyLimitPico, LIVE_MAX_MICRO_USD * PICO_PER_MICRO);
	const day = new Date(nowMs).getUTCDate();
	return Math.floor((limit * day) / daysInUtcMonth(nowMs));
}

export type Pool = 'live' | 'backfill';
export const BACKFILL_BUCKET = 'backfill';

export interface BudgetLimits {
	pool: Pool;
	/** live: monthly limit; backfill: one-time total. */
	poolLimitPico: number;
	/** Gross cap for all pools over the last 31 UTC days (the gateway rule is a sliding 30 days). */
	windowCapPico: number;
}

export type Reservation =
	| { ok: true; id: number; month: string; day: string; holdPico: number }
	| { ok: false; reason: string };

const WINDOW_DAYS = 31;

/** True while `token` holds the main lease or any job lease. */
export const LEASE_HELD = (token: string, now: string) =>
	`(EXISTS (SELECT 1 FROM lease WHERE id = 1 AND token = ${token} AND expires_at > ${now})
	  OR EXISTS (SELECT 1 FROM job_lease WHERE token = ${token} AND expires_at > ${now}))`;

export function windowStartDay(nowMs: number): string {
	return utcDay(nowMs - (WINDOW_DAYS - 1) * 86_400_000);
}

/**
 * Atomically reserve the worst-case cost of one AI attempt before it is made, against its
 * pool (live month or one-time backfill) and the shared gross window. The attempt insert,
 * the pool update and the day update share one condition inside one transaction.
 * Any database error denies the attempt.
 */
export async function reserve(
	db: D1Database,
	opts: { model: ModelKey; holdPico: number; leaseToken: string; nowMs: number } & BudgetLimits
): Promise<Reservation> {
	const bucket = opts.pool === 'live' ? utcMonth(opts.nowMs) : BACKFILL_BUCKET;
	const day = utcDay(opts.nowMs);
	const cap = opts.pool === 'live' ? pacedCapPico(opts.poolLimitPico, opts.nowMs) : opts.poolLimitPico;
	if (!Number.isSafeInteger(opts.holdPico) || opts.holdPico <= 0) return { ok: false, reason: 'invalid_hold' };
	if (opts.holdPico > cap || opts.holdPico > opts.windowCapPico) return { ok: false, reason: 'budget' };
	const cond = `month = ?1 AND disabled = 0 AND reserved_pico + ?2 <= ?3
		AND ${LEASE_HELD('?4', '?5')}
		AND (SELECT coalesce(sum(charged_pico), 0) FROM ai_day WHERE day >= ?7) + ?2 <= ?8`;
	const args = [bucket, opts.holdPico, cap, opts.leaseToken, opts.nowMs, opts.model, windowStartDay(opts.nowMs), opts.windowCapPico, day];
	try {
		// changes() in each statement refers to the statement before it, so the updates only
		// apply when the attempt insert passed every condition.
		const [, , inserted, pool, dayRow] = await db.batch([
			db.prepare('INSERT INTO budget_month (month) VALUES (?1) ON CONFLICT (month) DO NOTHING').bind(bucket),
			db.prepare('INSERT INTO ai_day (day) VALUES (?1) ON CONFLICT (day) DO NOTHING').bind(day),
			db
				.prepare(
					`INSERT INTO ai_attempt (month, model, hold_pico, status, created_at, day)
					 SELECT ?1, ?6, ?2, 'reserved', ?5, ?9 FROM budget_month WHERE ${cond} RETURNING id`
				)
				.bind(...args),
			db
				.prepare('UPDATE budget_month SET reserved_pico = reserved_pico + ?2, attempts = attempts + 1 WHERE month = ?1 AND changes() = 1')
				.bind(bucket, opts.holdPico),
			db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1 AND changes() = 1').bind(day, opts.holdPico)
		]);
		const row = (inserted.results as { id: number }[])[0];
		if (row && (pool.meta.changes !== 1 || dayRow.meta.changes !== 1)) throw new Error('reservation incomplete');
		if (!row) return { ok: false, reason: 'budget' };
		return { ok: true, id: row.id, month: bucket, day, holdPico: opts.holdPico };
	} catch {
		return { ok: false, reason: 'db_error' };
	}
}

export type ReserveRequest = { model: ModelKey; holdPico: number; leaseToken: string; nowMs: number } & BudgetLimits;

/**
 * Reserve several attempts in one D1 batch (one query against the per-invocation limit).
 * Each attempt is checked and applied in order with the same atomic conditions as
 * `reserve`, so later ones see earlier holds. Returns one result per request.
 */
export async function reserveMany(db: D1Database, reqs: ReserveRequest[]): Promise<Reservation[]> {
	if (reqs.length === 0) return [];
	const stmts: D1PreparedStatement[] = [];
	const plans = reqs.map((opts) => {
		const bucket = opts.pool === 'live' ? utcMonth(opts.nowMs) : BACKFILL_BUCKET;
		const day = utcDay(opts.nowMs);
		const cap = opts.pool === 'live' ? pacedCapPico(opts.poolLimitPico, opts.nowMs) : opts.poolLimitPico;
		const valid = Number.isSafeInteger(opts.holdPico) && opts.holdPico > 0 && opts.holdPico <= cap && opts.holdPico <= opts.windowCapPico;
		return { opts, bucket, day, cap, valid };
	});
	for (const p of plans) {
		stmts.push(db.prepare('INSERT INTO budget_month (month) VALUES (?1) ON CONFLICT (month) DO NOTHING').bind(p.bucket));
		stmts.push(db.prepare('INSERT INTO ai_day (day) VALUES (?1) ON CONFLICT (day) DO NOTHING').bind(p.day));
	}
	const first = stmts.length;
	for (const p of plans) {
		const o = p.opts;
		const cond = `month = ?1 AND disabled = 0 AND reserved_pico + ?2 <= ?3 AND ?10 = 1
			AND ${LEASE_HELD('?4', '?5')}
			AND (SELECT coalesce(sum(charged_pico), 0) FROM ai_day WHERE day >= ?7) + ?2 <= ?8`;
		stmts.push(
			db
				.prepare(
					`INSERT INTO ai_attempt (month, model, hold_pico, status, created_at, day)
					 SELECT ?1, ?6, ?2, 'reserved', ?5, ?9 FROM budget_month WHERE ${cond} RETURNING id`
				)
				.bind(p.bucket, o.holdPico, p.cap, o.leaseToken, o.nowMs, o.model, windowStartDay(o.nowMs), o.windowCapPico, p.day, p.valid ? 1 : 0),
			db
				.prepare('UPDATE budget_month SET reserved_pico = reserved_pico + ?2, attempts = attempts + 1 WHERE month = ?1 AND changes() = 1')
				.bind(p.bucket, o.holdPico),
			db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1 AND changes() = 1').bind(p.day, o.holdPico)
		);
	}
	try {
		const out = await db.batch(stmts);
		return plans.map((p, i) => {
			const [ins, pool, dayRow] = out.slice(first + i * 3, first + i * 3 + 3);
			const row = (ins.results as { id: number }[])[0];
			if (!row) return { ok: false, reason: 'budget' };
			if (pool.meta.changes !== 1 || dayRow.meta.changes !== 1) throw new Error('reservation incomplete');
			return { ok: true, id: row.id, month: p.bucket, day: p.day, holdPico: p.opts.holdPico };
		});
	} catch {
		return reqs.map(() => ({ ok: false, reason: 'db_error' }));
	}
}

/**
 * Return holds for attempts that were reserved but provably never launched (no model call
 * was started). Only attempts still 'reserved' are released, once each, in one batch.
 */
export async function releaseUnlaunched(db: D1Database, rs: { id: number; month: string; day: string; holdPico: number }[]): Promise<void> {
	if (rs.length === 0) return;
	const stmts: D1PreparedStatement[] = [];
	for (const r of rs) {
		stmts.push(
			db.prepare("UPDATE ai_attempt SET status = 'settled', actual_pico = 0 WHERE id = ?1 AND status = 'reserved'").bind(r.id),
			db.prepare('UPDATE budget_month SET reserved_pico = reserved_pico - ?2, attempts = attempts - 1 WHERE month = ?1 AND changes() = 1').bind(r.month, r.holdPico),
			db.prepare('UPDATE ai_day SET charged_pico = charged_pico - ?2 WHERE day = ?1 AND changes() = 1').bind(r.day, r.holdPico)
		);
	}
	await db.batch(stmts);
}

/** Settlement statements for one attempt, for use inside a larger batch. */
export function settleStatements(
	db: D1Database,
	r: { id: number; month: string; day: string; holdPico: number },
	reportedPico: number,
	releaseUnused: boolean
): D1PreparedStatement[] {
	const actual = Math.ceil(reportedPico);
	if (!Number.isSafeInteger(actual) || actual <= 0) throw new Error('invalid reported cost');
	const over = actual > r.holdPico;
	const delta = over ? actual - r.holdPico : releaseUnused ? actual - r.holdPico : 0;
	return [
		db.prepare("UPDATE ai_attempt SET status = 'settled', actual_pico = ?2 WHERE id = ?1 AND status = 'reserved'").bind(r.id, actual),
		db
			.prepare(
				`UPDATE budget_month SET reserved_pico = reserved_pico + ?2,
				 overrun_pico = overrun_pico + ?3, disabled = CASE WHEN ?3 > 0 THEN 1 ELSE disabled END
				 WHERE month = ?1 AND changes() = 1`
			)
			.bind(r.month, delta, over ? delta : 0),
		db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1 AND changes() = 1').bind(r.day, delta)
	];
}

/**
 * Settle after a response with validated positive integer token usage: charge the reported
 * gross cost. The unused part of the hold is released only when allowed. If the reported
 * cost exceeds the hold, the overrun is charged and the pool is disabled. Throws on database
 * errors; the caller must then treat the full hold as spent.
 */
export async function settle(
	db: D1Database,
	r: { id: number; month: string; day: string; holdPico: number },
	reportedPico: number,
	releaseUnused: boolean
): Promise<void> {
	const actual = Math.ceil(reportedPico);
	if (!Number.isSafeInteger(actual) || actual <= 0) throw new Error('invalid reported cost');
	const over = actual > r.holdPico;
	// Positive delta charges an overrun; negative releases unused hold.
	const delta = over ? actual - r.holdPico : releaseUnused ? actual - r.holdPico : 0;
	const [settled, pool, day] = await db.batch([
		db.prepare("UPDATE ai_attempt SET status = 'settled', actual_pico = ?2 WHERE id = ?1 AND status = 'reserved'").bind(r.id, actual),
		db
			.prepare(
				`UPDATE budget_month SET reserved_pico = reserved_pico + ?2,
				 overrun_pico = overrun_pico + ?4, disabled = CASE WHEN ?4 > 0 THEN 1 ELSE disabled END
				 WHERE month = ?1 AND changes() = 1`
			)
			.bind(r.month, delta, r.id, over ? delta : 0),
		db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1 AND changes() = 1').bind(r.day, delta)
	]);
	if (settled.meta.changes !== 1 || pool.meta.changes !== 1 || day.meta.changes !== 1) {
		throw new Error('settlement did not apply');
	}
}

/** Failed or timed-out attempts keep their full hold: the provider may still have billed them. */
export async function markFailed(db: D1Database, id: number): Promise<void> {
	await db.prepare("UPDATE ai_attempt SET status = 'failed' WHERE id = ?1").bind(id).run();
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
