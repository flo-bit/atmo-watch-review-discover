import { LIVE_MAX_MICRO_USD, PICO_PER_MICRO } from './config';
import { fence, requireOne } from './db';
import { daysInUtcMonth, utcDay, utcMonth } from './util';

/** Gross integer pico-USD per input token. Never assume a free allowance. */
export const MODELS = {
	clefFlash: { id: '@cf/cloudflare/clef-flash', picoPerToken: 38_000, contextTokens: 24_576, passes: 1 },
	// Hold three passes. usage.passes counts decode steps, not billed tokens.
	clairicFlash: { id: '@cf/cloudflare/clairic-flash', picoPerToken: 100_000, contextTokens: 65_536, passes: 3 }
} as const;

export type ModelKey = keyof typeof MODELS;

/** Assumptions, not guarantees: UTF-8 bytes + template allowance, context and internal retry bounds. */
export function worstCasePico(model: ModelKey, requestBytes: number): number {
	const m = MODELS[model];
	return m.passes * 3 * Math.min(m.contextTokens, requestBytes + 4096) * m.picoPerToken;
}

export function actualPico(model: ModelKey, inputTokens: number): number {
	return inputTokens * MODELS[model].picoPerToken;
}

export function pacedCapPico(monthlyLimitPico: number, nowMs: number): number {
	const limit = Math.min(monthlyLimitPico, LIVE_MAX_MICRO_USD * PICO_PER_MICRO);
	return Math.floor((limit * new Date(nowMs).getUTCDate()) / daysInUtcMonth(nowMs));
}

export const BACKFILL_BUCKET = 'backfill';
export type Pool = 'live' | typeof BACKFILL_BUCKET;
export interface BudgetLimits {
	pool: Pool;
	poolLimitPico: number;
	windowCapPico: number;
	leaseToken: string;
	nowMs: number;
}

export type Hold = { ok: true; id: string; slot: number; month: string; day: string; holdPico: number };
type Reservation = Hold | { ok: false; reason: 'budget' | 'db_error' };
export type WorkKey = { uri: string; cid: string };

/** Today and 30 preceding UTC days cover the gateway's sliding 30 days. */
function windowStartDay(nowMs: number): string {
	return utcDay(nowMs - 30 * 86_400_000);
}

/**
 * One conditional insert authorizes the whole wave. Try the entire sum first. Near
 * either cap, plan a smaller subset in memory (small calls after denials still fit),
 * then repeat BOTH checks atomically. A stale plan cannot authorize any spending.
 */
export async function reserveMany(
	db: D1Database,
	limits: BudgetLimits,
	requests: { model: ModelKey; holdPico: number }[],
	work?: WorkKey[]
): Promise<Reservation[]> {
	if (!requests.length) return [];
	const { pool, poolLimitPico, windowCapPico, leaseToken, nowMs } = limits;
	const month = pool === 'live' ? utcMonth(nowMs) : BACKFILL_BUCKET;
	const cap = pool === 'live' ? pacedCapPico(poolLimitPico, nowMs) : poolLimitPico;
	const day = utcDay(nowMs);
	const denied: Reservation[] = requests.map(() => ({ ok: false, reason: 'budget' }));
	try {
		if (requests.some(({ holdPico: h }) => !Number.isSafeInteger(h) || h <= 0)) throw new Error('invalid hold');
		const reserve = async (indices: number[]): Promise<Reservation[] | null> => {
			const holds = indices.map((i) => requests[i].holdPico);
			const total = holds.reduce((a, b) => a + b, 0);
			if (!Number.isSafeInteger(total)) throw new Error('invalid wave');
			const id = crypto.randomUUID();
			// Crash before the decision commit: count possible calls against the retry
			// limits. Never store input text or AI answers here.
			const keys = work ? indices.map((i) => ({ uri: work[i].uri, cid: work[i].cid })) : [];
			const stmts = [
				fence(db, leaseToken, nowMs),
				db.prepare('INSERT INTO budget_month (month) VALUES (?1) ON CONFLICT DO NOTHING').bind(month),
				db.prepare('INSERT INTO ai_day (day) VALUES (?1) ON CONFLICT DO NOTHING').bind(day),
				db.prepare(
					`INSERT INTO in_flight (month, day, id, holds, work)
					 SELECT ?1, ?2, ?3, ?5, ?6 FROM budget_month
					 WHERE month = ?1 AND disabled = 0 AND reserved_pico + ?4 <= ?7
					 AND (SELECT coalesce(sum(charged_pico), 0) FROM ai_day WHERE day >= ?8) + ?4 <= ?9 RETURNING id`
				).bind(month, day, id, total, JSON.stringify(holds), JSON.stringify(keys), cap, windowStartDay(nowMs), windowCapPico),
				db.prepare('UPDATE budget_month SET reserved_pico = reserved_pico + ?2, gross_holds = gross_holds + ?2, attempts = attempts + ?3 WHERE month = ?1 AND changes() = 1')
					.bind(month, total, holds.length),
				db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1 AND changes() = 1').bind(day, total)
			];
			const out = await db.batch<{ id: string }>(stmts);
			const row = out[3].results[0];
			if (!row) return null;
			if (out.slice(4).some((r) => r.meta.changes !== 1)) throw new Error('incomplete reservation');
			const result = [...denied];
			indices.forEach((i, slot) => result[i] = { ok: true, id: row.id, slot, month, day, holdPico: holds[slot] });
			return result;
		};
		const all = requests.map((_, i) => i);
		const full = await reserve(all);
		if (full) return full;
		if (requests.length === 1) return denied;
		const ledger = await budgetStatus(db, month);
		if (!ledger || ledger.disabled) return denied;
		let room = Math.min(cap - ledger.reserved_pico, windowCapPico - await windowChargedPico(db, nowMs));
		const subset = all.filter((i) => {
			if (requests[i].holdPico > room) return false;
			room -= requests[i].holdPico;
			return true;
		});
		return subset.length ? (await reserve(subset)) ?? denied : denied;
	} catch {
		return requests.map(() => ({ ok: false, reason: 'db_error' }));
	}
}

export interface Settlement {
	hold: Hold;
	cost: number | 'failed' | 'unlaunched';
}

/** Match the entire ordered hold vector, not just its sum. A missing, altered,
 * duplicate or already settled slot aborts the transaction before any refund. */
export async function settleMany(db: D1Database, results: Settlement[], releaseUnused: boolean): Promise<void> {
	if (!results.length) return;
	const { id, month, day } = results[0].hold;
	const holds: number[] = [];
	let delta = 0, overrun = 0, unlaunched = 0, failed = 0;
	for (const { hold, cost } of [...results].sort((a, b) => a.hold.slot - b.hold.slot)) {
		if (hold.id !== id || hold.month !== month || hold.day !== day || hold.slot !== holds.length) throw new Error('mixed or duplicate holds');
		holds.push(hold.holdPico);
		if (cost === 'unlaunched') {
			delta -= hold.holdPico;
			unlaunched++;
		} else if (cost === 'failed') {
			failed++;
		} else {
			if (!Number.isSafeInteger(cost) || cost <= 0) throw new Error('invalid reported cost');
			const diff = cost - hold.holdPico;
			if (diff > 0) overrun += diff;
			if (diff > 0 || releaseUnused) delta += diff;
		}
	}
	if (![delta, overrun].every(Number.isSafeInteger)) throw new Error('invalid wave cost');
	await db.batch([
		db.prepare(
			`UPDATE in_flight SET settled = 1 WHERE id = ?1 AND settled = 0 AND month = ?2 AND day = ?3 AND holds = ?4`
		).bind(id, month, day, JSON.stringify(holds)),
		requireOne(db),
		db.prepare(
			`UPDATE budget_month SET reserved_pico = reserved_pico + ?2, attempts = attempts - ?3,
			 overrun_pico = overrun_pico + ?4, disabled = CASE WHEN ?4 > 0 THEN 1 ELSE disabled END,
			 failures = failures + ?5, unlaunched = unlaunched + ?3 WHERE month = ?1`
		).bind(month, delta, unlaunched, overrun, failed),
		requireOne(db),
		db.prepare('UPDATE ai_day SET charged_pico = charged_pico + ?2 WHERE day = ?1').bind(day, delta),
		requireOne(db)
	]);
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
