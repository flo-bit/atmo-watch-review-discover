/**
 * Persistent PDS write rate-limit accounting.
 *
 * The PDS limits repo writes per account with points: 5,000 per hour and 35,000 per day.
 * applyWrites costs 3 per create and 1 per delete, deleteRecord 1, and putRecord 2.
 * Points are reserved here before every call, including retries, in per-minute buckets,
 * and are never given back: a call whose outcome is unknown may have been counted.
 * The sums are over rolling 61- and 1441-minute windows, a little wider than the PDS's.
 */

export const POINTS_CREATE = 3;
export const POINTS_DELETE = 1;
export const POINTS_UPDATE = 2;

export type WriteTier = 'delete' | 'live' | 'spoilers';

export interface WriteLimits {
	hour: number;
	day: number;
}

/** Headroom kept free for higher tiers: deletes may use everything, spoiler updates the least. */
export function tierCaps(limits: WriteLimits, tier: WriteTier): WriteLimits {
	if (tier === 'delete') return limits;
	if (tier === 'live') return { hour: limits.hour - 100, day: limits.day - 500 };
	return { hour: limits.hour - 600, day: limits.day - 3000 };
}

const minuteOf = (ms: number) => Math.floor(ms / 60_000);

/** Points still usable now for `tier`. */
export async function availablePoints(db: D1Database, limits: WriteLimits, tier: WriteTier, nowMs: number): Promise<number> {
	const m = minuteOf(nowMs);
	const row = await db
		.prepare(
			`SELECT coalesce(sum(CASE WHEN minute > ?1 - 61 THEN points END), 0) AS hour,
			        coalesce(sum(points), 0) AS day
			 FROM write_points WHERE minute > ?1 - 1441`
		)
		.bind(m)
		.first<{ hour: number; day: number }>();
	const caps = tierCaps(limits, tier);
	return Math.max(0, Math.min(caps.hour - (row?.hour ?? 0), caps.day - (row?.day ?? 0)));
}

/**
 * Atomically reserve `points` for `tier` if both rolling windows stay under the tier caps.
 * Returns the statement so callers can put it in the same batch as the row updates it
 * guards (then check `meta.changes === 1`).
 */
export function reservePointsStatement(db: D1Database, limits: WriteLimits, tier: WriteTier, points: number, nowMs: number): D1PreparedStatement {
	const caps = tierCaps(limits, tier);
	return db
		.prepare(
			`INSERT INTO write_points (minute, points)
			 SELECT ?1, ?2 WHERE
			   (SELECT coalesce(sum(points), 0) FROM write_points WHERE minute > ?1 - 61) + ?2 <= ?3
			   AND (SELECT coalesce(sum(points), 0) FROM write_points WHERE minute > ?1 - 1441) + ?2 <= ?4
			 ON CONFLICT (minute) DO UPDATE SET points = points + excluded.points`
		)
		.bind(minuteOf(nowMs), points, caps.hour, caps.day);
}

export async function reservePoints(db: D1Database, limits: WriteLimits, tier: WriteTier, points: number, nowMs: number): Promise<boolean> {
	if (points <= 0) return true;
	const res = await reservePointsStatement(db, limits, tier, points, nowMs).run();
	return res.meta.changes === 1;
}

export function cleanupPointsStatement(db: D1Database, nowMs: number): D1PreparedStatement {
	return db.prepare('DELETE FROM write_points WHERE minute <= ?1').bind(minuteOf(nowMs) - 1500);
}

const BACKOFF_KEY = 'pds_backoff_until';

/** After a 429, no write is attempted before the reset time (at least 2 minutes). */
export async function setWriteBackoff(db: D1Database, untilMs: number | null, nowMs: number): Promise<void> {
	const until = Math.max(untilMs ?? 0, nowMs + 2 * 60_000);
	await db
		.prepare('INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value')
		.bind(BACKOFF_KEY, String(Math.min(until, nowMs + 3600_000)))
		.run();
}

export async function writeBackoffActive(db: D1Database, nowMs: number): Promise<boolean> {
	const row = await db.prepare('SELECT value FROM meta WHERE key = ?1').bind(BACKOFF_KEY).first<{ value: string }>();
	return row !== null && Number(row.value) > nowMs;
}
