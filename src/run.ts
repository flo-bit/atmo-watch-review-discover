import { type AiRunner, REVIEW_THRESHOLD, adjacentYear, buildState, groundTitle, runWave } from './ai';
import { DECISION_VERSION, MENTION_COLLECTION, type Config, type Env, parseConfig } from './config';
import {
	type PostRow,
	acquireLease,
	addMetaCount,
	insertCandidate,
	clearFence,
	existingUris,
	fence,
	getCheckpoint,
	getMeta,
	invalidateStatements,
	pendingCount,
	releaseLease,
	setMeta
} from './db';
import { Batch, type JetstreamClient, parseFrame, workersJetstream } from './jetstream';
import { type PostRecord, postTextAndLink } from './filter';
import {
	type MentionRecord,
	type Session,
	applyMentionCreates,
	buildMention,
	getMention,
	swapMention,
	deleteMention,
	listMentionRkeys,
	PublisherError,
	login
} from './publisher';
import { POINTS_DELETE, POINTS_CREATE, POINTS_UPDATE, availablePoints, cleanupPointsStatement, reservePoints, reservePointsStatement, setWriteBackoff, writeBackoffActive } from './writes';
import { resolveMovie, splitTitleYear } from './tmdb';
import { mentionRkey, utcDay } from './util';
import type { Pool } from './budget';
import { type OptOuts, denyStatements, loadOptOuts, notSkipped } from './optout';

/** Runs every 2 minutes. Everything below fits well inside one interval. */
const LEASE_TTL_MS = 5 * 60_000;
const INGEST_MS = 45_000;
const WORK_DEADLINE_MS = 95_000;
const BACKFILL_DEADLINE_MS = 100_000;
const IDLE_MS = 10_000;
// Replay can fill the bounded socket queue during a D1 flush. Drain a normal
// two-minute window first, retaining only candidate rows and invalidation keys.
const FLUSH_EVENTS = 40_000;
const FLUSH_MS = 15_000;
const MAX_ATTEMPTS = 4;
const PENDING_TTL_MS = 24 * 3600_000;
const TOMBSTONE_TTL_MS = 6 * 3600_000;
const ATTEMPT_LOG_TTL_MS = 70 * 86_400_000;
const LOGINS_PER_DAY = 50;
const RETRACT_PER_RUN = 100;

export interface Deps {
	jetstream?: JetstreamClient;
	ai?: AiRunner | null;
	fetch?: typeof fetch;
	now?: () => number;
	log?: (event: Record<string, unknown>) => void;
	token?: string;
}

export interface RunReport {
	mode: string;
	status: 'config_error' | 'off' | 'busy' | 'done' | 'pin_mismatch';
	errors?: string[];
	events?: number;
	checkpoint?: number | null;
	candidates?: number;
	invalidated?: number;
	ai?: Record<string, number>;
	published?: number;
	retracted?: number;
	dryRun?: unknown[];
	stopped?: string;
	spoilers?: Record<string, number>;
	spoilerUpdates?: Record<string, number>;
	optOut?: Record<string, number | boolean | string>;
}

interface Ctx {
	db: D1Database;
	cfg: Config;
	now: () => number;
	start: number;
	token: string;
	/** Time budget for AI and publishing work, from `start`. */
	deadlineMs: number;
	fetch: typeof fetch;
	log: (event: Record<string, unknown>) => void;
	report: RunReport;
	session?: Session | null;
	/** Loaded once per invocation; null when the sets are unavailable (fail closed). */
	optOuts?: OptOuts | null;
}

function backoff(attempts: number): number {
	return Math.min(3600_000, 60_000 * 2 ** attempts);
}

export async function runOnce(env: Env, deps: Deps = {}): Promise<RunReport> {
	const cfg = parseConfig(env);
	const now = deps.now ?? Date.now;
	const log = deps.log ?? ((e) => console.log(JSON.stringify(e)));
	if (cfg.errors.length > 0) {
		log({ event: 'config_error', errors: cfg.errors });
		return { mode: cfg.mode, status: 'config_error', errors: cfg.errors };
	}
	if (cfg.mode === 'off') return { mode: 'off', status: 'off' };

	const db = env.DB;
	const token = deps.token ?? crypto.randomUUID();
	const start = now();
	if (!(await acquireLease(db, token, start, LEASE_TTL_MS))) {
		log({ event: 'busy' });
		return { mode: cfg.mode, status: 'busy' };
	}
	const ctx: Ctx = {
		db,
		cfg,
		now,
		start,
		token,
		deadlineMs: WORK_DEADLINE_MS,
		// workerd requires the global receiver even when invoked as ctx.fetch().
		fetch: deps.fetch ?? globalThis.fetch.bind(globalThis),
		log,
		report: { mode: cfg.mode, status: 'done', events: 0, candidates: 0, invalidated: 0, published: 0, retracted: 0 }
	};
	try {
		const pinError = await checkPins(ctx);
		if (pinError) {
			log({ event: 'pin_mismatch', error: pinError });
			ctx.report.status = 'pin_mismatch';
			ctx.report.errors = [pinError];
			return ctx.report;
		}
		if (cfg.mode === 'retract') {
			await shutdownRetract(ctx);
			return ctx.report;
		}
		await processRetractions(ctx);
		const jetstream = deps.jetstream ?? workersJetstream(cfg.jetstreamUrl);
		await ingest(ctx, jetstream);
		// Opt-outs after ingest, so candidates stored this run are covered too. Without the
		// sets, nothing below spends AI, publishes or updates records; retractions continue.
		const optOuts = cfg.mode === 'dry-run' || cfg.mode === 'live' || (cfg.mode === 'ingest' && cfg.publisher) ? await applyOptOuts(ctx) : null;
		if ((cfg.mode === 'dry-run' || cfg.mode === 'live') && optOuts) {
			const ai = deps.ai === undefined ? (env.AI as AiRunner | undefined) : deps.ai;
			if (ai) await processPending(ctx, ai);
		}
		if (cfg.mode === 'live' && optOuts) {
			// Backfill decisions made during a paid dry run are published without new AI calls.
			await db
				.prepare("UPDATE posts SET status = 'publishing', next_at = 0 WHERE source = 'backfill' AND status = 'dry_run' AND tmdb_id IS NOT NULL")
				.run();
			await publishReady(ctx);
			// After new mentions, before the final retraction pass: retractions keep priority.
			if (cfg.spoilerUpdatesPerRun > 0) await updateSpoilerRecords(ctx);
		}
		await processRetractions(ctx);
		await cleanup(ctx);
		return ctx.report;
	} finally {
		await releaseLease(db, token).catch(() => {});
		log({ event: 'run', ...ctx.report, ms: now() - start });
	}
}

/**
 * The checkpoint is only meaningful for one Jetstream host, and tracked mentions live in one
 * publisher repo. Both are pinned in D1 on first use; a later mismatch stops the run.
 */
async function checkPins(ctx: Ctx): Promise<string | null> {
	const pins: [string, string | null][] = [
		['pinned_jetstream', ctx.cfg.mode === 'retract' ? null : ctx.cfg.jetstreamUrl],
		['pinned_publisher', ctx.cfg.publisher?.did ?? null]
	];
	for (const [key, value] of pins) {
		if (value === null) continue;
		const stored = await getMeta(ctx.db, key);
		if (stored === null) {
			await ctx.db
				.prepare('INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO NOTHING')
				.bind(key, value)
				.run();
			const again = await getMeta(ctx.db, key);
			if (again !== value) return `${key} is ${again}, configured ${value}`;
		} else if (stored !== value) {
			return `${key} is ${stored}, configured ${value}. See README before changing it.`;
		}
	}
	return null;
}

function timeLeft(ctx: Ctx, deadline: number): boolean {
	return ctx.now() - ctx.start < deadline;
}

// ---------------------------------------------------------------- opt-outs

/** The opt-out sets for this invocation, loaded once. Null means unavailable: fail closed. */
async function getOptOuts(ctx: Ctx): Promise<OptOuts | null> {
	if (ctx.optOuts !== undefined) return ctx.optOuts;
	const res = await loadOptOuts(ctx.db, ctx.cfg.optOut, ctx.fetch, ctx.now());
	if (!res.ok) {
		ctx.log({ event: 'optout_unavailable', reason: res.reason });
		ctx.report.optOut = { available: false, reason: res.reason };
		return (ctx.optOuts = null);
	}
	ctx.report.optOut = { available: true, ...res.sets.stats };
	return (ctx.optOuts = res.sets);
}

/**
 * Main run only (single writer): authors who block the publisher or deny AI inference are
 * removed from every queue in one transaction. Rows that may exist on the PDS join the
 * existing retraction queue; the rest become rejected tombstones.
 */
async function applyOptOuts(ctx: Ctx): Promise<OptOuts | null> {
	const sets = await getOptOuts(ctx);
	if (!sets || sets.deny.size === 0) return sets;
	try {
		const [retract, rejected] = await ctx.db.batch(denyStatements(ctx.db, sets.denyJson, ctx.now()));
		ctx.report.optOut = { ...ctx.report.optOut, toRetract: retract.meta.changes, dropped: rejected.meta.changes };
		return sets;
	} catch (e) {
		ctx.log({ event: 'optout_apply_failed', error: String(e).slice(0, 300) });
		return (ctx.optOuts = null);
	}
}

// ---------------------------------------------------------------- ingest

async function ingest(ctx: Ctx, client: JetstreamClient): Promise<void> {
	const { db, cfg } = ctx;
	const checkpoint = await getCheckpoint(db);
	const conn = await client.connect(checkpoint);
	if (!conn.ok) {
		if (conn.reason === 'cursor_too_old' && checkpoint !== null) {
			// Events were lost, including any deletes or edits. Restart at the live tip; see README.
			ctx.log({ event: 'cursor_gap', from: checkpoint, detail: conn.detail });
			await db.batch([
				fence(db, ctx.token, ctx.now()),
				db.prepare('UPDATE checkpoint SET seq = NULL, updated_at = ?1 WHERE id = 1').bind(ctx.now()),
				setMeta(db, 'last_gap', JSON.stringify({ from: checkpoint, at: new Date(ctx.now()).toISOString() })),
				addMetaCount(db, 'gaps', 1),
				clearFence(db)
			]);
			ctx.report.stopped = 'cursor_gap';
		} else if (conn.reason === 'future_cursor') {
			// The stored seq is ahead of this host: wrong source or a host reset. Do not skip ahead.
			ctx.log({ event: 'future_cursor', checkpoint, detail: conn.detail });
			ctx.report.stopped = 'future_cursor';
		} else {
			ctx.log({ event: 'jetstream_error', detail: conn.detail });
			ctx.report.stopped = 'jetstream_error';
		}
		return;
	}

	const stream = conn.stream;
	let batch = new Batch(cfg.freshnessMs);
	let handled = checkpoint;
	let lastFlush = ctx.now();
	let stopped = 'end';
	let lastSeen: number | null = null;
	let dirtyAbort = false;
	const iterator = stream[Symbol.asyncIterator]();
	try {
		for (;;) {
			if (!timeLeft(ctx, INGEST_MS)) {
				stopped = 'time';
				break;
			}
			if ((ctx.report.events ?? 0) + batch.events >= cfg.maxEventsPerRun) {
				stopped = 'max_events';
				break;
			}
			let timer: ReturnType<typeof setTimeout> | undefined;
			const next = await Promise.race([
				iterator.next(),
				new Promise<'idle'>((r) => (timer = setTimeout(() => r('idle'), IDLE_MS)))
			]).finally(() => clearTimeout(timer));
			if (next === 'idle') {
				stopped = 'idle';
				break;
			}
			if (next.done) break;
			const ev = parseFrame(next.value);
			if (ev === null) continue;
			if ('error' in ev) {
				// Discard the uncommitted batch: after a cursor notice the events may not
				// follow the checkpoint, so nothing from this connection is trusted.
				stopped = ev.error === 'info:FutureCursor' ? 'future_cursor' : `stream_error:${ev.error.slice(0, 50)}`;
				ctx.log({ event: 'stream_stop', reason: ev.error, checkpoint });
				dirtyAbort = true;
				break;
			}
			// The cursor is inclusive, so the checkpoint event itself is expected once and skipped.
			// Anything older than the checkpoint, or going backwards within this connection,
			// means the source is not the one the checkpoint came from: stop without committing.
			if (checkpoint !== null && ev.seq < checkpoint) {
				stopped = 'seq_before_cursor';
				ctx.log({ event: 'seq_before_cursor', checkpoint, seq: ev.seq });
				dirtyAbort = true;
				break;
			}
			if (lastSeen !== null && ev.seq < lastSeen) {
				stopped = 'seq_regressed';
				ctx.log({ event: 'seq_regressed', last: lastSeen, seq: ev.seq });
				dirtyAbort = true;
				break;
			}
			if (lastSeen !== null && ev.seq === lastSeen) continue;
			lastSeen = ev.seq;
			if (handled !== null && ev.seq <= handled) continue;
			batch.apply(ev);
			if (batch.events >= FLUSH_EVENTS || ctx.now() - lastFlush >= FLUSH_MS) {
				if (!(await flush(ctx, batch))) {
					stopped = 'flush_failed';
					break;
				}
				handled = batch.lastSeq;
				batch = new Batch(cfg.freshnessMs);
				lastFlush = ctx.now();
			}
			// Caught up with the present: leave the rest to the next run.
			if (ev.timeMs >= ctx.start) {
				stopped = 'caught_up';
				break;
			}
		}
		if (stopped !== 'flush_failed' && !dirtyAbort && batch.dirty) {
			if (!(await flush(ctx, batch))) stopped = 'flush_failed';
		}
	} finally {
		stream.close();
	}
	ctx.report.stopped = stopped;
	ctx.report.checkpoint = await getCheckpoint(db);
}

/**
 * Commit candidates, invalidations and the checkpoint in one transaction fenced on the
 * lease. If anything fails, nothing is committed and the events are replayed next run.
 */
async function flush(ctx: Ctx, batch: Batch): Promise<boolean> {
	const { db, cfg } = ctx;
	const nowMs = ctx.now();
	try {
		const touched = [...new Set([...batch.invalidations, ...batch.candidates.keys()])];
		const existing = touched.length > 0 ? await existingUris(db, touched) : new Set<string>();
		const stmts: D1PreparedStatement[] = [fence(db, ctx.token, nowMs)];
		// Invalidations and superseded versions first, independent of pending capacity.
		let invalidated = 0;
		for (const uri of batch.invalidations) {
			if (!existing.has(uri)) continue;
			stmts.push(...invalidateStatements(db, uri, nowMs));
			invalidated++;
		}
		for (const c of batch.candidates.values()) {
			if (existing.has(c.uri)) stmts.push(...invalidateStatements(db, c.uri, nowMs, c.cid));
		}
		// Single writer (lease), so one count per flush bounds the pending set.
		let room = batch.candidates.size > 0 ? cfg.maxPending - (await pendingCount(db)) : 0;
		let dropped = 0;
		for (const c of batch.candidates.values()) {
			if (room <= 0) {
				dropped++;
				continue;
			}
			room--;
			stmts.push(insertCandidate(db, c, nowMs));
		}
		if (dropped > 0) stmts.push(addMetaCount(db, 'dropped_pending_full', dropped));
		stmts.push(
			db
				.prepare(
					`INSERT INTO checkpoint (id, seq, updated_at) VALUES (1, ?1, ?2)
					 ON CONFLICT (id) DO UPDATE SET seq = excluded.seq, updated_at = excluded.updated_at`
				)
				.bind(batch.lastSeq, nowMs),
			clearFence(db)
		);
		await db.batch(stmts);
		ctx.report.events = (ctx.report.events ?? 0) + batch.events;
		ctx.report.candidates = (ctx.report.candidates ?? 0) + batch.candidates.size;
		ctx.report.invalidated = (ctx.report.invalidated ?? 0) + invalidated;
		return true;
	} catch (e) {
		ctx.log({ event: 'flush_failed', error: String(e).slice(0, 300) });
		return false;
	}
}

// ---------------------------------------------------------------- AI and matching

/** Live candidates per main run: newest first, expire after a day. */
async function processPending(ctx: Ctx, ai: AiRunner): Promise<void> {
	const { db, cfg } = ctx;
	const stats: Record<string, number> = {};
	ctx.report.ai = stats;
	const live = (
		await db
			.prepare(
				`SELECT * FROM posts WHERE source = 'live' AND status = 'pending' AND next_at <= ?1 AND event_ms >= ?2${notSkipped(4)}
				 ORDER BY event_ms DESC LIMIT ?3`
			)
			.bind(ctx.now(), ctx.now() - PENDING_TTL_MS, cfg.candidatesPerRun, ctx.optOuts!.skipJson)
			.all<PostRow>()
	).results;
	await processRows(ctx, ai, live, 'live', cfg.ai!.maxCallsPerRun, stats, null);
}

const WAVE_SIZE = 50;

/**
 * Process rows in waves. Each wave runs every row's next AI stage concurrently, then
 * applies all row updates in one D1 batch. Row updates only apply while the row is still
 * pending at the same CID and, for claimed backfill rows, still carries `claim`, so a stale
 * or overlapping job can never undo an invalidation or touch a replaced version.
 */
async function processRows(
	ctx: Ctx,
	ai: AiRunner,
	rows: PostRow[],
	pool: Pool,
	maxCalls: number,
	stats: Record<string, number>,
	claim: string | null
): Promise<{ calls: number; stop: boolean }> {
	const { db, cfg } = ctx;
	const aiCfg = cfg.ai!;
	const bump = (k: string) => (stats[k] = (stats[k] ?? 0) + 1);
	const prefix = pool === 'live' ? '' : 'bf_';
	let calls = 0;
	let active = rows.filter((r) => r.text !== null);
	const stmts: D1PreparedStatement[] = rows
		.filter((r) => r.text === null)
		.map((r) => rejectStatement(ctx, r, 'no_text', claim));

	const flush = async () => {
		if (stmts.length === 0) return;
		await db.batch(stmts.splice(0));
	};

	while (active.length > 0 && calls < maxCalls && timeLeft(ctx, ctx.deadlineMs - 30_000)) {
		// Rows at stage 2 need no AI.
		const aiRows = active.filter((r) => r.stage < 2).slice(0, Math.min(WAVE_SIZE, maxCalls - calls));
		const waveRows = new Set(aiRows);
		const tasks = aiRows.map((r) => ({
			model: r.stage === 0 ? ('clefFlash' as const) : ('clairicFlash' as const),
			state: buildState(r.text!, r.link_title)
		}));
		const wave = tasks.length > 0 ? await runWave(db, ai, aiCfg, ctx.token, tasks, ctx.now(), pool, cfg.aiConcurrency) : { results: [], stop: null };
		calls += tasks.filter((_, i) => wave.results[i].ok || (wave.results[i] as { reason: string }).reason !== 'not_launched').length;

		const nextActive: PostRow[] = [];
		for (let i = 0; i < aiRows.length; i++) {
			const row = aiRows[i];
			const res = wave.results[i];
			const model = tasks[i].model === 'clefFlash' ? 'clef' : 'clairic';
			if (!res.ok) {
				bump(`${prefix}${model}_${res.reason}`);
				if (res.reason === 'error' || res.reason === 'invalid_response' || res.reason === 'gateway_cap') {
					stmts.push(retryStatement(ctx, row, claim));
				}
				continue;
			}
			bump(`${prefix}${model}`);
			if (res.model === 'clefFlash') {
				if (res.value.review < REVIEW_THRESHOLD) {
					stmts.push(rejectStatement(ctx, row, 'not_review', claim));
					continue;
				}
				row.sentiment = res.value.sentiment;
				row.stage = 1;
				stmts.push(
					db
						.prepare(q(`UPDATE posts SET stage = 1, sentiment = ?3, attempts = 0, updated_at = ?4 WHERE uri = ?1 AND cid = ?2 AND status = 'pending'{G}`, claim, 4))
						.bind(...g(claim, row.uri, row.cid, row.sentiment, ctx.now()))
				);
				nextActive.push(row);
				continue;
			}
			if (res.model !== 'clairicFlash') continue;
			if (!res.value.review) {
				stmts.push(rejectStatement(ctx, row, 'not_review_2', claim));
				continue;
			}
			const grounded = groundTitle(res.value.title, row.text!, row.link_title);
			if (!grounded) {
				stmts.push(rejectStatement(ctx, row, 'no_title', claim));
				continue;
			}
			const year = adjacentYear(splitTitleYear(grounded.title).title, row.text!, row.link_title, ctx.now());
			if (year === 'conflict') {
				stmts.push(rejectStatement(ctx, row, 'year_conflict', claim));
				continue;
			}
			row.title = grounded.title;
			row.year = year;
			row.stage = 2;
			stmts.push(
				db
					.prepare(
						q(
							`UPDATE posts SET stage = 2, title = ?3, year = ?4, attempts = 0, updated_at = ?5, spoilers = ?6 WHERE uri = ?1 AND cid = ?2 AND status = 'pending'{G}`,
							claim,
							6
						)
					)
					.bind(...g(claim, row.uri, row.cid, row.title, row.year, ctx.now(), spoilerInt(res.value.spoilers)))
			);
			nextActive.push(row);
		}

		// TMDB for every row at stage 2, with the same concurrency bound.
		const matchRows = [...active.filter((r) => r.stage === 2 && !waveRows.has(r)), ...nextActive.filter((r) => r.stage === 2)];
		const matches = await mapLimit(matchRows, cfg.aiConcurrency, (r) => resolveMovie(cfg.tmdbToken!, r.title!, r.year, ctx.fetch));
		for (let i = 0; i < matchRows.length; i++) {
			const row = matchRows[i];
			const match = matches[i];
			if (!match.ok) {
				bump(`${prefix}tmdb_${match.reason}`);
				stmts.push(match.reason === 'error' ? retryStatement(ctx, row, claim) : rejectStatement(ctx, row, `tmdb_${match.reason}`, claim));
				continue;
			}
			bump(`${prefix}matched`);
			const nextStatus = cfg.mode === 'live' ? 'publishing' : 'dry_run';
			stmts.push(
				db
					.prepare(
						q(
							`UPDATE posts SET status = ?3, tmdb_id = ?4, text = NULL, link_title = NULL, title = NULL, year = NULL, attempts = 0, next_at = 0,
							 reason = ?5, record_created_at = ?7, write_state = NULL, claim = NULL, updated_at = ?6
							 WHERE uri = ?1 AND cid = ?2 AND status = 'pending'{G}`,
							claim,
							7
						)
					)
					.bind(...g(claim, row.uri, row.cid, nextStatus, match.tmdbId, DECISION_VERSION, ctx.now(), new Date(ctx.now()).toISOString()))
			);
			if (cfg.mode === 'dry-run') {
				(ctx.report.dryRun ??= []).push({
					uri: row.uri,
					cid: row.cid,
					author: row.did,
					subjectCreatedAt: row.subject_created_at,
					tmdbId: match.tmdbId,
					sentiment: row.sentiment
				});
			}
		}
		await flush();
		if (wave.stop) return { calls, stop: wave.stop !== 'budget' };
		// Rows not in this wave keep waiting; rows that passed stage 0 come back for stage 1.
		const remaining = active.filter((r) => !waveRows.has(r) && r.stage < 2);
		active = [...remaining, ...nextActive.filter((r) => r.stage === 1)];
		if (tasks.length === 0) break;
	}
	await flush();
	return { calls, stop: false };
}

/**
 * Claim guard for row updates: with a claim, `{G}` becomes `AND claim = ?N` and the claim is
 * bound as the last parameter; without one it disappears. `q` and `g` must be used together.
 */
function q(sql: string, claim: string | null, nArgs: number): string {
	return sql.replace('{G}', claim === null ? '' : ` AND claim = ?${nArgs + 1}`);
}
function g(claim: string | null, ...args: unknown[]): unknown[] {
	return claim === null ? args : [...args, claim];
}

function spoilerInt(v: boolean | null | undefined): number | null {
	return v === true ? 1 : v === false ? 0 : null;
}

/** Run `fn` over `items` with at most `limit` in flight, preserving order. */
async function mapLimit<T, R>(items: T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
	const out: R[] = new Array(items.length);
	let next = 0;
	await Promise.all(
		Array.from({ length: Math.min(limit, items.length) }, async () => {
			for (let i = next++; i < items.length; i = next++) out[i] = await fn(items[i]);
		})
	);
	return out;
}

function rejectStatement(ctx: Ctx, row: PostRow, reason: string, claim: string | null): D1PreparedStatement {
	return ctx.db
		.prepare(
			q(
				`UPDATE posts SET status = 'rejected', text = NULL, link_title = NULL, title = NULL, claim = NULL, reason = ?3, updated_at = ?4
				 WHERE uri = ?1 AND cid = ?2 AND status = 'pending'{G}`,
				claim,
				4
			)
		)
		.bind(...g(claim, row.uri, row.cid, reason, ctx.now()));
}

function retryStatement(ctx: Ctx, row: PostRow, claim: string | null): D1PreparedStatement {
	const attempts = row.attempts + 1;
	if (attempts >= MAX_ATTEMPTS) return rejectStatement(ctx, row, 'retries_exhausted', claim);
	return ctx.db
		.prepare(q(`UPDATE posts SET attempts = ?3, next_at = ?4, updated_at = ?4, claim = NULL WHERE uri = ?1 AND cid = ?2 AND status = 'pending'{G}`, claim, 4))
		.bind(...g(claim, row.uri, row.cid, attempts, ctx.now() + backoff(attempts)));
}

// ---------------------------------------------------------------- spoiler retro classification

const SPOILER_MAX_ATTEMPTS = 3;

/**
 * Classify already-decided rows that have no spoiler result: publishing first (they are
 * about to be created, so the create can carry the field), then pending stage 2, then
 * published. Only the spoiler columns are written, and only while the row is still at the
 * same CID with no result, so this never races the main writer, matching or sentiment.
 *
 * Text comes from the row if still stored, otherwise from the AppView with the same exact
 * CID, author and moderation-label check as publishing. A changed, deleted or hidden source
 * is noted and never classified. Spend is charged to the one-time backfill pool.
 */
async function classifySpoilers(ctx: Ctx, ai: AiRunner): Promise<void> {
	const { db, cfg } = ctx;
	const stats: Record<string, number> = {};
	ctx.report.spoilers = stats;
	const bump = (k: string, n = 1) => (stats[k] = (stats[k] ?? 0) + n);
	const rows = (
		await db
			.prepare(
				`SELECT * FROM posts WHERE spoilers IS NULL AND spoiler_note IS NULL
				   AND (status IN ('publishing', 'published') OR (status = 'pending' AND stage = 2))${notSkipped(2)}
				 ORDER BY CASE status WHEN 'publishing' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END, updated_at
				 LIMIT ?1`
			)
			.bind(cfg.spoilerRetroPerRun, ctx.optOuts!.skipJson)
			.all<PostRow>()
	).results;
	if (rows.length === 0) return;

	// Rehydrate rows without stored text, 25 per AppView request, same checks as publishing.
	const needView = rows.filter((r) => r.text === null);
	const chunks: PostRow[][] = [];
	for (let i = 0; i < needView.length; i += 25) chunks.push(needView.slice(i, i + 25));
	const views = await mapLimit(chunks, 4, (c) => fetchPosts(ctx, c.map((r) => r.uri)));
	const viewOf = new Map<string, AppviewPost | undefined>();
	const unavailable = new Set<string>();
	chunks.forEach((c, i) => {
		for (const r of c) {
			if (views[i]) viewOf.set(r.uri, views[i]!.get(r.uri));
			else unavailable.add(r.uri);
		}
	});

	const notes: D1PreparedStatement[] = [];
	const work: { row: PostRow; state: string }[] = [];
	for (const row of rows) {
		if (row.text !== null) {
			work.push({ row, state: buildState(row.text, row.link_title) });
			continue;
		}
		if (unavailable.has(row.uri)) continue; // AppView down: try next run
		const post = viewOf.get(row.uri);
		const content = isPublishable(row, post) ? postTextAndLink(post!.record) : null;
		if (!content) {
			notes.push(
				db
					.prepare("UPDATE posts SET spoiler_note = 'source_changed' WHERE uri = ?1 AND cid = ?2 AND spoilers IS NULL")
					.bind(row.uri, row.cid)
			);
			bump('source_changed');
			continue;
		}
		work.push({ row, state: buildState(content.text, content.linkTitle) });
	}
	if (notes.length > 0) await db.batch(notes.splice(0));

	for (let i = 0; i < work.length && timeLeft(ctx, ctx.deadlineMs - 30_000); i += WAVE_SIZE) {
		const slice = work.slice(i, i + WAVE_SIZE);
		const wave = await runWave(db, ai, cfg.ai!, ctx.token, slice.map((w) => ({ model: 'spoilers' as const, state: w.state })), ctx.now(), 'backfill', cfg.aiConcurrency);
		const stmts: D1PreparedStatement[] = [];
		slice.forEach((w, j) => {
			const res = wave.results[j];
			if (res.ok && res.model === 'spoilers') {
				bump(res.value.spoilers ? 'yes' : 'no');
				stmts.push(
					db
						.prepare('UPDATE posts SET spoilers = ?3 WHERE uri = ?1 AND cid = ?2 AND spoilers IS NULL')
						.bind(w.row.uri, w.row.cid, res.value.spoilers ? 1 : 0)
				);
				return;
			}
			const reason = res.ok ? 'error' : res.reason;
			bump(reason);
			if (reason === 'error' || reason === 'invalid_response') {
				stmts.push(
					db
						.prepare(
							`UPDATE posts SET spoiler_attempts = spoiler_attempts + 1,
							 spoiler_note = CASE WHEN spoiler_attempts + 1 >= ?3 THEN 'ai_failed' ELSE spoiler_note END
							 WHERE uri = ?1 AND cid = ?2 AND spoilers IS NULL`
						)
						.bind(w.row.uri, w.row.cid, SPOILER_MAX_ATTEMPTS)
				);
			}
		});
		if (stmts.length > 0) await db.batch(stmts);
		if (wave.stop) return;
	}
}

// ---------------------------------------------------------------- backfill AI job

/** Cron expression of the backfill-AI-only job (odd minutes); everything else is the main run. */
export const BACKFILL_AI_CRON = '1-59/2 * * * *';
const BACKFILL_LEASE = 'backfill_ai';
const BACKFILL_LEASE_TTL_MS = 5 * 60_000;

/**
 * Separate cron invocation (odd minutes) that only runs backfill AI, so it has its own
 * per-invocation limits (1,000 D1 queries, 6 connections waiting for headers). It never
 * touches the PDS, Jetstream or live rows. Rows are claimed with a token and a deadline;
 * results only apply to rows that still carry the claim.
 */
export async function runBackfillAi(env: Env, deps: Deps = {}): Promise<RunReport> {
	const cfg = parseConfig(env);
	const now = deps.now ?? Date.now;
	const log = deps.log ?? ((e) => console.log(JSON.stringify(e)));
	const report: RunReport = { mode: cfg.mode, status: 'done' };
	if (cfg.errors.length > 0) return { mode: cfg.mode, status: 'config_error', errors: cfg.errors };
	if (
		(cfg.mode !== 'live' && cfg.mode !== 'dry-run') ||
		!cfg.ai ||
		cfg.ai.backfillLimitPico === 0 ||
		(cfg.backfillCandidatesPerRun === 0 && cfg.spoilerRetroPerRun === 0)
	) {
		return { mode: cfg.mode, status: 'off' };
	}
	const ai = deps.ai === undefined ? (env.AI as AiRunner | undefined) : deps.ai;
	if (!ai) return { mode: cfg.mode, status: 'off' };
	const db = env.DB;
	const token = deps.token ?? crypto.randomUUID();
	const start = now();
	const got = await db
		.prepare(
			`INSERT INTO job_lease (name, token, expires_at) VALUES (?1, ?2, ?3)
			 ON CONFLICT (name) DO UPDATE SET token = excluded.token, expires_at = excluded.expires_at WHERE job_lease.expires_at <= ?4
			 RETURNING token`
		)
		.bind(BACKFILL_LEASE, token, start + BACKFILL_LEASE_TTL_MS, start)
		.first<{ token: string }>();
	if (got?.token !== token) return { mode: cfg.mode, status: 'busy' };
	const ctx: Ctx = {
		db,
		cfg,
		now,
		start,
		token,
		deadlineMs: BACKFILL_DEADLINE_MS,
		fetch: deps.fetch ?? globalThis.fetch.bind(globalThis),
		log,
		report
	};
	try {
		// No AI at all without the opt-out sets.
		const optOuts = await getOptOuts(ctx);
		if (!optOuts) {
			report.stopped = 'optout_unavailable';
			return report;
		}
		// Spoiler retro classification first: it does not depend on the publish backlog.
		if (cfg.spoilerRetroPerRun > 0) await classifySpoilers(ctx, ai);
		if (cfg.backfillCandidatesPerRun === 0) return report;
		// Pause while published output lags behind: no AI spend on decisions that would wait.
		const backlog = await db
			.prepare("SELECT count(*) AS n FROM posts WHERE source = 'backfill' AND status = 'publishing'")
			.first<{ n: number }>();
		if ((backlog?.n ?? 0) >= cfg.backfillMaxWriteBacklog && cfg.mode === 'live') {
			report.stopped = 'write_backlog';
			return report;
		}
		const until = start + BACKFILL_LEASE_TTL_MS;
		// Claim in one statement; rows whose claim expired (a crashed job) are claimable again.
		const rows = (
			await db
				.prepare(
					`UPDATE posts SET claim = ?1, claim_until = ?2 WHERE uri IN (
					   SELECT uri FROM posts WHERE source = 'backfill' AND status = 'pending' AND next_at <= ?3
					     AND (claim IS NULL OR claim_until <= ?3)${notSkipped(5)}
					   ORDER BY bf_rank LIMIT ?4)
					 RETURNING *`
				)
				.bind(token, until, start, cfg.backfillCandidatesPerRun, optOuts.skipJson)
				.all<PostRow>()
		).results.sort((a, b) => (a.bf_rank ?? 0) - (b.bf_rank ?? 0));
		const stats: Record<string, number> = {};
		report.ai = stats;
		report.candidates = rows.length;
		await processRows(ctx, ai, rows, 'backfill', cfg.ai.maxCallsPerRun, stats, token);
		// Unfinished claimed rows become claimable again at once.
		await db.prepare("UPDATE posts SET claim = NULL WHERE claim = ?1 AND status = 'pending'").bind(token).run();
		return report;
	} finally {
		await db.prepare('UPDATE job_lease SET expires_at = 0 WHERE name = ?1 AND token = ?2').bind(BACKFILL_LEASE, token).run().catch(() => {});
		log({ event: 'backfill_ai_run', ...report, ms: now() - start });
	}
}

// ---------------------------------------------------------------- publishing

async function getSession(ctx: Ctx): Promise<Session | null> {
	if (ctx.session !== undefined) return ctx.session;
	const pub = ctx.cfg.publisher;
	if (!pub) return (ctx.session = null);
	// Reuse a cached access token for the same account and PDS until shortly before it expires.
	const cached = await getMeta(ctx.db, 'session');
	if (cached) {
		try {
			const s = JSON.parse(cached) as Session;
			if (s.did === pub.did && s.pdsUrl === pub.pdsUrl && s.expMs > ctx.now() + 10 * 60_000) return (ctx.session = s);
		} catch {
			// fall through to a fresh login
		}
	}
	const key = `logins:${utcDay(ctx.now())}`;
	const used = Number((await getMeta(ctx.db, key)) ?? '0');
	if (used >= LOGINS_PER_DAY) {
		ctx.log({ event: 'login_cap' });
		return (ctx.session = null);
	}
	await addMetaCount(ctx.db, key, 1).run();
	try {
		ctx.session = await login(pub, ctx.fetch);
		await setMeta(ctx.db, 'session', JSON.stringify(ctx.session)).run();
	} catch (e) {
		ctx.log({ event: 'login_failed', error: String(e).slice(0, 300) });
		ctx.session = null;
	}
	return ctx.session;
}

/** Drop a rejected token so the next run logs in again. */
async function onPdsError(ctx: Ctx, e: unknown): Promise<void> {
	if (e instanceof PublisherError && (e.status === 401 || e.status === 400)) {
		await ctx.db.prepare("DELETE FROM meta WHERE key = 'session'").run();
		ctx.session = null;
	}
}

interface AppviewPost {
	uri: string;
	cid: string;
	labels?: { val?: string; src?: string }[];
	author?: { did?: string; labels?: { val?: string }[] };
	record?: PostRecord;
}

/** Current public state of up to 25 posts. Missing posts are absent from the map. */
async function fetchPosts(ctx: Ctx, uris: string[]): Promise<Map<string, AppviewPost> | null> {
	const url = new URL(`${ctx.cfg.appviewUrl}/xrpc/app.bsky.feed.getPosts`);
	for (const u of uris) url.searchParams.append('uris', u);
	try {
		const res = await ctx.fetch(url, {
			headers: { 'user-agent': 'atmo-watch-review-discovery/0.1 (contact: @atmo.watch)', accept: 'application/json' },
			signal: AbortSignal.timeout(8000)
		});
		if (!res.ok) {
			ctx.log({ event: 'appview_unavailable', status: res.status });
			await res.body?.cancel();
			return null;
		}
		const body = (await res.json()) as { posts?: AppviewPost[] };
		if (!Array.isArray(body.posts)) {
			ctx.log({ event: 'appview_invalid_response' });
			return null;
		}
		return new Map(body.posts.map((p) => [p.uri, p]));
	} catch (error) {
		ctx.log({ event: 'appview_fetch_failed', name: error instanceof Error ? error.name : 'unknown' });
		return null;
	}
}

const HIDE_LABELS = new Set(['!no-unauthenticated', '!hide', '!takedown', '!warn', 'porn', 'sexual', 'nudity', 'graphic-media', 'spam']);

/** Still public, same version, same author, and not opted out of logged-out visibility. */
function isPublishable(row: PostRow, post: AppviewPost | undefined): boolean {
	if (!post || post.cid !== row.cid || post.author?.did !== row.did) return false;
	const labels = [...(post.labels ?? []), ...(post.author?.labels ?? [])];
	return !labels.some((l) => typeof l.val === 'string' && HIDE_LABELS.has(l.val));
}

/** Does an existing record at our deterministic key describe exactly this post version? */
function isOurMention(value: Record<string, unknown>, row: PostRow): boolean {
	const subject = value.subject as { uri?: unknown; cid?: unknown } | undefined;
	return value.$type === MENTION_COLLECTION && subject?.uri === row.uri && subject?.cid === row.cid;
}

/**
 * Resolve rows whose last applyWrites outcome is unknown (write_state 'sent', or legacy
 * rows that were attempted by the old putRecord code). Each is read back once:
 * - our record for this exact version: mark published (no second write),
 * - absent: clear, so it may be sent again,
 * - anything else at the key (another version or someone else's record): never
 *   overwritten or deleted by this path; the row is dropped from publishing.
 */
async function verifyUnknownWrites(ctx: Ctx, session: Session, rows: PostRow[]): Promise<PostRow[]> {
	const ready: PostRow[] = [];
	const unknown = rows.filter((r) => r.write_state === 'sent' || (r.write_state === null && r.attempts > 0));
	const known = rows.filter((r) => !unknown.includes(r));
	const stmts: D1PreparedStatement[] = [];
	const results = await mapLimit(unknown, 4, async (row) => {
		try {
			return await getMention(session, await mentionRkey(row.uri), ctx.fetch);
		} catch {
			return null;
		}
	});
	unknown.forEach((row, i) => {
		const r = results[i];
		if (r === null) return; // still unknown; try again next run
		if (r.state === 'absent') {
			if (row.attempts >= MAX_ATTEMPTS + 2) {
				stmts.push(
					ctx.db
						.prepare("UPDATE posts SET status = 'rejected', write_state = NULL, reason = 'publish_failed', updated_at = ?3 WHERE uri = ?1 AND cid = ?2 AND status = 'publishing'")
						.bind(row.uri, row.cid, ctx.now())
				);
				return;
			}
			stmts.push(ctx.db.prepare("UPDATE posts SET write_state = 'clear' WHERE uri = ?1 AND cid = ?2 AND status = 'publishing'").bind(row.uri, row.cid));
			ready.push({ ...row, write_state: 'clear' });
		} else if (isOurMention(r.value, row)) {
			stmts.push(
				ctx.db
					.prepare(
						"UPDATE posts SET status = 'published', write_state = NULL, attempts = 0, updated_at = ?3, spoiler_remote = ?4 WHERE uri = ?1 AND cid = ?2 AND status = 'publishing'"
					)
					.bind(row.uri, row.cid, ctx.now(), typeof r.value.containsSpoilers === 'boolean' ? (r.value.containsSpoilers ? 1 : 0) : null)
			);
			ctx.report.published = (ctx.report.published ?? 0) + 1;
		} else {
			ctx.log({ event: 'rkey_conflict', uri: row.uri });
			stmts.push(
				ctx.db
					.prepare("UPDATE posts SET status = 'rejected', write_state = NULL, reason = 'rkey_conflict', updated_at = ?3 WHERE uri = ?1 AND cid = ?2 AND status = 'publishing'")
					.bind(row.uri, row.cid, ctx.now())
			);
		}
	});
	if (stmts.length > 0) await ctx.db.batch(stmts);
	return [...known, ...ready];
}

/**
 * Publish decided mentions in one applyWrites call per run: live first, then backfill.
 * Before the call, one D1 batch reserves write points for the creates and marks the rows
 * 'sent' (only if points were granted). A clear success marks them published. A definite
 * refusal clears them for retry; anything else leaves them 'sent' for verification.
 */
async function publishReady(ctx: Ctx): Promise<void> {
	const { db, cfg } = ctx;
	if (await writeBackoffActive(db, ctx.now())) {
		ctx.report.stopped = 'pds_backoff';
		return;
	}
	const liveCap = Math.min(cfg.publishPerRun, 25);
	const live = (
		await db
			.prepare(`SELECT * FROM posts WHERE source = 'live' AND status = 'publishing' AND next_at <= ?1${notSkipped(3)} ORDER BY updated_at LIMIT ?2`)
			.bind(ctx.now(), liveCap, ctx.optOuts!.skipJson)
			.all<PostRow>()
	).results;
	const backfill = (
		await db
			.prepare(`SELECT * FROM posts WHERE source = 'backfill' AND status = 'publishing' AND next_at <= ?1${notSkipped(3)} ORDER BY bf_rank LIMIT ?2`)
			.bind(ctx.now(), Math.max(0, Math.min(cfg.backfillPublishPerRun, cfg.publishPerRun - live.length)), ctx.optOuts!.skipJson)
			.all<PostRow>()
	).results;
	if (live.length + backfill.length === 0) return;
	const session = await getSession(ctx);
	if (!session) return;

	// AppView checks in chunks of 25 (getPosts limit).
	const all = [...live, ...backfill];
	const chunks: PostRow[][] = [];
	for (let i = 0; i < all.length; i += 25) chunks.push(all.slice(i, i + 25));
	const views = await mapLimit(chunks, 4, (c) => fetchPosts(ctx, c.map((r) => r.uri)));
	const current = new Map<string, AppviewPost>();
	const checked = new Set<string>();
	chunks.forEach((c, i) => {
		const v = views[i];
		if (!v) return;
		for (const r of c) checked.add(r.uri);
		for (const [k, p] of v) current.set(k, p);
	});
	const stmts: D1PreparedStatement[] = [];
	const publishable: PostRow[] = [];
	for (const row of all) {
		if (!checked.has(row.uri)) continue;
		if (isPublishable(row, current.get(row.uri))) {
			publishable.push(row);
			continue;
		}
		// Possibly written by an earlier attempt whose response was lost: retract (idempotent).
		const sent = row.write_state === 'sent' || (row.write_state === null && row.attempts > 0);
		stmts.push(
			db
				.prepare(`UPDATE posts SET status = ?3, reason = 'not_publishable', write_state = NULL, updated_at = ?2 WHERE uri = ?1 AND status = 'publishing'`)
				.bind(row.uri, ctx.now(), sent ? 'retract' : 'rejected')
		);
	}
	if (stmts.length > 0) await db.batch(stmts.splice(0));

	let ready: PostRow[];
	try {
		ready = await verifyUnknownWrites(ctx, session, publishable);
	} catch (e) {
		await onPdsError(ctx, e);
		return;
	}
	if (ready.length === 0) return;

	// Reserve points per tier, live first, then mark rows 'sent' in the same batch.
	const writes: { row: PostRow; rkey: string; record: MentionRecord }[] = [];
	for (const row of ready) {
		writes.push({
			row,
			rkey: await mentionRkey(row.uri),
			record: buildMention({
				uri: row.uri,
				cid: row.cid,
				subjectCreatedAt: row.subject_created_at,
				tmdbId: row.tmdb_id!,
				sentiment: row.sentiment,
				recordCreatedAt: row.record_created_at ?? new Date(ctx.now()).toISOString(),
				publisherDid: session.did,
				spoilers: row.spoilers === 1 ? true : row.spoilers === 0 ? false : null
			})
		});
	}
	const liveW = writes.filter((w) => w.row.source === 'live');
	const bfW = writes.filter((w) => w.row.source !== 'live');
	const granted: typeof writes = [];
	for (const [tier, group] of [['live', liveW], ['backfill', bfW]] as const) {
		if (group.length === 0) continue;
		const avail = Math.floor((await availablePoints(db, cfg.writePoints, tier, ctx.now())) / POINTS_CREATE);
		const take = group.slice(0, avail);
		if (take.length === 0) {
			ctx.report.stopped = `write_points_${tier}`;
			continue;
		}
		// Points first (never refunded), then mark exactly the rows that will be sent.
		if (!(await reservePoints(db, cfg.writePoints, tier, take.length * POINTS_CREATE, ctx.now()))) {
			ctx.report.stopped = `write_points_${tier}`;
			continue;
		}
		const res = await db.batch(
			take.map((w) =>
				db
					.prepare(
						`UPDATE posts SET write_state = 'sent', attempts = attempts + 1, updated_at = ?3
						 WHERE uri = ?1 AND cid = ?2 AND status = 'publishing'`
					)
					.bind(w.row.uri, w.row.cid, ctx.now())
			)
		);
		// Rows that changed meanwhile (invalidated, replaced) are not sent.
		take.forEach((w, i) => {
			if (res[i].meta.changes === 1) granted.push(w);
		});
	}
	if (granted.length === 0) return;

	try {
		await applyMentionCreates(session, granted.map((w) => ({ rkey: w.rkey, record: w.record })), ctx.fetch);
	} catch (e) {
		ctx.log({ event: 'publish_failed', count: granted.length, error: String(e).slice(0, 300) });
		await onPdsError(ctx, e);
		if (e instanceof PublisherError && e.status === 429) await setWriteBackoff(db, e.resetAtMs, ctx.now());
		// 401 and 429 are refused before the repo is touched. Anything else, including a 400
		// (one existing key fails the whole commit), is verified record by record next run.
		const definite = e instanceof PublisherError && (e.status === 401 || e.status === 429);
		await db.batch(
			granted.map((w) =>
				db
					.prepare(
						`UPDATE posts SET write_state = ?3, next_at = ?4,
						 status = CASE WHEN attempts >= ?5 AND ?3 = 'clear' THEN 'rejected' ELSE status END,
						 reason = CASE WHEN attempts >= ?5 AND ?3 = 'clear' THEN 'publish_failed' ELSE reason END
						 WHERE uri = ?1 AND cid = ?2 AND status = 'publishing' AND write_state = 'sent'`
					)
					.bind(w.row.uri, w.row.cid, definite ? 'clear' : 'sent', ctx.now() + backoff(Math.min(w.row.attempts + 1, 5)), MAX_ATTEMPTS + 2)
			)
		);
		return;
	}
	// A source change can arrive while the call is in flight; then the row is no longer
	// 'publishing' and the record is retracted instead of being marked published.
	// If a source change arrived while the call was in flight, invalidation already moved the
	// row to 'retract' and the new record will be deleted; only untouched rows become published.
	const done = await db.batch(
		granted.map((w) =>
			db
				.prepare(
					`UPDATE posts SET status = 'published', write_state = NULL, attempts = 0, next_at = 0, updated_at = ?3, spoiler_remote = ?4
					 WHERE uri = ?1 AND cid = ?2 AND status = 'publishing' AND write_state = 'sent'`
				)
				.bind(w.row.uri, w.row.cid, ctx.now(), w.record.containsSpoilers === undefined ? null : w.record.containsSpoilers ? 1 : 0)
		)
	);
	ctx.report.published = (ctx.report.published ?? 0) + done.filter((d) => d.meta.changes === 1).length;
}

/**
 * Add containsSpoilers: true to published mentions classified after publication. Old false
 * results are left absent remotely. Each update:
 * - reads the record and its CID, and requires our $type, subject uri and cid, author and
 *   tmdbId to match the row, with no containsSpoilers yet (absent or different: noted,
 *   never written);
 * - writes the same value plus containsSpoilers with putRecord swapRecord = that CID, so a
 *   record changed or deleted in between is refused, never overwritten or recreated;
 * - reserves 2 write points in the backfill tier first, below the live and delete headroom,
 *   and stops on a 429 backoff.
 * Only rows still 'published' are selected, so rows queued for retraction are never touched,
 * and the row update requires the same CID and status.
 */
async function updateSpoilerRecords(ctx: Ctx): Promise<void> {
	const { db, cfg } = ctx;
	const stats: Record<string, number> = {};
	ctx.report.spoilerUpdates = stats;
	const bump = (k: string) => (stats[k] = (stats[k] ?? 0) + 1);
	if (await writeBackoffActive(db, ctx.now())) return;
	const rows = (
		await db
			.prepare(
				`SELECT * FROM posts WHERE status = 'published' AND spoilers = 1 AND spoiler_remote IS NULL AND spoiler_note IS NULL${notSkipped(2)}
				 ORDER BY updated_at LIMIT ?1`
			)
			.bind(cfg.spoilerUpdatesPerRun, ctx.optOuts!.skipJson)
			.all<PostRow>()
	).results;
	if (rows.length === 0) return;
	const session = await getSession(ctx);
	if (!session) return;
	const note = (row: PostRow, reason: string, remote: number | null = null) =>
		db
			.prepare(
				`UPDATE posts SET spoiler_note = CASE WHEN ?3 IS NULL THEN ?4 ELSE spoiler_note END, spoiler_remote = coalesce(?3, spoiler_remote)
				 WHERE uri = ?1 AND cid = ?2 AND status = 'published'`
			)
			.bind(row.uri, row.cid, remote, reason)
			.run();
	for (const row of rows) {
		if (!timeLeft(ctx, ctx.deadlineMs)) break;
		const rkey = await mentionRkey(row.uri);
		let existing;
		try {
			existing = await getMention(session, rkey, ctx.fetch);
		} catch (e) {
			bump('read_failed');
			await onPdsError(ctx, e);
			if (e instanceof PublisherError && e.status === 429) await setWriteBackoff(db, e.resetAtMs, ctx.now());
			return;
		}
		if (existing.state === 'absent') {
			await note(row, 'record_absent');
			bump('record_absent');
			continue;
		}
		const v = existing.value;
		const subject = v.subject as { uri?: unknown; cid?: unknown } | undefined;
		const ours = v.$type === MENTION_COLLECTION && subject?.uri === row.uri && subject?.cid === row.cid && v.author === row.did && v.tmdbId === row.tmdb_id;
		if (!ours || existing.cid === null) {
			await note(row, 'record_changed');
			bump('record_changed');
			continue;
		}
		if (typeof v.containsSpoilers === 'boolean') {
			// Already carries a value (for example from an earlier update whose response was lost).
			await note(row, 'already_set', v.containsSpoilers ? 1 : 0);
			bump('already_set');
			continue;
		}
		if (!(await reservePoints(db, cfg.writePoints, 'backfill', POINTS_UPDATE, ctx.now()))) {
			ctx.report.stopped = 'write_points_spoilers';
			return;
		}
		try {
			await swapMention(session, rkey, { ...v, containsSpoilers: true }, existing.cid, ctx.fetch);
			await note(row, 'updated', 1);
			bump('updated');
		} catch (e) {
			bump('write_failed');
			ctx.log({ event: 'spoiler_update_failed', uri: row.uri, error: String(e).slice(0, 200) });
			await onPdsError(ctx, e);
			// InvalidSwap or an unknown outcome: nothing is recorded; the next run reads again.
			if (e instanceof PublisherError && e.status === 429) {
				await setWriteBackoff(db, e.resetAtMs, ctx.now());
				return;
			}
			if (ctx.session === null) return;
		}
	}
}

/**
 * Delete records for invalidated sources. Independent of the AI budget and of backfill.
 * Deletes may use the full write-point caps, and points are reserved before each batch.
 */
async function processRetractions(ctx: Ctx): Promise<void> {
	const { db, cfg } = ctx;
	if (await writeBackoffActive(db, ctx.now())) return;
	const rows = (
		await db
			.prepare("SELECT uri, attempts FROM posts WHERE status = 'retract' AND next_at <= ?1 LIMIT ?2")
			.bind(ctx.now(), RETRACT_PER_RUN)
			.all<{ uri: string; attempts: number }>()
	).results;
	if (rows.length === 0) return;
	const session = await getSession(ctx);
	if (!session) {
		ctx.log({ event: 'retract_blocked', pending: rows.length });
		return;
	}
	const allowed = Math.min(rows.length, Math.floor((await availablePoints(db, cfg.writePoints, 'delete', ctx.now())) / POINTS_DELETE));
	if (allowed === 0 || !(await reservePoints(db, cfg.writePoints, 'delete', allowed * POINTS_DELETE, ctx.now()))) {
		ctx.report.stopped = 'write_points_delete';
		return;
	}
	for (const row of rows.slice(0, allowed)) {
		if (!timeLeft(ctx, ctx.deadlineMs + 10_000)) break;
		try {
			await deleteMention(session, await mentionRkey(row.uri), ctx.fetch);
			await db.prepare("DELETE FROM posts WHERE uri = ?1 AND status = 'retract'").bind(row.uri).run();
			ctx.report.retracted = (ctx.report.retracted ?? 0) + 1;
		} catch (e) {
			ctx.log({ event: 'retract_failed', uri: row.uri, error: String(e).slice(0, 300) });
			await onPdsError(ctx, e);
			// Never give up on a retraction; back off up to an hour.
			await db
				.prepare("UPDATE posts SET attempts = attempts + 1, next_at = ?2 WHERE uri = ?1 AND status = 'retract'")
				.bind(row.uri, ctx.now() + backoff(row.attempts + 1))
				.run();
			if (e instanceof PublisherError && e.status === 429) {
				await setWriteBackoff(db, e.resetAtMs, ctx.now());
				break;
			}
			if (ctx.session === null) break;
		}
	}
}

/** Shutdown: delete every mention in the publisher repo, using the PDS as the source of truth. */
async function shutdownRetract(ctx: Ctx): Promise<void> {
	const session = await getSession(ctx);
	if (!session) return;
	if (await writeBackoffActive(ctx.db, ctx.now())) return;
	const rkeys = await listMentionRkeys(session, RETRACT_PER_RUN, ctx.fetch);
	if (rkeys.length > 0 && !(await reservePoints(ctx.db, ctx.cfg.writePoints, 'delete', rkeys.length * POINTS_DELETE, ctx.now()))) {
		ctx.report.stopped = 'write_points_delete';
		return;
	}
	for (const rkey of rkeys) {
		if (!timeLeft(ctx, WORK_DEADLINE_MS)) return;
		await deleteMention(session, rkey, ctx.fetch);
		ctx.report.retracted = (ctx.report.retracted ?? 0) + 1;
	}
	if (rkeys.length === 0) {
		await ctx.db.prepare("DELETE FROM posts WHERE status IN ('published', 'publishing', 'retract')").run();
		ctx.log({ event: 'shutdown_complete' });
	}
}

// ---------------------------------------------------------------- cleanup

async function cleanup(ctx: Ctx): Promise<void> {
	const nowMs = ctx.now();
	await ctx.db.batch([
		ctx.db.prepare("DELETE FROM posts WHERE source = 'live' AND status = 'pending' AND event_ms < ?1").bind(nowMs - PENDING_TTL_MS),
		ctx.db
			// Backfill tombstones are kept so a repeated import can never charge twice.
			.prepare("DELETE FROM posts WHERE source = 'live' AND status IN ('rejected', 'dry_run') AND updated_at < ?1")
			.bind(nowMs - TOMBSTONE_TTL_MS),
		ctx.db.prepare('DELETE FROM ai_attempt WHERE created_at < ?1').bind(nowMs - ATTEMPT_LOG_TTL_MS),
		ctx.db.prepare("DELETE FROM meta WHERE key LIKE 'logins:%' AND key < ?1").bind(`logins:${utcDay(nowMs - 2 * 86_400_000)}`),
		cleanupPointsStatement(ctx.db, nowMs)
	]);
}
