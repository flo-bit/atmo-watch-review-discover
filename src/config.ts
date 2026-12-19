import type { OptOutSources } from './optout';

/**
 * AI budgets in gross micro-USD (published token rates, no free allowance assumed).
 * Live: monthly, paced by day. Target $5 while the backfill runs, up to $8 afterwards.
 * Backfill: one-time pool across all runs, independent of live.
 * Window: all pools together over a rolling 31 days, kept within the gateway's $15
 * sliding 30-day spend rule. Backfill may only use what is left after the live limit.
 */
export const LIVE_MAX_MICRO_USD = 8_000_000;
export const BACKFILL_MAX_MICRO_USD = 10_000_000;
export const WINDOW_MAX_MICRO_USD = 15_000_000;
/** The only gateway this service may use. */
export const GATEWAY_ID = 'atmo-watch-reviews';
/** 1 micro-USD = 1,000,000 pico-USD. All budget accounting uses integer pico-USD. */
export const PICO_PER_MICRO = 1_000_000;

export const MENTION_COLLECTION = 'watch.atmo.movie.mention';
export const DECISION_VERSION = 'rd1';

export type Mode = 'off' | 'ingest' | 'dry-run' | 'live' | 'retract';
const MODES: readonly Mode[] = ['off', 'ingest', 'dry-run', 'live', 'retract'];

export interface Env {
	DB: D1Database;
	AI?: unknown;
	MODE?: string;
	JETSTREAM_URL?: string;
	APPVIEW_URL?: string;
	AI_GATEWAY_ID?: string;
	AI_MONTHLY_LIMIT_MICRO_USD?: string;
	AI_MAX_CALLS_PER_RUN?: string;
	AI_RELEASE_UNUSED?: string;
	TMDB_READ_TOKEN?: string;
	PUBLISHER_DID?: string;
	PUBLISHER_PDS_URL?: string;
	PUBLISHER_APP_PASSWORD?: string;
	FRESHNESS_MINUTES?: string;
	MAX_EVENTS_PER_RUN?: string;
	MAX_PENDING?: string;
	CANDIDATES_PER_RUN?: string;
	BACKFILL_LIMIT_MICRO_USD?: string;
	AI_WINDOW_LIMIT_MICRO_USD?: string;
	BACKFILL_CANDIDATES_PER_RUN?: string;
	BACKFILL_PUBLISH_PER_RUN?: string;
	AI_CONCURRENCY?: string;
	BACKFILL_MAX_WRITE_BACKLOG?: string;
	PDS_WRITE_POINTS_HOUR?: string;
	PDS_WRITE_POINTS_DAY?: string;
	PUBLISH_PER_RUN?: string;
	SPOILER_RETRO_PER_RUN?: string;
	SPOILER_UPDATES_PER_RUN?: string;
	ALLUVIUM_URL?: string;
	CONSTELLATION_URL?: string;
	RELAY_URL?: string;
	OPTOUT_SUBJECT_DID?: string;
	OPTOUT_HANDLE?: string;
}

export interface AiConfig {
	gatewayId: string;
	monthlyLimitPico: number;
	backfillLimitPico: number;
	windowLimitPico: number;
	maxCallsPerRun: number;
	releaseUnused: boolean;
}

export interface PublisherConfig {
	did: string;
	pdsUrl: string;
	appPassword: string;
}

export interface Config {
	mode: Mode;
	jetstreamUrl: string;
	appviewUrl: string;
	freshnessMs: number;
	maxEventsPerRun: number;
	maxPending: number;
	candidatesPerRun: number;
	backfillCandidatesPerRun: number;
	backfillPublishPerRun: number;
	/** Concurrent AI calls in one wave (Workers allow 6 connections waiting for headers). */
	aiConcurrency: number;
	/** Backfill AI pauses while this many backfill mentions wait to be published. */
	backfillMaxWriteBacklog: number;
	/** Conservative copies of the PDS write limits (5,000 per hour, 35,000 per day). */
	writePoints: { hour: number; day: number };
	/** Mentions created per main run, live first (one applyWrites call, at most 200). */
	publishPerRun: number;
	/** Already-decided rows classified for spoilers per odd-minute job. 0 = off. */
	spoilerRetroPerRun: number;
	/** Published records updated with containsSpoilers: true per main run. 0 = off. */
	spoilerUpdatesPerRun: number;
	ai: AiConfig | null;
	tmdbToken: string | null;
	publisher: PublisherConfig | null;
	/** Sources for blocks and AI preferences. Required whenever AI runs or mentions are published. */
	optOut: OptOutSources;
	/** Reasons the requested mode cannot run. Non-empty means the run does nothing but report. */
	errors: string[];
}

function int(value: string | undefined, fallback: number, min: number, max: number): number {
	if (value === undefined || value.trim() === '') return fallback;
	if (!/^\d+$/.test(value.trim())) return Number.NaN;
	const n = Number(value.trim());
	return n >= min && n <= max ? n : Number.NaN;
}

const DID_RE = /^did:(plc:[a-z2-7]{24}|web:[a-zA-Z0-9.-]+)$/;

export function parseConfig(env: Env): Config {
	const errors: string[] = [];
	const rawMode = (env.MODE ?? 'off').trim();
	const mode = (MODES as readonly string[]).includes(rawMode) ? (rawMode as Mode) : 'off';
	if (rawMode !== mode) errors.push(`MODE must be one of ${MODES.join(', ')}`);

	const jetstreamUrl = (env.JETSTREAM_URL ?? '').trim();
	if (mode !== 'off' && mode !== 'retract' && !/^wss:\/\/[a-z0-9.-]+$/.test(jetstreamUrl)) {
		errors.push('JETSTREAM_URL must be an explicit wss:// host, for example wss://jetstream.us-east.bsky.network');
	}

	const appviewUrl = (env.APPVIEW_URL ?? 'https://public.api.bsky.app').trim().replace(/\/$/, '');

	const freshnessMinutes = int(env.FRESHNESS_MINUTES, 30, 1, 24 * 60);
	const maxEventsPerRun = int(env.MAX_EVENTS_PER_RUN, 60_000, 100, 200_000);
	const maxPending = int(env.MAX_PENDING, 2000, 10, 20_000);
	const candidatesPerRun = int(env.CANDIDATES_PER_RUN, 20, 1, 200);
	const backfillCandidatesPerRun = int(env.BACKFILL_CANDIDATES_PER_RUN, 10, 0, 400);
	const backfillPublishPerRun = int(env.BACKFILL_PUBLISH_PER_RUN, 10, 0, 200);
	const aiConcurrency = int(env.AI_CONCURRENCY, 6, 1, 8);
	const backfillMaxWriteBacklog = int(env.BACKFILL_MAX_WRITE_BACKLOG, 500, 0, 20_000);
	const pointsHour = int(env.PDS_WRITE_POINTS_HOUR, 4800, 700, 5000);
	const pointsDay = int(env.PDS_WRITE_POINTS_DAY, 34500, 3600, 35000);
	const publishPerRun = int(env.PUBLISH_PER_RUN, 25, 1, 200);
	const spoilerRetroPerRun = int(env.SPOILER_RETRO_PER_RUN, 0, 0, 400);
	const spoilerUpdatesPerRun = int(env.SPOILER_UPDATES_PER_RUN, 0, 0, 100);
	for (const [name, v] of [
		['FRESHNESS_MINUTES', freshnessMinutes],
		['MAX_EVENTS_PER_RUN', maxEventsPerRun],
		['MAX_PENDING', maxPending],
		['CANDIDATES_PER_RUN', candidatesPerRun],
		['BACKFILL_CANDIDATES_PER_RUN', backfillCandidatesPerRun],
		['BACKFILL_PUBLISH_PER_RUN', backfillPublishPerRun],
		['AI_CONCURRENCY', aiConcurrency],
		['BACKFILL_MAX_WRITE_BACKLOG', backfillMaxWriteBacklog],
		['PDS_WRITE_POINTS_HOUR', pointsHour],
		['PDS_WRITE_POINTS_DAY', pointsDay],
		['PUBLISH_PER_RUN', publishPerRun],
		['SPOILER_RETRO_PER_RUN', spoilerRetroPerRun],
		['SPOILER_UPDATES_PER_RUN', spoilerUpdatesPerRun]
	] as const) {
		if (Number.isNaN(v)) errors.push(`${name} is out of range`);
	}

	let ai: AiConfig | null = null;
	const needsAi = mode === 'dry-run' || mode === 'live';
	if (needsAi) {
		const gatewayId = (env.AI_GATEWAY_ID ?? '').trim();
		const limitMicro = int(env.AI_MONTHLY_LIMIT_MICRO_USD, Number.NaN, 0, LIVE_MAX_MICRO_USD);
		const backfillMicro = int(env.BACKFILL_LIMIT_MICRO_USD, 0, 0, BACKFILL_MAX_MICRO_USD);
		const windowMicro = int(env.AI_WINDOW_LIMIT_MICRO_USD, WINDOW_MAX_MICRO_USD, 0, WINDOW_MAX_MICRO_USD);
		const maxCallsPerRun = int(env.AI_MAX_CALLS_PER_RUN, 24, 1, 800);
		if (!env.AI) errors.push('AI binding is missing');
		if (gatewayId !== GATEWAY_ID) errors.push(`AI_GATEWAY_ID must be ${GATEWAY_ID}`);
		if (Number.isNaN(limitMicro)) {
			errors.push(`AI_MONTHLY_LIMIT_MICRO_USD is required, an integer from 0 to ${LIVE_MAX_MICRO_USD}`);
		}
		if (Number.isNaN(backfillMicro)) errors.push(`BACKFILL_LIMIT_MICRO_USD must be an integer from 0 to ${BACKFILL_MAX_MICRO_USD}`);
		if (Number.isNaN(windowMicro)) errors.push(`AI_WINDOW_LIMIT_MICRO_USD must be an integer from 0 to ${WINDOW_MAX_MICRO_USD}`);
		if (Number.isNaN(maxCallsPerRun)) errors.push('AI_MAX_CALLS_PER_RUN is out of range');
		if (!env.TMDB_READ_TOKEN) errors.push('TMDB_READ_TOKEN secret is required');
		ai = {
			gatewayId,
			monthlyLimitPico: Math.min(limitMicro, LIVE_MAX_MICRO_USD) * PICO_PER_MICRO,
			backfillLimitPico: Math.min(backfillMicro, BACKFILL_MAX_MICRO_USD) * PICO_PER_MICRO,
			windowLimitPico: Math.min(windowMicro, WINDOW_MAX_MICRO_USD) * PICO_PER_MICRO,
			maxCallsPerRun,
			releaseUnused: (env.AI_RELEASE_UNUSED ?? 'true').trim() !== 'false'
		};
	}

	let publisher: PublisherConfig | null = null;
	const did = (env.PUBLISHER_DID ?? '').trim();
	const pdsUrl = (env.PUBLISHER_PDS_URL ?? '').trim().replace(/\/$/, '');
	const appPassword = env.PUBLISHER_APP_PASSWORD ?? '';
	if (did || pdsUrl || appPassword) {
		if (!DID_RE.test(did)) errors.push('PUBLISHER_DID must be a did:plc or did:web');
		if (!/^https:\/\/[a-z0-9.-]+(:\d+)?$/.test(pdsUrl)) errors.push('PUBLISHER_PDS_URL must be an https origin');
		if (!appPassword) errors.push('PUBLISHER_APP_PASSWORD secret is required');
		publisher = { did, pdsUrl, appPassword };
	}
	if ((mode === 'live' || mode === 'retract') && !publisher) {
		errors.push('PUBLISHER_DID, PUBLISHER_PDS_URL and PUBLISHER_APP_PASSWORD are required');
	}

	// Opt-outs: blockers of this account, and preference overrides naming it or its handle.
	// Always the publisher when one is configured; OPTOUT_SUBJECT_DID only fills in for a
	// dry run without a publisher and must otherwise agree with it.
	const override = (env.OPTOUT_SUBJECT_DID ?? '').trim();
	const subjectDid = publisher?.did || override;
	if (publisher && override && override !== publisher.did) errors.push('OPTOUT_SUBJECT_DID must equal PUBLISHER_DID');
	const handle = (env.OPTOUT_HANDLE ?? 'atmo.watch').trim().toLowerCase();
	const origin = (name: string, value: string | undefined, fallback: string) => {
		const v = (value ?? fallback).trim().replace(/\/$/, '');
		if (!/^https:\/\/[a-z0-9.-]+(:\d+)?$/.test(v)) errors.push(`${name} must be an https origin`);
		return v;
	};
	const optOut: OptOutSources = {
		alluviumUrl: origin('ALLUVIUM_URL', env.ALLUVIUM_URL, 'https://backfill.atmo.tools'),
		constellationUrl: origin('CONSTELLATION_URL', env.CONSTELLATION_URL, 'https://constellation.microcosm.blue'),
		relayUrl: origin('RELAY_URL', env.RELAY_URL, 'https://relay1.us-east.bsky.network'),
		subjectDid,
		entities: [subjectDid.toLowerCase(), handle, `at://${subjectDid}`.toLowerCase()].filter((x) => x.length > 0)
	};
	if ((mode === 'dry-run' || mode === 'live') && !DID_RE.test(subjectDid)) {
		errors.push('OPTOUT_SUBJECT_DID (or PUBLISHER_DID) must name the account whose blockers opt out');
	}
	if (!/^[a-z0-9.-]{1,253}$/.test(handle)) errors.push('OPTOUT_HANDLE must be a handle');

	return {
		mode,
		jetstreamUrl,
		appviewUrl,
		freshnessMs: freshnessMinutes * 60_000,
		maxEventsPerRun,
		maxPending,
		candidatesPerRun,
		backfillCandidatesPerRun,
		backfillPublishPerRun,
		aiConcurrency,
		backfillMaxWriteBacklog,
		writePoints: { hour: pointsHour, day: pointsDay },
		publishPerRun,
		spoilerRetroPerRun,
		spoilerUpdatesPerRun,
		ai,
		tmdbToken: env.TMDB_READ_TOKEN ?? null,
		publisher,
		optOut,
		errors
	};
}
