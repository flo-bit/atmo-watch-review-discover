import { MENTION_COLLECTION, type PublisherConfig } from './config';
import { isAtprotoDatetime } from './filter';

export interface MentionRecord {
	$type: typeof MENTION_COLLECTION;
	subject: { uri: string; cid: string };
	author: string;
	subjectCreatedAt: string;
	tmdbId: number;
	sentiment?: number;
	containsSpoilers?: boolean;
	createdAt: string;
}

const POST_URI_RE = /^at:\/\/(did:[a-z]+:[a-zA-Z0-9._:%-]+)\/app\.bsky\.feed\.post\/([a-zA-Z0-9._:~-]+)$/;

/** Build and validate a mention record. Throws on anything that would violate the Lexicon. */
export function buildMention(input: {
	uri: string;
	cid: string;
	subjectCreatedAt: string;
	tmdbId: number;
	sentiment: number | null;
	recordCreatedAt: string;
	publisherDid: string;
	spoilers?: boolean | null;
}): MentionRecord {
	const m = input.uri.match(POST_URI_RE);
	if (!m) throw new Error('subject uri is not a post uri');
	const author = m[1];
	if (author === input.publisherDid) throw new Error('refusing to publish a mention of the publisher account');
	if (!/^[a-z0-9]{8,128}$/.test(input.cid)) throw new Error('invalid cid');
	if (!isAtprotoDatetime(input.subjectCreatedAt)) throw new Error('invalid subjectCreatedAt');
	if (!isAtprotoDatetime(input.recordCreatedAt)) throw new Error('invalid createdAt');
	if (!Number.isSafeInteger(input.tmdbId) || input.tmdbId < 1) throw new Error('invalid tmdbId');
	const record: MentionRecord = {
		$type: MENTION_COLLECTION,
		subject: { uri: input.uri, cid: input.cid },
		author,
		subjectCreatedAt: input.subjectCreatedAt,
		tmdbId: input.tmdbId,
		createdAt: input.recordCreatedAt
	};
	if (input.sentiment !== null) {
		if (!Number.isInteger(input.sentiment) || input.sentiment < -100 || input.sentiment > 100) {
			throw new Error('invalid sentiment');
		}
		record.sentiment = input.sentiment;
	}
	if (input.spoilers === true || input.spoilers === false) record.containsSpoilers = input.spoilers;
	return record;
}

export interface Session {
	did: string;
	accessJwt: string;
	pdsUrl: string;
	/** Access token expiry in ms, from the JWT exp claim. */
	expMs: number;
}

/** Read exp from a JWT without verifying it (the PDS verifies). */
export function jwtExpMs(jwt: string): number {
	try {
		const payload = jwt.split('.')[1] ?? '';
		const json = JSON.parse(atob(payload.replace(/-/g, '+').replace(/_/g, '/')));
		return typeof json.exp === 'number' ? json.exp * 1000 : 0;
	} catch {
		return 0;
	}
}

export class PublisherError extends Error {
	constructor(
		message: string,
		readonly status = 0,
		/** For 429: when the PDS says the limit resets, in ms since epoch, if given. */
		readonly resetAtMs: number | null = null,
		/** The request definitely did not apply (4xx other than 408/429, or a clear error body). */
		readonly definite = false
	) {
		super(message);
	}
}

function resetAt(res: Response): number | null {
	const reset = Number(res.headers.get('ratelimit-reset'));
	if (Number.isFinite(reset) && reset > 1e9) return reset * 1000;
	const after = Number(res.headers.get('retry-after'));
	if (Number.isFinite(after) && after >= 0) return Date.now() + after * 1000;
	return null;
}

/** Every request to PDS and identity services refuses redirects; a 3xx is an error. */
async function noRedirect(fetcher: typeof fetch, url: string | URL, init: RequestInit = {}): Promise<Response> {
	const res = await fetcher(url, { ...init, redirect: 'manual' });
	if (res.status >= 300 && res.status < 400) {
		await res.body?.cancel();
		throw new PublisherError(`refusing redirect from ${new URL(String(url)).host}`, res.status);
	}
	return res;
}

async function readJson(res: Response): Promise<Record<string, unknown>> {
	try {
		return (await res.json()) as Record<string, unknown>;
	} catch {
		return {};
	}
}

/** Resolve the DID document and return its atproto PDS endpoint. */
export async function resolvePds(did: string, fetcher: typeof fetch): Promise<string | null> {
	let url: string;
	if (did.startsWith('did:plc:')) url = `https://plc.directory/${did}`;
	else if (did.startsWith('did:web:')) url = `https://${did.slice('did:web:'.length)}/.well-known/did.json`;
	else return null;
	const res = await noRedirect(fetcher, url, { signal: AbortSignal.timeout(8000) });
	if (!res.ok) return null;
	const doc = await readJson(res);
	if (doc.id !== did) return null;
	const services = Array.isArray(doc.service) ? (doc.service as Record<string, unknown>[]) : [];
	const pds = services.find((s) => s.id === '#atproto_pds' || s.id === `${did}#atproto_pds`);
	return typeof pds?.serviceEndpoint === 'string' ? pds.serviceEndpoint.replace(/\/$/, '') : null;
}

/**
 * Log in and verify that the session belongs to the expected DID and that the DID
 * document names the configured PDS. Any mismatch refuses to publish.
 */
export async function login(cfg: PublisherConfig, fetcher: typeof fetch = fetch): Promise<Session> {
	const pds = await resolvePds(cfg.did, fetcher);
	if (pds !== cfg.pdsUrl) throw new PublisherError(`DID document PDS ${pds ?? 'unknown'} does not match PUBLISHER_PDS_URL`);
	const res = await noRedirect(fetcher, `${cfg.pdsUrl}/xrpc/com.atproto.server.createSession`, {
		method: 'POST',
		headers: { 'content-type': 'application/json' },
		body: JSON.stringify({ identifier: cfg.did, password: cfg.appPassword }),
		signal: AbortSignal.timeout(10_000)
	});
	const body = await readJson(res);
	if (!res.ok) throw new PublisherError(`createSession failed: ${res.status} ${String(body.error ?? '')}`);
	if (body.did !== cfg.did) throw new PublisherError('session DID does not match PUBLISHER_DID');
	if (typeof body.accessJwt !== 'string') throw new PublisherError('createSession returned no access token');
	return { did: cfg.did, accessJwt: body.accessJwt, pdsUrl: cfg.pdsUrl, expMs: jwtExpMs(body.accessJwt) };
}

/**
 * POST to the publisher's PDS. Any non-2xx status, and any 2xx body that is not a JSON
 * object (an HTML error page, a proxy page, truncated JSON), is an error, so the caller
 * keeps its tracking row and retries.
 */
async function xrpc(session: Session, method: string, body: unknown, fetcher: typeof fetch): Promise<Record<string, unknown>> {
	const res = await noRedirect(fetcher, `${session.pdsUrl}/xrpc/${method}`, {
		method: 'POST',
		headers: { 'content-type': 'application/json', authorization: `Bearer ${session.accessJwt}` },
		body: JSON.stringify(body),
		signal: AbortSignal.timeout(10_000)
	});
	const text = await res.text().catch(() => null);
	let json: unknown = null;
	try {
		json = text === null ? null : JSON.parse(text);
	} catch {
		json = null;
	}
	const obj = json && typeof json === 'object' && !Array.isArray(json) ? (json as Record<string, unknown>) : null;
	if (!res.ok) {
		// 400 with an XRPC error body means the PDS rejected the request before writing.
		const definite = res.status === 400 && typeof obj?.error === 'string';
		throw new PublisherError(`${method} failed: ${res.status} ${String(obj?.error ?? '')}`, res.status, res.status === 429 ? resetAt(res) : null, definite);
	}
	if (!obj) throw new PublisherError(`${method} returned ${res.status} without a JSON object`);
	return obj;
}

/**
 * Create several mentions in one commit. Create never overwrites: if any rkey already
 * exists the whole commit is refused, so a retry after an unknown outcome cannot clobber
 * anything. The response must list one valid create result per write, in order.
 */
export async function applyMentionCreates(
	session: Session,
	writes: { rkey: string; record: MentionRecord }[],
	fetcher: typeof fetch = fetch
): Promise<void> {
	if (writes.length === 0 || writes.length > 200) throw new Error('applyWrites takes 1 to 200 writes');
	const res = await xrpc(
		session,
		'com.atproto.repo.applyWrites',
		{
			repo: session.did,
			validate: false,
			writes: writes.map((w) => ({ $type: 'com.atproto.repo.applyWrites#create', collection: MENTION_COLLECTION, rkey: w.rkey, value: w.record }))
		},
		fetcher
	);
	const results = res.results;
	if (!Array.isArray(results) || results.length !== writes.length) throw new PublisherError('applyWrites response has no matching results');
	results.forEach((r, i) => {
		const x = r as { uri?: unknown; cid?: unknown } | null;
		if (x?.uri !== `at://${session.did}/${MENTION_COLLECTION}/${writes[i].rkey}`) throw new PublisherError('applyWrites result names a different record');
		if (typeof x.cid !== 'string' || !RECORD_CID_RE.test(x.cid)) throw new PublisherError('applyWrites result has no valid cid');
	});
}

export type ExistingRecord = { state: 'absent' } | { state: 'present'; value: Record<string, unknown>; cid: string | null };

/**
 * Read one mention from the publisher's own repo. Throws on anything other than a clear
 * record or a clear RecordNotFound, so an unknown state is never mistaken for absence.
 */
export async function getMention(session: Session, rkey: string, fetcher: typeof fetch = fetch): Promise<ExistingRecord> {
	const url = new URL(`${session.pdsUrl}/xrpc/com.atproto.repo.getRecord`);
	url.searchParams.set('repo', session.did);
	url.searchParams.set('collection', MENTION_COLLECTION);
	url.searchParams.set('rkey', rkey);
	const res = await noRedirect(fetcher, url, { signal: AbortSignal.timeout(8000) });
	const body = await readJson(res);
	if (res.status === 400 && body.error === 'RecordNotFound') return { state: 'absent' };
	if (!res.ok) throw new PublisherError(`getRecord failed: ${res.status}`, res.status, res.status === 429 ? resetAt(res) : null);
	const value = body.value;
	if (body.uri !== `at://${session.did}/${MENTION_COLLECTION}/${rkey}` || !value || typeof value !== 'object' || Array.isArray(value)) {
		throw new PublisherError('getRecord returned an unexpected record');
	}
	const cid = typeof body.cid === 'string' && RECORD_CID_RE.test(body.cid) ? body.cid : null;
	return { state: 'present', value: value as Record<string, unknown>, cid };
}

/** Syntactic check for a CIDv1 dag-cbor sha2-256 in base32 ("bafyrei..."), as PDSes return for records. */
const RECORD_CID_RE = /^bafyrei[a-z2-7]{52}$/;

/**
 * Idempotent create-or-replace at a deterministic rkey, always in the publisher's own repo.
 * The response must name exactly the record written and carry a well-formed record CID.
 * The CID is not recomputed locally (that needs a DAG-CBOR encoder), only checked for shape.
 */
export async function putMention(session: Session, rkey: string, record: MentionRecord, fetcher: typeof fetch = fetch) {
	const res = await xrpc(
		session,
		'com.atproto.repo.putRecord',
		{ repo: session.did, collection: MENTION_COLLECTION, rkey, record, validate: false },
		fetcher
	);
	const expectedUri = `at://${session.did}/${MENTION_COLLECTION}/${rkey}`;
	if (res.uri !== expectedUri) throw new PublisherError('putRecord response names a different record');
	if (typeof res.cid !== 'string' || !RECORD_CID_RE.test(res.cid)) throw new PublisherError('putRecord response has no valid cid');
}

/**
 * Replace an existing mention only if it is still exactly the version `swapCid` (compare
 * and swap). If the record changed or no longer exists the PDS refuses with InvalidSwap, so
 * this never creates a record and never overwrites one we did not read.
 */
export async function swapMention(
	session: Session,
	rkey: string,
	record: Record<string, unknown>,
	swapCid: string,
	fetcher: typeof fetch = fetch
): Promise<void> {
	if (!RECORD_CID_RE.test(swapCid)) throw new Error('invalid swap cid');
	const res = await xrpc(
		session,
		'com.atproto.repo.putRecord',
		{ repo: session.did, collection: MENTION_COLLECTION, rkey, record, validate: false, swapRecord: swapCid },
		fetcher
	);
	const expectedUri = `at://${session.did}/${MENTION_COLLECTION}/${rkey}`;
	if (res.uri !== expectedUri) throw new PublisherError('putRecord response names a different record');
	if (typeof res.cid !== 'string' || !RECORD_CID_RE.test(res.cid)) throw new PublisherError('putRecord response has no valid cid');
}

/** Idempotent: deleting a missing record succeeds. An empty JSON object is a valid response. */
export async function deleteMention(session: Session, rkey: string, fetcher: typeof fetch = fetch) {
	await xrpc(session, 'com.atproto.repo.deleteRecord', { repo: session.did, collection: MENTION_COLLECTION, rkey }, fetcher);
}

const RKEY_RE = /^[a-zA-Z0-9._:~-]{1,512}$/;

/**
 * List mention rkeys from the publisher's own repo (authoritative, used for shutdown).
 * Throws unless the response is well-formed and every record is in the expected repo
 * and collection, so a malformed 200 can never look like "nothing left".
 */
export async function listMentionRkeys(session: Session, limit: number, fetcher: typeof fetch = fetch): Promise<string[]> {
	const url = new URL(`${session.pdsUrl}/xrpc/com.atproto.repo.listRecords`);
	url.searchParams.set('repo', session.did);
	url.searchParams.set('collection', MENTION_COLLECTION);
	url.searchParams.set('limit', String(limit));
	const res = await noRedirect(fetcher, url, {
		headers: { authorization: `Bearer ${session.accessJwt}` },
		signal: AbortSignal.timeout(10_000)
	});
	if (!res.ok) throw new PublisherError(`listRecords failed: ${res.status}`, res.status);
	let body: unknown;
	try {
		body = await res.json();
	} catch {
		throw new PublisherError('listRecords returned invalid JSON');
	}
	const records = (body as { records?: unknown } | null)?.records;
	if (!Array.isArray(records)) throw new PublisherError('listRecords response has no records array');
	const prefix = `at://${session.did}/${MENTION_COLLECTION}/`;
	return records.map((r) => {
		const uri = (r as { uri?: unknown } | null)?.uri;
		const rkey = typeof uri === 'string' && uri.startsWith(prefix) ? uri.slice(prefix.length) : '';
		if (!RKEY_RE.test(rkey)) throw new PublisherError('listRecords returned an unexpected record');
		return rkey;
	});
}
