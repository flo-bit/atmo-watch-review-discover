import { type Candidate, type PostRecord, filterCreate } from './filter';
import { parseTime, postUri } from './util';

export interface RawStream {
	/** Yields raw text frames until closed or the server ends the stream. */
	[Symbol.asyncIterator](): AsyncIterator<string>;
	close(): void;
}

export type ConnectResult =
	| { ok: true; stream: RawStream }
	| { ok: false; reason: 'cursor_too_old' | 'future_cursor' | 'error'; detail?: string };

export interface JetstreamClient {
	connect(cursor: number | null): Promise<ConnectResult>;
}

const DID_RE = /^did:[a-z]+:[a-zA-Z0-9._:%-]{1,256}$/;
const RKEY_RE = /^[a-zA-Z0-9._:~-]{1,512}$/;
const CID_RE = /^[a-z0-9]{8,128}$/;

export interface CommitEvent {
	seq: number;
	did: string;
	rkey: string;
	uri: string;
	operation: 'create' | 'update' | 'delete';
	cid: string | null;
	record: PostRecord | null;
	timeMs: number;
}

/**
 * Parse one frame. Accepts the v2 envelope and a bare payload. Returns null for frames to
 * ignore, and `{ error }` for frames that must stop the run before anything is committed:
 * stream errors and cursor notices (#info FutureCursor or OutdatedCursor), which mean the
 * server did not resume from the requested seq.
 */
export function parseFrame(raw: string): CommitEvent | { error: string } | null {
	let msg: unknown;
	try {
		msg = JSON.parse(raw);
	} catch {
		return null;
	}
	if (!msg || typeof msg !== 'object') return null;
	const m = msg as Record<string, unknown>;
	if (m.$type === 'error' || typeof m.error === 'string') return { error: String(m.error ?? 'error') };
	const p = (m.$type === 'message' ? m.payload : m) as Record<string, unknown> | undefined;
	if (!p || typeof p !== 'object') return null;
	if (p.$type === 'network.bsky.jetstream.subscribeEvents#info') {
		const name = typeof p.name === 'string' ? p.name.slice(0, 50) : 'unknown';
		return { error: `info:${name}` };
	}
	if (p.$type !== undefined && p.$type !== 'network.bsky.jetstream.subscribeEvents#commit') return null;
	if (p.collection !== 'app.bsky.feed.post') return null;
	const seq = p.seq;
	if (typeof seq !== 'number' || !Number.isSafeInteger(seq) || seq < 0) return null;
	const { did, rkey, operation } = p;
	if (typeof did !== 'string' || !DID_RE.test(did)) return null;
	if (typeof rkey !== 'string' || !RKEY_RE.test(rkey)) return null;
	if (operation !== 'create' && operation !== 'update' && operation !== 'delete') return null;
	const cid = typeof p.cid === 'string' && CID_RE.test(p.cid) ? p.cid : null;
	const record = p.record && typeof p.record === 'object' ? (p.record as PostRecord) : null;
	const timeMs = parseTime(p.time) ?? Number.NaN;
	return { seq, did, rkey, uri: postUri(did, rkey), operation, cid, record, timeMs };
}

/** One account cannot flood the AI stage within a flushed batch. */
const MAX_CANDIDATES_PER_DID = 3;

export interface NewCandidate extends Candidate {
	uri: string;
	did: string;
	rkey: string;
	cid: string;
	eventMs: number;
}

/**
 * Accumulates the effects of a contiguous run of events in memory. Later events for the
 * same URI override earlier ones, so a create followed by a delete in one batch nets out.
 */
export class Batch {
	candidates = new Map<string, NewCandidate>();
	invalidations = new Set<string>();
	lastSeq: number | null = null;
	events = 0;
	rejected: Record<string, number> = {};
	private perDid = new Map<string, number>();

	constructor(private readonly freshnessMs: number) {}

	apply(ev: CommitEvent): void {
		this.events++;
		this.lastSeq = ev.seq;
		if (ev.operation === 'create') {
			if (!ev.record || !ev.cid || !Number.isFinite(ev.timeMs)) return this.reject('malformed');
			const res = filterCreate(ev.record, ev.timeMs, this.freshnessMs);
			if (!res.ok) return this.reject(res.reason);
			const n = this.perDid.get(ev.did) ?? 0;
			if (n >= MAX_CANDIDATES_PER_DID && !this.candidates.has(ev.uri)) return this.reject('per_did');
			this.perDid.set(ev.did, n + 1);
			// Keep any earlier invalidation: a recreated URI must still retract an older
			// published version even if the new candidate is later dropped.
			this.candidates.set(ev.uri, { ...res.candidate, uri: ev.uri, did: ev.did, rkey: ev.rkey, cid: ev.cid, eventMs: ev.timeMs });
			return;
		}
		// Updates and deletes always invalidate, whatever the language or age.
		this.candidates.delete(ev.uri);
		this.invalidations.add(ev.uri);
	}

	private reject(reason: string): void {
		this.rejected[reason] = (this.rejected[reason] ?? 0) + 1;
	}

	get dirty(): boolean {
		return this.lastSeq !== null;
	}
}

/** Workers outbound WebSocket client. */
export function workersJetstream(baseUrl: string): JetstreamClient {
	return {
		async connect(cursor) {
			const url = new URL(baseUrl.replace(/^wss:/, 'https:') + '/xrpc/network.bsky.jetstream.subscribeEvents');
			url.searchParams.set('collections', 'app.bsky.feed.post');
			url.searchParams.set('kinds', 'commit');
			if (cursor !== null) url.searchParams.set('cursor', String(cursor));
			let res: Response;
			try {
				res = await fetch(url, {
					headers: { Upgrade: 'websocket', 'Sec-WebSocket-Protocol': 'xrpc.v1.json' },
					redirect: 'manual',
					signal: AbortSignal.timeout(15_000)
				});
			} catch (e) {
				return { ok: false, reason: 'error', detail: String(e).slice(0, 200) };
			}
			const ws = res.webSocket;
			if (res.status !== 101 || !ws) {
				const body = (await res.text().catch(() => '')).slice(0, 500);
				const reason = body.includes('CursorTooOld') ? 'cursor_too_old' : body.includes('FutureCursor') ? 'future_cursor' : 'error';
				return { ok: false, reason, detail: `${res.status} ${body}` };
			}
			ws.accept();
			return { ok: true, stream: wsToStream(ws) };
		}
	};
}

/** Unconsumed frames are bounded by bytes. Exceeding it closes the stream; queued frames are still processed. */
export const MAX_QUEUE_BYTES = 8 * 1024 * 1024;

export function wsToStream(ws: WebSocket): RawStream {
	const queue: string[] = [];
	let queuedBytes = 0;
	let done = false;
	let wake: (() => void) | null = null;
	const decoder = new TextDecoder();
	const notify = () => {
		wake?.();
		wake = null;
	};
	ws.addEventListener('message', (e) => {
		if (done) return;
		const frame = typeof e.data === 'string' ? e.data : decoder.decode(e.data as ArrayBuffer);
		// Length in UTF-16 units times 3 bounds UTF-8 bytes without encoding.
		queuedBytes += frame.length * 3;
		if (queuedBytes > MAX_QUEUE_BYTES) {
			close();
			return;
		}
		queue.push(frame);
		notify();
	});
	ws.addEventListener('close', () => {
		done = true;
		notify();
	});
	ws.addEventListener('error', () => {
		done = true;
		notify();
	});
	function close() {
		if (!done) {
			done = true;
			try {
				ws.close(1000);
			} catch {
				// already closed
			}
		}
		notify();
	}
	return {
		close,
		[Symbol.asyncIterator]() {
			return {
				async next(): Promise<IteratorResult<string>> {
					for (;;) {
						if (queue.length > 0) {
							const value = queue.shift()!;
							queuedBytes -= value.length * 3;
							return { value, done: false };
						}
						if (done) return { value: undefined, done: true };
						await new Promise<void>((r) => (wake = r));
					}
				}
			};
		}
	};
}
