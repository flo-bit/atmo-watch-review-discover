import type { PostRow } from './db';
import type { NewCandidate } from './jetstream';
import { utf8Bytes } from './util';

export const PENDING_TTL_MS = 24 * 3600_000;
export const TOMBSTONE_TTL_MS = 6 * 3600_000;

// Only the fields needed to resume a live decision. TMDB retries stay in posts,
// where the spoiler fallback can find them even when live inference is paused.
export type Pending = Pick<PostRow, 'uri' | 'cid' | 'did' | 'rkey' | 'subject_created_at' | 'event_ms' |
	'text' | 'link_title' | 'stage' | 'attempts' | 'next_at' | 'sentiment' | 'title' | 'year' | 'spoilers'>;
type Seen = { uri: string; cid: string; until: number };
type Item = Pending | Seen;
type Kind = 'pending' | 'seen';
interface Page {
	id: number;
	kind: Kind;
	items: Map<string, Item>;
	bytes: number;
}

// Store exact keys, not a probabilistic filter. Append to the newest page; this
// keeps both newest-first work and oldest-first expiry local. Only dirty pages
// are written. A failed commit MUST discard this in-memory copy.
const PAGE_BYTES = 192 * 1024;
// Additional guard for unusually large or escape-heavy posts and prolonged bursts.
// Never evict a live dedup key to make room for a new candidate.
const MAX_BYTES = 12 * 1024 * 1024;
export class LiveQueue {
	private byUri = new Map<string, Page>();
	private tail = new Map<Kind, Page>();
	private dirty = new Set<Page>();
	private lastId = 0;
	private bytes = 0;
	expired = 0;
	readonly pending = new Map<string, Pending>();

	static async load(db: D1Database, now: number): Promise<LiveQueue> {
		const q = new LiveQueue();
		for (;;) {
			const pages = await db.prepare('SELECT * FROM live_pages WHERE id > ?1 ORDER BY id LIMIT 16')
				.bind(q.lastId).all<{ id: number; kind: Kind; items: string }>();
			for (const { id, kind, items } of pages.results) {
				const page: Page = { id, kind, bytes: utf8Bytes(items), items: new Map() };
				q.bytes += page.bytes;
				q.lastId = id;
				q.tail.set(kind, page);
				for (const row of JSON.parse(items) as Item[]) {
					if (q.byUri.has(row.uri)) throw new Error('duplicate live queue entry');
					if ('until' in row ? row.until < now : row.event_ms < now - PENDING_TTL_MS) {
						if (!('until' in row)) q.expired++;
						q.dirty.add(page);
						continue;
					}
					page.items.set(row.uri, row);
					q.byUri.set(row.uri, page);
					if (!('until' in row)) q.pending.set(row.uri, row);
				}
			}
			if (pages.results.length < 16) return q;
		}
	}

	remove(uri: string, keepCid?: string): boolean {
		const page = this.byUri.get(uri);
		if (!page || page.items.get(uri)!.cid === keepCid) return false;
		page.items.delete(uri);
		this.byUri.delete(uri);
		this.pending.delete(uri);
		this.dirty.add(page);
		return true;
	}

	has(uri: string): boolean {
		return this.byUri.has(uri);
	}

	add(c: NewCandidate): boolean {
		return this.append('pending', {
			uri: c.uri, cid: c.cid, did: c.did, rkey: c.rkey, subject_created_at: c.subjectCreatedAt,
			event_ms: c.eventMs, text: c.text, link_title: c.linkTitle, stage: 0, attempts: 0,
			next_at: 0, sentiment: null, title: null, year: null, spoilers: null
		});
	}

	private append(kind: Kind, row: Item): boolean {
		const bytes = utf8Bytes(JSON.stringify(row)) + 1;
		if (kind === 'pending' && this.bytes + bytes > MAX_BYTES) return false;
		this.bytes += bytes;
		let page = this.tail.get(kind);
		if (!page || page.bytes + bytes > PAGE_BYTES) {
			page = { id: ++this.lastId, kind, bytes: 2, items: new Map() };
			this.tail.set(kind, page);
		}
		page.bytes += bytes;
		page.items.set(row.uri, row);
		this.byUri.set(row.uri, page);
		if (!('until' in row)) this.pending.set(row.uri, row);
		this.dirty.add(page);
		return true;
	}

	reject(row: Pending, now: number): void {
		this.remove(row.uri);
		this.append('seen', { uri: row.uri, cid: row.cid, until: now + TOMBSTONE_TTL_MS });
	}

	changed(row: Pending): void {
		this.dirty.add(this.byUri.get(row.uri)!);
	}

	changes(db: D1Database): D1PreparedStatement[] {
		const stmts = [...this.dirty].map((page) => page.items.size === 0
			? db.prepare('DELETE FROM live_pages WHERE id = ?1').bind(page.id)
			: db.prepare(`INSERT INTO live_pages VALUES (?1, ?2, ?3) ON CONFLICT(id) DO UPDATE SET items = excluded.items`)
				.bind(page.id, page.kind, JSON.stringify([...page.items.values()])));
		this.dirty.clear();
		return stmts;
	}
}
