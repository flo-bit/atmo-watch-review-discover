import { describe, expect, it } from 'vitest';
import { REFRESH_MS, loadOptOuts, preferenceVerdict } from '../src/optout';
import { parseConfig } from '../src/config';
import { runOnce } from '../src/run';
import { mentionRkey, postUri } from '../src/util';
import { createDb } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, PUBLISHER, T0, baseEnv, cid, clock, ev, fakeNet } from './helpers';

const quiet = () => {};
const OTHER = 'did:plc:cccccccccccccccccccccccc';
const ENT = new Set([PUBLISHER, 'atmo.watch']);
const pref = (inference: boolean | undefined, scope: Record<string, unknown> = { $type: 'community.lexicon.preference.ai#globalScope' }, extra: Record<string, unknown> = {}) => ({
	$type: 'community.lexicon.preference.ai',
	scope,
	updatedAt: '2026-12-18T00:00:00.000Z',
	preferences: { ...(inference === undefined ? {} : { inference: { allow: inference, updatedAt: '2026-12-18T00:00:00.000Z' } }), ...extra }
});
const deny = () => pref(false);

describe('preference semantics', () => {
	const v = (...records: [string, unknown][]) => preferenceVerdict(records.map(([rkey, value]) => ({ rkey, value })), ENT);

	it('a global inference denial denies; unrelated fields do not', () => {
		expect(v(['self', deny()])).toBe('deny');
		expect(v(['self', pref(true)])).toBe('allow');
		expect(v(['self', pref(undefined, undefined, { training: { allow: false }, embedding: { allow: false }, syntheticContent: { allow: false } })])).toBe('allow');
		// Seen in the snapshot: lowercase scope type, and global scope on a TID key.
		expect(v(['self', pref(false, { $type: 'community.lexicon.preference.ai#globalscope' })])).toBe('deny');
		expect(v(['3abc', deny()])).toBe('deny');
		expect(v(['self', pref(false, { $type: '#globalScope' })])).toBe('deny');
		expect(v(['self', pref(false, { $type: 'COMMUNITY.LEXICON.PREFERENCE.AI#GLOBALSCOPE' })])).toBe('deny');
	});

	it('relevant scoped overrides win over the global default', () => {
		const entity = (allow: boolean, entity: string) => pref(allow, { $type: 'community.lexicon.preference.ai#entityScope', entity });
		const coll = (allow: boolean, collection: string) => pref(allow, { $type: 'community.lexicon.preference.ai#collectionScope', collection });
		expect(v(['self', pref(true)], ['3a', entity(false, 'atmo.watch')])).toBe('deny');
		expect(v(['self', pref(true)], ['3a', entity(false, PUBLISHER)])).toBe('deny');
		expect(v(['self', pref(true)], ['3a', coll(false, 'app.bsky.feed.post')])).toBe('deny');
		expect(v(['self', deny()], ['3a', entity(true, 'atmo.watch')])).toBe('allow');
		expect(v(['self', deny()], ['3a', coll(true, 'app.bsky.feed.post')])).toBe('allow');
		// Overrides for someone or something else never apply.
		expect(v(['self', pref(true)], ['3a', entity(false, 'other.example')])).toBe('allow');
		expect(v(['self', pref(true)], ['3a', coll(false, 'app.bsky.feed.like')])).toBe('allow');
		expect(v(['self', deny()], ['3a', entity(true, 'other.example')])).toBe('deny');
		// Conflicting relevant overrides: a denial wins.
		expect(v(['3a', entity(true, 'atmo.watch')], ['3b', coll(false, 'app.bsky.feed.post')])).toBe('deny');
	});

	it('unreadable relevant values are unknown, never allow', () => {
		expect(v(['self', { scope: { $type: 'community.lexicon.preference.ai#globalScope' }, preferences: { inference: { allow: 'no' } } }])).toBe('unknown');
		expect(v(['self', null])).toBe('unknown');
		expect(v(['3a', pref(false, { $type: 'something.else#scope' })])).toBe('unknown');
		expect(v(['3a', pref(true, { $type: 'something.else#scope' })])).toBe('allow');
		// The self key alone, a missing scope or a lookalike suffix never authorizes a deletion.
		expect(v(['self', pref(false, {})])).toBe('unknown');
		expect(v(['self', { preferences: { inference: { allow: false } } }])).toBe('unknown');
		expect(v(['self', pref(false, { $type: 'evil.example#globalScope' })])).toBe('unknown');
		expect(v(['self', pref(false, { $type: 'community.lexicon.preference.ai#notglobalscope' })])).toBe('unknown');
		expect(v(['3a', pref(false, { $type: 'evil.example#entityScope', entity: 'atmo.watch' })])).toBe('unknown');
		expect(v(['self', deny()], ['3a', null])).toBe('deny');
		// A record without any preference set declares nothing.
		expect(v(['self', { scope: { $type: 'community.lexicon.preference.ai#globalScope' } }])).toBe('allow');
	});
});

function env(over: Record<string, string | undefined> = {}) {
	const { d1, fake } = createDb();
	const { fetch, net } = fakeNet();
	const e = baseEnv(d1, over);
	return { d1, fake, fetch, net, env: e, cfg: parseConfig(e) };
}

describe('loading the sets', () => {
	it('loads complete sets with paginated blocks and caches them between runs', async () => {
		const s = env();
		s.net.prefs = [
			[AUTHOR, 'self', deny()],
			[OTHER, 'self', pref(true)]
		];
		s.net.blockers = ['did:plc:block1aaaaaaaaaaaaaaaaaaa', 'did:plc:block2aaaaaaaaaaaaaaaaaaa', 'did:plc:block3aaaaaaaaaaaaaaaaaaa'];
		s.net.relayExtra = ['did:plc:missingaaaaaaaaaaaaaaaaa'];
		const r = await loadOptOuts(s.d1, s.cfg.optOut, s.fetch, T0);
		expect(r.ok).toBe(true);
		if (!r.ok) return;
		expect([...r.sets.deny].sort()).toEqual([AUTHOR, ...s.net.blockers].sort());
		expect(r.sets.skip.has('did:plc:missingaaaaaaaaaaaaaaaaa')).toBe(true);
		expect(r.sets.deny.has('did:plc:missingaaaaaaaaaaaaaaaaa')).toBe(false);
		expect(r.sets.skip.has(OTHER)).toBe(false);
		const n = s.net.requests.length;
		// Within the refresh interval: no requests.
		expect((await loadOptOuts(s.d1, s.cfg.optOut, s.fetch, T0 + 60_000)).ok).toBe(true);
		expect(s.net.requests.length).toBe(n);
		// After it, the snapshot is unchanged: blocks and relay are read again, the export is not.
		await loadOptOuts(s.d1, s.cfg.optOut, s.fetch, T0 + REFRESH_MS + 1);
		const again = s.net.requests.slice(n);
		expect(again.some((x) => x.includes('/export'))).toBe(false);
		expect(again.some((x) => x.includes('getBacklinks'))).toBe(true);
		expect(again.some((x) => x.includes('listReposByCollection'))).toBe(true);
	});

	it('fails closed on a cut export, an unavailable source or a stale snapshot', async () => {
		for (const set of [
			(n: ReturnType<typeof fakeNet>['net']) => (n.exportCut = true),
			(n: ReturnType<typeof fakeNet>['net']) => (n.optOutStatus.alluvium = 503),
			(n: ReturnType<typeof fakeNet>['net']) => (n.optOutStatus.constellation = 500),
			(n: ReturnType<typeof fakeNet>['net']) => (n.optOutStatus.relay = 429),
			(n: ReturnType<typeof fakeNet>['net']) => (n.snapshotMs = T0 - 5 * 3600_000)
		]) {
			const s = env();
			s.net.prefs = [[AUTHOR, 'self', deny()]];
			set(s.net);
			const r = await loadOptOuts(s.d1, s.cfg.optOut, s.fetch, T0);
			expect(r.ok).toBe(false);
		}
	});

	it('fails closed on truncated or malformed pagination', async () => {
		const cases: [string, (u: URL) => unknown][] = [
			['constellation cursor missing', (u) => (u.host.startsWith('constellation') ? { total: 0, records: [] } : undefined)],
			['constellation cursor not a string', (u) => (u.host.startsWith('constellation') ? { total: 0, records: [], cursor: 5 } : undefined)],
			['constellation cursor repeats', (u) => (u.host.startsWith('constellation') ? { total: 9, records: [], cursor: 'same' } : undefined)],
			['constellation more records than total', (u) => (u.host.startsWith('constellation') ? { total: 0, records: [{ did: AUTHOR }], cursor: null } : undefined)],
			['constellation bad did', (u) => (u.host.startsWith('constellation') ? { total: 1, records: [{ did: 'x' }], cursor: null } : undefined)],
			['relay cursor not a string', (u) => (u.host.startsWith('relay') ? { repos: [], cursor: 7 } : undefined)],
			['relay cursor repeats', (u) => (u.host.startsWith('relay') ? { repos: [{ did: AUTHOR }], cursor: 'same' } : undefined)],
			['relay repos missing', (u) => (u.host.startsWith('relay') ? { cursor: null } : undefined)]
		];
		for (const [name, answer] of cases) {
			const s = env();
			const f = (async (input: RequestInfo | URL, init?: RequestInit) => {
				const body = answer(new URL(String(input)));
				return body === undefined ? s.fetch(input, init) : Response.json(body);
			}) as typeof fetch;
			const r = await loadOptOuts(s.d1, s.cfg.optOut, f, T0);
			expect([name, r.ok]).toEqual([name, false]);
		}
	});

	it('the opt-out subject is the publisher; a different override is a config error', () => {
		expect(env({ OPTOUT_SUBJECT_DID: OTHER }).cfg.errors.join()).toMatch(/OPTOUT_SUBJECT_DID must equal PUBLISHER_DID/);
		expect(env({ OPTOUT_SUBJECT_DID: PUBLISHER }).cfg.optOut.subjectDid).toBe(PUBLISHER);
		expect(env().cfg.optOut.subjectDid).toBe(PUBLISHER);
		expect(env({ MODE: 'dry-run', PUBLISHER_DID: undefined, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined }).cfg.errors.join()).toMatch(/OPTOUT_SUBJECT_DID/);
	});

	it('a cached set whose snapshot went stale is not reused', async () => {
		const s = env();
		s.net.snapshotMs = T0;
		expect((await loadOptOuts(s.d1, s.cfg.optOut, s.fetch, T0)).ok).toBe(true);
		s.net.optOutStatus.alluvium = 503;
		expect((await loadOptOuts(s.d1, s.cfg.optOut, s.fetch, T0 + 4 * 3600_000 + 1)).ok).toBe(false);
	});
});

// ---------------------------------------------------------------- pipeline

function setup(over: Record<string, string | undefined> = {}, ai = new FakeAi()) {
	const { d1, fake } = createDb();
	const { fetch, net } = fakeNet();
	const e = baseEnv(d1, over);
	const js = new FakeJetstream([]);
	return {
		d1,
		fake,
		net,
		ai,
		js,
		env: e,
		main: (now = clock()) => runOnce(e, { jetstream: js, ai, fetch, now, log: quiet })
	};
}

type S = ReturnType<typeof setup>;

async function seed(s: S, rkey: string, status: string, opts: { did?: string; source?: string; stage?: number; spoilers?: number | null; writeState?: string | null } = {}) {
	const d = opts.did ?? AUTHOR;
	const uri = postUri(d, rkey);
	const c = cid();
	s.fake.sqlite
		.prepare(
			`INSERT INTO posts (uri, did, rkey, cid, status, stage, text, subject_created_at, event_ms, updated_at, source, bf_rank, tmdb_id, sentiment, record_created_at, spoilers, write_state)
			 VALUES (?, ?, ?, ?, ?, ?, ?, '2024-01-01T00:00:00.000Z', ?, 0, ?, 1, 346648, 80, '2026-12-18T01:00:00.000Z', ?, ?)`
		)
		.run(uri, d, rkey, c, status, opts.stage ?? 0, status === 'pending' ? 'Watched Paddington 2, loved this film' : null, T0 - 60_000, opts.source ?? 'live', opts.spoilers ?? null, opts.writeState ?? null);
	s.net.posts.set(uri, { cid: c, did: d, text: 'Watched Paddington 2, loved this film' });
	const key = `${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(uri)}`;
	if (status === 'published' || opts.writeState === 'sent') {
		s.net.pdsRecords.set(key, { $type: 'watch.atmo.movie.mention', subject: { uri, cid: c }, author: d, tmdbId: 346648 });
	}
	return { uri, key };
}

const statusOf = (s: S, uri: string) => s.fake.query<{ status: string; reason: string | null }>('SELECT status, reason FROM posts WHERE uri = ?', uri)[0];

describe('opt-outs in the pipeline', () => {
	it('a denied author is never sent to AI, live or backfill, and other authors still are', async () => {
		const s = setup({ BACKFILL_LIMIT_MICRO_USD: '10000000' });
		s.net.prefs = [[AUTHOR, 'self', deny()]];
		const okCid = cid();
		s.js.frames = [ev({ seq: 1, rkey: 'live' }), ev({ seq: 2, rkey: 'ok', did: OTHER, cid: okCid })];
		s.net.posts.set(postUri(OTHER, 'ok'), { cid: okCid, did: OTHER });
		await seed(s, 'bf', 'pending', { source: 'backfill' });
		await s.main();
		expect(s.fake.query<{ did: string; status: string }>("SELECT did, status FROM posts WHERE did = ?", AUTHOR).every((r) => r.status === 'rejected')).toBe(true);
		expect(s.fake.query<{ n: number }>("SELECT count(*) AS n FROM posts WHERE did = ? AND status = 'published'", OTHER)[0].n).toBe(1);
		// Only OTHER's post reached the model: one Clef and one Clairic call.
		expect(s.ai.calls.length).toBe(2);
	});

	it('a denial retracts every existing association, including inactive authors and backfill', async () => {
		const s = setup();
		const a = await seed(s, 'a', 'published');
		const b = await seed(s, 'b', 'published', { source: 'backfill' });
		const c = await seed(s, 'c', 'publishing', { writeState: 'sent' });
		const d = await seed(s, 'd', 'publishing');
		const keep = await seed(s, 'k', 'published', { did: OTHER });
		s.net.prefs = [[AUTHOR, 'self', deny()]];
		const r = await s.main();
		expect(r.optOut).toMatchObject({ available: true, toRetract: 3, dropped: 1 });
		for (const x of [a, b, c]) expect(s.net.pdsRecords.has(x.key)).toBe(false);
		expect(s.net.pdsRecords.has(keep.key)).toBe(true);
		expect(statusOf(s, d.uri)).toEqual({ status: 'rejected', reason: 'opted_out' });
		expect(s.net.applyCalls).toBe(0);
		expect(s.fake.query("SELECT * FROM posts WHERE did = ? AND status IN ('published', 'publishing', 'retract', 'pending')", AUTHOR)).toEqual([]);
	});

	it('blocking the publisher retracts everything and nothing is published while blocked', async () => {
		const s = setup();
		const a = await seed(s, 'a', 'published');
		s.net.blockers = [AUTHOR];
		await s.main();
		expect(s.net.pdsRecords.has(a.key)).toBe(false);
		// A new candidate from the same author while still blocked.
		s.js.frames = [ev({ seq: 1, rkey: 'new' })];
		await s.main(clock(T0 + 200_000));
		expect(s.ai.calls.length).toBe(0);
		expect(s.net.applyCalls).toBe(0);
		expect(s.fake.query("SELECT value->>'uri' AS uri FROM live_pages, json_each(items) WHERE kind = 'seen'"))
			.toEqual([{ uri: postUri(AUTHOR, 'new') }]);
		expect(s.fake.query('SELECT * FROM posts')).toHaveLength(0);
	});

	it('when the sets are unavailable: no AI, no publishing, no opt-out deletes; ingest and retractions continue', async () => {
		const s = setup({ BACKFILL_LIMIT_MICRO_USD: '10000000', SPOILER_RETRO_PER_RUN: '10', SPOILER_UPDATES_PER_RUN: '10' });
		s.net.optOutStatus.alluvium = 503;
		const pub = await seed(s, 'p', 'published', { spoilers: 1 });
		await seed(s, 'q', 'publishing');
		await seed(s, 'bf', 'pending', { source: 'backfill' });
		const gone = await seed(s, 'r', 'published');
		s.fake.sqlite.prepare("UPDATE posts SET status = 'retract' WHERE uri = ?").run(gone.uri);
		s.js.frames = [ev({ seq: 1, rkey: 'live' })];
		const r = await s.main();
		expect(r.optOut).toMatchObject({ available: false });
		expect(s.ai.calls.length).toBe(0);
		expect(s.net.applyCalls).toBe(0);
		expect(s.net.putCalls.length).toBe(0);
		expect(r.events).toBe(1);
		expect(s.net.pdsRecords.has(gone.key)).toBe(false);
		expect(s.net.pdsRecords.has(pub.key)).toBe(true);
	});

	it('rolls back both denial statements and fails closed if the second fails', async () => {
		const s = setup({ BACKFILL_LIMIT_MICRO_USD: '10000000', SPOILER_RETRO_PER_RUN: '10', SPOILER_UPDATES_PER_RUN: '10' });
		const pub = await seed(s, 'pub', 'published', { source: 'backfill' });
		await seed(s, 'post', 'pending', { did: OTHER });
		await seed(s, 'publish', 'publishing', { did: OTHER });
		await seed(s, 'spoiler', 'published', { did: OTHER, spoilers: 1 });
		s.net.blockers = [AUTHOR];
		s.fake.beforeStatement = (sql) => {
			if (sql.includes("SET status = 'rejected'")) throw new Error('D1 unavailable');
		};
		await s.main();
		expect(statusOf(s, pub.uri).status).toBe('published');
		expect(s.ai.calls).toHaveLength(0);
		expect(s.net.applyCalls).toBe(0);
		expect(s.net.putCalls).toHaveLength(0);
		expect(s.net.pdsRecords.has(pub.key)).toBe(true);
	});

	it('an unknown author (listed by the relay, missing from the snapshot) is skipped but not retracted', async () => {
		const s = setup();
		const a = await seed(s, 'a', 'published', { spoilers: 1 });
		const q = await seed(s, 'q', 'publishing');
		s.net.relayExtra = [AUTHOR];
		await s.main();
		expect(s.net.pdsRecords.has(a.key)).toBe(true);
		expect(statusOf(s, q.uri).status).toBe('publishing');
		expect(s.net.applyCalls).toBe(0);
	});

	it('retractions survive exhausted delete points and a 429, and finish later', async () => {
		const s = setup();
		const keys = [];
		for (let i = 0; i < 5; i++) keys.push((await seed(s, `a${i}`, 'published')).key);
		s.net.prefs = [[AUTHOR, 'self', deny()]];
		s.fake.sqlite.exec(`INSERT INTO write_points (minute, points) VALUES (${Math.floor(T0 / 60_000)}, 4800)`);
		await s.main();
		expect(keys.every((k) => s.net.pdsRecords.has(k))).toBe(true);
		expect(s.fake.query<{ n: number }>("SELECT count(*) AS n FROM posts WHERE status = 'retract'")[0].n).toBe(5);
		await s.main(clock(T0 + 62 * 60_000));
		expect(keys.every((k) => !s.net.pdsRecords.has(k))).toBe(true);
		expect(s.fake.query<{ n: number }>('SELECT count(*) AS n FROM posts')[0].n).toBe(0);
	});

	it('a later re-delivery of an opted-out post does not republish it', async () => {
		const s = setup();
		const c = cid();
		const f = ev({ seq: 1, rkey: 'a', cid: c });
		s.js.frames = [f];
		s.net.posts.set(postUri(AUTHOR, 'a'), { cid: c, did: AUTHOR });
		s.net.prefs = [[AUTHOR, 'self', deny()]];
		await s.main();
		s.js.frames = [f];
		await s.main(clock(T0 + 3600_000));
		expect(s.ai.calls.length).toBe(0);
		expect(s.net.applyCalls).toBe(0);
	});

	it('a dry-run decision of an opted-out author is not published on switching to live', async () => {
		const s = setup();
		const d = await seed(s, 'd', 'dry_run', { source: 'backfill' });
		s.net.prefs = [[AUTHOR, 'self', deny()]];
		await s.main();
		expect(statusOf(s, d.uri).status).toBe('rejected');
		expect(s.net.applyCalls).toBe(0);
	});

	it('scales to thousands of denied authors in a constant number of statements', async () => {
		const s = setup();
		s.net.prefs = Array.from({ length: 3000 }, (_, i) => [`did:plc:${String(i).padStart(24, 'x')}`, 'self', deny()] as [string, string, unknown]);
		s.net.prefs.push([AUTHOR, 'self', deny()]);
		const a = await seed(s, 'a', 'published');
		let statements = 0;
		s.fake.beforeStatement = () => statements++;
		const r = await s.main();
		s.fake.beforeStatement = undefined;
		expect(r.optOut).toMatchObject({ deny: 3001, toRetract: 1 });
		expect(s.net.pdsRecords.has(a.key)).toBe(false);
		expect(statements).toBeLessThan(60);
	});
});
