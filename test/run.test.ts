import { describe, expect, it } from 'vitest';
import { budgetStatus } from '../src/budget';
import { acquireLease, getCheckpoint } from '../src/db';
import { runOnce } from '../src/run';
import { mentionRkey, postUri } from '../src/util';
import { createDb } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, PUBLISHER, T0, baseEnv, cid, clock, ev, fakeNet } from './helpers';

const URI = (rkey: string) => postUri(AUTHOR, rkey);
const quiet = () => {};

function setup(frames: string[], opts: { ai?: FakeAi; env?: Record<string, string | undefined>; net?: Parameters<typeof fakeNet>[0] } = {}) {
	const { d1, fake } = createDb();
	const js = new FakeJetstream(frames);
	const ai = opts.ai ?? new FakeAi();
	const { fetch, net } = fakeNet(opts.net);
	const env = baseEnv(d1, opts.env);
	const run = (o: { now?: () => number; token?: string } = {}) =>
		runOnce(env, { jetstream: js, ai, fetch, now: o.now ?? clock(), log: quiet, token: o.token });
	return { d1, fake, js, ai, net, env, run };
}

function postRows(fake: ReturnType<typeof createDb>['fake']) {
	return fake.query<{ uri: string; status: string; cid: string; text: string | null; reason: string | null }>(
		'SELECT uri, status, cid, text, reason FROM posts ORDER BY uri'
	);
}

describe('ingest and checkpoint', () => {
	it('stores only candidates and advances the checkpoint to the last handled seq', async () => {
		const frames = [
			ev({ seq: 10, rkey: 'a' }),
			ev({ seq: 11, rkey: 'b', text: 'nice weather' }),
			ev({ seq: 12, rkey: 'c', langs: ['ja'] }),
			ev({ seq: 13, rkey: 'd', reply: true })
		];
		const { d1, fake, run } = setup(frames, { env: { MODE: 'ingest' } });
		const report = await run();
		expect(report.events).toBe(4);
		expect(await getCheckpoint(d1)).toBe(13);
		const rows = postRows(fake);
		expect(rows.map((r) => r.uri)).toEqual([URI('a')]);
		expect(rows[0].status).toBe('pending');
	});

	it('resumes with an inclusive cursor and does not reprocess the checkpoint event', async () => {
		const frames = [ev({ seq: 10, rkey: 'a' }), ev({ seq: 11, rkey: 'b' })];
		const { js, fake, run } = setup(frames, { env: { MODE: 'ingest' } });
		await run();
		js.frames.push(ev({ seq: 12, rkey: 'c' }));
		const second = await run();
		expect(js.connects).toEqual([null, 11]);
		expect(second.events).toBe(1);
		expect(postRows(fake).length).toBe(3);
	});

	it('duplicate delivery is idempotent', async () => {
		const f = ev({ seq: 10, rkey: 'a' });
		const { fake, run } = setup([f, f, f], { env: { MODE: 'ingest' } });
		await run();
		expect(postRows(fake).length).toBe(1);
	});

	it('a failed flush commits nothing and the batch is replayed next run', async () => {
		const frames = [ev({ seq: 10, rkey: 'a' }), ev({ seq: 11, rkey: 'b' })];
		const { d1, fake, run } = setup(frames, { env: { MODE: 'ingest' } });
		fake.beforeStatement = (sql) => {
			if (sql.includes('INTO checkpoint')) throw new Error('D1 timeout');
		};
		const r1 = await run();
		expect(r1.stopped).toBe('flush_failed');
		expect(await getCheckpoint(d1)).toBeNull();
		expect(postRows(fake).length).toBe(0);
		fake.beforeStatement = undefined;
		await run();
		expect(await getCheckpoint(d1)).toBe(11);
		expect(postRows(fake).length).toBe(2);
	});

	it('a dropped connection keeps partial progress', async () => {
		const frames = Array.from({ length: 6 }, (_, i) => ev({ seq: 100 + i, rkey: `r${i}` }));
		const { d1, js, run } = setup(frames, { env: { MODE: 'ingest' } });
		js.dropAfter = 3;
		await run();
		expect(await getCheckpoint(d1)).toBe(102);
		await run();
		expect(js.connects.at(-1)).toBe(102);
		expect(await getCheckpoint(d1)).toBe(105);
	});

	it('bounds work per run with MAX_EVENTS_PER_RUN', async () => {
		const frames = Array.from({ length: 300 }, (_, i) => ev({ seq: 1000 + i, rkey: `r${i}`, text: 'hello' }));
		const { d1, run } = setup(frames, { env: { MODE: 'ingest', MAX_EVENTS_PER_RUN: '100' } });
		const r = await run();
		expect(r.stopped).toBe('max_events');
		expect(await getCheckpoint(d1)).toBe(1099);
	});

	it('stops on a time budget and resumes later', async () => {
		const frames = Array.from({ length: 50 }, (_, i) => ev({ seq: 1 + i, rkey: `r${i}`, text: 'hello' }));
		const { d1, run } = setup(frames, { env: { MODE: 'ingest' } });
		const r = await run({ now: clock(T0, 3000) });
		expect(r.stopped).toBe('time');
		const cp = await getCheckpoint(d1);
		expect(cp).toBeGreaterThan(0);
		expect(cp).toBeLessThan(50);
	});

	it('rejects stale burst imports before AI by comparing createdAt with event time', async () => {
		const frames = Array.from({ length: 20 }, (_, i) =>
			ev({ seq: i + 1, rkey: `old${i}`, did: `did:plc:${'c'.repeat(23)}${String.fromCharCode(97 + (i % 20))}`, createdAt: '2022-01-01T00:00:00.000Z' })
		);
		const { fake, ai, run } = setup(frames);
		await run();
		expect(postRows(fake).length).toBe(0);
		expect(ai.calls.length).toBe(0);
	});

	it('restarts at the live tip and records a gap when the cursor is too old', async () => {
		const { d1, js, fake, run } = setup([ev({ seq: 10, rkey: 'a' })], { env: { MODE: 'ingest' } });
		await run();
		js.cursorTooOld = true;
		const r = await run();
		expect(r.stopped).toBe('cursor_gap');
		expect(await getCheckpoint(d1)).toBeNull();
		expect(fake.query('SELECT value FROM meta WHERE key = ?', 'gaps')).toEqual([{ value: '1' }]);
	});

	it('only one run works at a time and a stale run cannot commit', async () => {
		const { d1, js, run } = setup([ev({ seq: 10, rkey: 'a' })], { env: { MODE: 'ingest' } });
		await acquireLease(d1, 'other', T0, 600_000);
		const r = await run();
		expect(r.status).toBe('busy');
		expect(js.connects.length).toBe(0);
	});

	it('bounds stored pending rows', async () => {
		const frames = Array.from({ length: 30 }, (_, i) =>
			ev({ seq: i + 1, rkey: `p${i}`, did: `did:plc:${'d'.repeat(22)}${String.fromCharCode(97 + Math.floor(i / 3))}a` })
		);
		const { fake, run } = setup(frames, { env: { MODE: 'ingest', MAX_PENDING: '10' } });
		await run();
		expect(postRows(fake).length).toBe(10);
	});
});

describe('pipeline', () => {
	it('dry run decides without publishing anything', async () => {
		const { fake, net, ai, run } = setup([ev({ seq: 1, rkey: 'a' })], {
			env: { MODE: 'dry-run', PUBLISHER_DID: undefined, OPTOUT_SUBJECT_DID: PUBLISHER, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined }
		});
		const r = await run();
		expect(ai.calls.map((c) => c.model)).toEqual(['@cf/cloudflare/clef-flash', '@cf/cloudflare/clairic-flash']);
		expect(r.dryRun).toEqual([
			expect.objectContaining({ uri: URI('a'), author: AUTHOR, tmdbId: 346648, sentiment: 80 })
		]);
		expect(net.requests.some((x) => x.includes('pds.example.com'))).toBe(false);
		const [row] = postRows(fake);
		expect(row.status).toBe('dry_run');
		expect(row.text).toBeNull();
	});

	it('publishes a validated mention with strongRef, author and original createdAt', async () => {
		const c = cid();
		const createdAt = new Date(T0 - 90_000).toISOString();
		const { fake, net, run } = setup([ev({ seq: 1, rkey: 'a', cid: c, createdAt })]);
		net.posts.set(URI('a'), { cid: c, did: AUTHOR });
		const r = await run();
		expect(r.published).toBe(1);
		const key = `${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(URI('a'))}`;
		const rec = net.pdsRecords.get(key) as Record<string, unknown>;
		expect(rec).toMatchObject({
			$type: 'watch.atmo.movie.mention',
			subject: { uri: URI('a'), cid: c },
			author: AUTHOR,
			subjectCreatedAt: createdAt,
			tmdbId: 346648,
			sentiment: 80
		});
		expect(rec.author).not.toBe(PUBLISHER);
		expect(JSON.stringify(rec)).not.toContain('Paddington');
		expect(net.requests.some((x) => x.includes('createPost') || x.includes('app.bsky.feed.post'))).toBe(false);
		const [row] = postRows(fake);
		expect(row.status).toBe('published');
		expect(row.text).toBeNull();
	});

	it('rejected posts are cleaned up and never re-sent to AI', async () => {
		const f = ev({ seq: 1, rkey: 'a' });
		const ai = new FakeAi({ review: 0.2 });
		const { fake, js, run } = setup([f], { ai });
		await run();
		expect(postRows(fake)[0]).toMatchObject({ status: 'rejected', text: null });
		js.frames = [f, ev({ seq: 2, rkey: 'zz', text: 'hello' })];
		await run({ now: clock(T0 + 60_000) });
		expect(ai.calls.length).toBe(1);
		await run({ now: clock(T0 + 7 * 3600_000) });
		expect(postRows(fake).length).toBe(0);
	});

	it('abstains when the title is not grounded or matching is ambiguous', async () => {
		const ai = new FakeAi({ title: 'Inception' });
		const { fake, run } = setup([ev({ seq: 1, rkey: 'a' })], { ai });
		await run();
		expect(postRows(fake)[0]).toMatchObject({ status: 'rejected', reason: 'no_title' });

		const amb = setup([ev({ seq: 1, rkey: 'b', text: 'Watched Dune and loved this film' })], {
			ai: new FakeAi({ title: 'Dune' }),
			net: {
				tmdbResults: [
					{ id: 1, title: 'Dune', original_title: 'Dune', release_date: '2021-09-15' },
					{ id: 2, title: 'Dune', original_title: 'Dune', release_date: '1984-12-14' }
				]
			}
		});
		await amb.run();
		expect(postRows(amb.fake)[0]).toMatchObject({ status: 'rejected', reason: 'tmdb_ambiguous' });
	});

	it('uses an explicitly written year', async () => {
		const c = cid();
		const s = setup([ev({ seq: 1, rkey: 'a', cid: c, text: 'Watched Dune (1984) and loved this film' })], {
			ai: new FakeAi({ title: 'Dune' }),
			net: {
				tmdbResults: [
					{ id: 1, title: 'Dune', original_title: 'Dune', release_date: '2021-09-15' },
					{ id: 2, title: 'Dune', original_title: 'Dune', release_date: '1984-12-14' }
				]
			}
		});
		s.net.posts.set(URI('a'), { cid: c, did: AUTHOR });
		await s.run();
		expect([...s.net.pdsRecords.values()][0]).toMatchObject({ tmdbId: 2 });
	});

	it('abstains on a remake when no year is written next to the title', async () => {
		const s = setup([ev({ seq: 1, rkey: 'a', text: 'Watched Dune in 1984 style and loved this film' })], {
			ai: new FakeAi({ title: 'Dune' }),
			net: {
				tmdbResults: [
					{ id: 1, title: 'Dune', original_title: 'Dune', release_date: '2021-09-15' },
					{ id: 2, title: 'Dune', original_title: 'Dune', release_date: '1984-12-14' }
				]
			}
		});
		await s.run();
		expect(postRows(s.fake)[0]).toMatchObject({ status: 'rejected', reason: 'tmdb_ambiguous' });
	});

	it('abstains when the text names conflicting years next to the title', async () => {
		const s = setup([ev({ seq: 1, rkey: 'a', text: 'Watched Dune (1984) after Dune (2021), loved this film' })], {
			ai: new FakeAi({ title: 'Dune' })
		});
		await s.run();
		expect(postRows(s.fake)[0]).toMatchObject({ status: 'rejected', reason: 'year_conflict' });
	});

	it('abstains when the generated title carries a different year than the text', async () => {
		const s = setup([ev({ seq: 1, rkey: 'a', text: 'Watched Funny Games (1997) (2007) and loved this film' })], {
			ai: new FakeAi({ title: 'Funny Games (1997)' })
		});
		await s.run();
		expect(postRows(s.fake)[0].status).toBe('rejected');
	});

	it('retries failed AI calls with backoff, then gives up', async () => {
		const ai = new FakeAi({ throwOn: 'clef' });
		const { fake, run } = setup([ev({ seq: 1, rkey: 'a' })], { ai });
		await run();
		expect(ai.calls.length).toBe(1);
		await run({ now: clock(T0 + 10_000) });
		expect(ai.calls.length).toBe(1);
		for (let i = 1; i <= 4; i++) await run({ now: clock(T0 + i * 3 * 3600_000) });
		expect(ai.calls.length).toBe(4);
		expect(postRows(fake).length === 0 || postRows(fake)[0].status === 'rejected').toBe(true);
	});

	it('stops AI work when the budget is exhausted but keeps candidates', async () => {
		const ai = new FakeAi();
		const { d1, fake, run } = setup([ev({ seq: 1, rkey: 'a' })], { ai, env: { AI_MONTHLY_LIMIT_MICRO_USD: '0' } });
		const r = await run();
		expect(ai.calls.length).toBe(0);
		expect(r.ai).toEqual({ clef_budget: 1 });
		expect(postRows(fake)[0].status).toBe('pending');
		expect((await budgetStatus(d1, T0))?.reserved_pico ?? 0).toBe(0);
	});

	it('caps AI calls per run', async () => {
		const frames = Array.from({ length: 12 }, (_, i) =>
			ev({ seq: i + 1, rkey: `r${i}`, did: `did:plc:${'e'.repeat(23)}${String.fromCharCode(97 + i)}` })
		);
		const ai = new FakeAi({ review: 0.1 });
		const { run } = setup(frames, { ai, env: { AI_MAX_CALLS_PER_RUN: '5' } });
		await run();
		expect(ai.calls.length).toBe(5);
	});

	it('does not publish when the post changed before publication', async () => {
		const { fake, net, run } = setup([ev({ seq: 1, rkey: 'a' })]);
		net.posts.set(URI('a'), { cid: 'bafyreiotherversion', did: AUTHOR });
		await run();
		expect(net.pdsRecords.size).toBe(0);
		// Never sent, so nothing to retract; the tombstone prevents spending on it again.
		expect(postRows(fake)[0]).toMatchObject({ status: 'rejected', reason: 'not_publishable' });
		expect(net.requests.some((r) => r.includes('deleteRecord'))).toBe(false);
	});

	it('does not publish posts hidden from logged-out users', async () => {
		const c = cid();
		const { net, run } = setup([ev({ seq: 1, rkey: 'a', cid: c })]);
		net.posts.set(URI('a'), { cid: c, did: AUTHOR, labels: [{ val: '!no-unauthenticated' }] });
		await run();
		expect(net.pdsRecords.size).toBe(0);
	});

	it('refuses to publish to the wrong account', async () => {
		const c = cid();
		const { fake, net, run } = setup([ev({ seq: 1, rkey: 'a', cid: c })], { net: { sessionDid: AUTHOR } });
		net.posts.set(URI('a'), { cid: c, did: AUTHOR });
		await run();
		expect(net.pdsRecords.size).toBe(0);
		expect(net.requests.some((x) => x.includes('putRecord'))).toBe(false);
		expect(postRows(fake)[0].status).toBe('publishing');
	});

	it('retries a failed put without new AI calls', async () => {
		const c = cid();
		const ai = new FakeAi();
		const { net, run } = setup([ev({ seq: 1, rkey: 'a', cid: c })], { ai, net: { putFails: 1 } });
		net.posts.set(URI('a'), { cid: c, did: AUTHOR });
		await run();
		expect(net.pdsRecords.size).toBe(0);
		await run({ now: clock(T0 + 3 * 60_000) });
		expect(net.pdsRecords.size).toBe(1);
		expect(ai.calls.length).toBe(2);
	});
});

describe('edits and deletes', () => {
	async function published() {
		const c = cid();
		const s = setup([ev({ seq: 1, rkey: 'a', cid: c })]);
		s.net.posts.set(URI('a'), { cid: c, did: AUTHOR });
		await s.run();
		expect(s.net.pdsRecords.size).toBe(1);
		return s;
	}

	it('a delete retracts the published mention', async () => {
		const s = await published();
		s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }));
		const r = await s.run({ now: clock(T0 + 60_000) });
		expect(r.retracted).toBe(1);
		expect(s.net.pdsRecords.size).toBe(0);
		expect(postRows(s.fake).length).toBe(0);
	});

	it('an edit retracts, even in another language and far past freshness', async () => {
		const s = await published();
		s.js.frames.push(
			ev({ seq: 2, rkey: 'a', op: 'update', langs: ['de'], createdAt: '2020-01-01T00:00:00.000Z', timeMs: T0 + 30 * 86_400_000 })
		);
		await s.run({ now: clock(T0 + 30 * 86_400_000) });
		expect(s.net.pdsRecords.size).toBe(0);
	});

	it('deletes still retract after the AI budget is exhausted', async () => {
		const s = await published();
		s.fake.sqlite.exec('UPDATE budget_month SET disabled = 1');
		s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }));
		await s.run({ now: clock(T0 + 60_000) });
		expect(s.net.pdsRecords.size).toBe(0);
	});

	it('deletes still retract in ingest-only mode', async () => {
		const s = await published();
		s.env.MODE = 'ingest';
		s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }));
		await s.run({ now: clock(T0 + 60_000) });
		expect(s.net.pdsRecords.size).toBe(0);
	});

	it('failed retractions are retried and never dropped', async () => {
		const s = await published();
		s.net.deleteFails = 3;
		s.js.frames.push(ev({ seq: 2, rkey: 'a', op: 'delete' }));
		await s.run({ now: clock(T0 + 60_000) });
		expect(s.net.pdsRecords.size).toBe(1);
		expect(postRows(s.fake)[0].status).toBe('retract');
		for (let i = 1; i <= 4; i++) await s.run({ now: clock(T0 + i * 3600_000) });
		expect(s.net.pdsRecords.size).toBe(0);
	});

	it('a subsequent idle tick never re-fetches old published posts', async () => {
		const s = await published();
		const before = s.net.requests.length;
		s.net.posts.delete(URI('a'));
		for (const h of [1, 7, 24 * 30]) await s.run({ now: clock(T0 + h * 3600_000) });
		const after = s.net.requests.slice(before);
		expect(after.some((r) => r.includes('getPosts'))).toBe(false);
		expect(after.some((r) => r.includes('pds.example.com'))).toBe(false);
		// Known tradeoff: a delete missed in a cursor gap leaves the mention until shutdown.
		expect(s.net.pdsRecords.size).toBe(1);
		expect(postRows(s.fake)[0].status).toBe('published');
	});

	it('a delete arriving before AI finishes drops the pending candidate', async () => {
		const { fake, js, ai, run } = setup([ev({ seq: 1, rkey: 'a' }), ev({ seq: 2, rkey: 'a', op: 'delete' })]);
		await run();
		expect(postRows(fake).length).toBe(0);
		expect(ai.calls.length).toBe(0);
		expect(js.connects).toEqual([null]);
	});

	it('retract mode deletes every mention in the publisher repo', async () => {
		const s = await published();
		s.net.pdsRecords.set(`${PUBLISHER}/watch.atmo.movie.mention/mstray`, {});
		s.net.pdsRecords.set(`${PUBLISHER}/app.bsky.actor.profile/self`, {});
		s.env.MODE = 'retract';
		await s.run({ now: clock(T0 + 60_000) });
		await s.run({ now: clock(T0 + 120_000) });
		expect([...s.net.pdsRecords.keys()]).toEqual([`${PUBLISHER}/app.bsky.actor.profile/self`]);
		expect(postRows(s.fake).length).toBe(0);
	});
});

describe('operational safety', () => {
	it('off mode does nothing', async () => {
		const s = setup([ev({ seq: 1 })], { env: { MODE: 'off' } });
		expect((await s.run()).status).toBe('off');
		expect(s.js.connects.length).toBe(0);
	});

	it('invalid configuration does nothing', async () => {
		const s = setup([ev({ seq: 1 })], { env: { PUBLISHER_DID: 'alice.bsky.social' } });
		const r = await s.run();
		expect(r.status).toBe('config_error');
		expect(s.js.connects.length).toBe(0);
		expect(s.ai.calls.length).toBe(0);
	});

	it('live mode requires an explicit publisher', async () => {
		const s = setup([ev({ seq: 1 })], { env: { PUBLISHER_DID: undefined, PUBLISHER_PDS_URL: undefined, PUBLISHER_APP_PASSWORD: undefined } });
		expect((await s.run()).status).toBe('config_error');
	});
});
