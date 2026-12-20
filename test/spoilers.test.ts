import { describe, expect, it } from 'vitest';
import { BACKFILL_BUCKET, budgetStatus } from '../src/budget';
import { runOnce } from '../src/run';
import { mentionRkey, postUri } from '../src/util';
import { createDb } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, PUBLISHER, T0, baseEnv, cid, clock, ev, fakeNet, recordCid } from './helpers';

const quiet = () => {};
const SPOILER_TEXT = 'Watched Paddington 2, loved this film, the twist where the villain dies at the end got me';

function setup(env: Record<string, string | undefined> = {}, ai = new FakeAi({ spoilers: (s) => s.includes('dies') })) {
	const { d1, fake } = createDb();
	const { fetch, net } = fakeNet();
	const e = baseEnv(d1, { BACKFILL_LIMIT_MICRO_USD: '10000000', SPOILER_RETRO_PER_RUN: '50', SPOILER_UPDATES_PER_RUN: '20', ...env });
	const js = new FakeJetstream([]);
	return {
		d1,
		fake,
		net,
		ai,
		env: e,
		js,
		fetch,
		run: (now = clock()) => runOnce(e, { jetstream: js, ai, fetch, now, log: quiet })
	};
}

type Fake = ReturnType<typeof createDb>['fake'];

/** A published row and its PDS record as the old version wrote it (no containsSpoilers). */
async function seedPublished(s: ReturnType<typeof setup>, rkey: string, text: string, opts: { status?: string; stage?: number; storedText?: boolean } = {}) {
	const uri = postUri(AUTHOR, rkey);
	const c = cid();
	const status = opts.status ?? 'published';
	s.fake.sqlite
		.prepare(
			`INSERT INTO posts (uri, did, rkey, cid, status, stage, text, subject_created_at, event_ms, updated_at, source, tmdb_id, sentiment, record_created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, '2024-01-01T00:00:00.000Z', 0, 0, 'backfill', 346648, 80, '2026-12-18T01:00:00.000Z')`
		)
		.run(uri, AUTHOR, rkey, c, status, opts.stage ?? 2, opts.storedText ? text : null);
	s.net.posts.set(uri, { cid: c, did: AUTHOR, text });
	const record = {
		$type: 'watch.atmo.movie.mention',
		subject: { uri, cid: c },
		author: AUTHOR,
		subjectCreatedAt: '2024-01-01T00:00:00.000Z',
		tmdbId: 346648,
		sentiment: 80,
		createdAt: '2026-12-18T01:00:00.000Z'
	};
	if (status === 'published') s.net.pdsRecords.set(`${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(uri)}`, record);
	return { uri, cid: c, record, key: `${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(uri)}` };
}

const row = (fake: Fake, uri: string) =>
	fake.query<{ spoilers: number | null; spoiler_remote: number | null; spoiler_note: string | null; status: string; sentiment: number; tmdb_id: number }>(
		'SELECT spoilers, spoiler_remote, spoiler_note, status, sentiment, tmdb_id FROM posts WHERE uri = ?',
		uri
	)[0];

describe('new posts', () => {
	it('the existing Clairic call decides spoilers and the create carries them', async () => {
		const c = cid();
		const s = setup({ SPOILER_RETRO_PER_RUN: '0', SPOILER_UPDATES_PER_RUN: '0' });
		s.js.frames = [ev({ seq: 1, rkey: 'a', cid: c, text: SPOILER_TEXT })];
		s.net.posts.set(postUri(AUTHOR, 'a'), { cid: c, did: AUTHOR });
		await s.run();
		const clairic = s.ai.calls.filter((x) => x.model.includes('clairic'));
		expect(clairic.length).toBe(1);
		expect(Object.keys(clairic[0].input.fields as object)).toContain('spoilers');
		const rec = [...s.net.pdsRecords.values()][0] as Record<string, unknown>;
		expect(rec.containsSpoilers).toBe(true);
		expect(row(s.fake, postUri(AUTHOR, 'a'))).toMatchObject({ spoilers: 1, spoiler_remote: 1 });
	});

	it('false results are published as false, unknown leaves the field absent', async () => {
		for (const [answer, expected] of [
			[false, false],
			[null, undefined]
		] as const) {
			const c = cid();
			const s = setup({ SPOILER_RETRO_PER_RUN: '0' }, new FakeAi({ spoilers: answer }));
			s.js.frames = [ev({ seq: 1, rkey: 'a', cid: c })];
			s.net.posts.set(postUri(AUTHOR, 'a'), { cid: c, did: AUTHOR });
			await s.run();
			const rec = [...s.net.pdsRecords.values()][0] as Record<string, unknown>;
			expect(rec.containsSpoilers).toBe(expected);
		}
	});
});

describe('fallback classification', () => {
	it('recovers a missing live answer within the shared call limit, then updates the PDS', async () => {
		const s = setup({ AI_MAX_CALLS_PER_RUN: '2' }, new FakeAi());
		const c = cid();
		s.js.frames = [ev({ seq: 1, rkey: 'a', cid: c, text: SPOILER_TEXT })];
		const uri = postUri(AUTHOR, 'a');
		s.net.posts.set(uri, { cid: c, did: AUTHOR, text: SPOILER_TEXT });
		await s.run();
		expect(s.ai.calls).toHaveLength(2);
		expect(row(s.fake, uri)).toMatchObject({ status: 'published', spoilers: null });
		s.ai.b.spoilers = true;
		await s.run(clock(T0 + 120_000));
		expect(row(s.fake, uri)).toMatchObject({ spoilers: 1, spoiler_remote: null });
		await s.run(clock(T0 + 240_000));
		expect(s.ai.calls).toHaveLength(3);
		expect(row(s.fake, uri).spoiler_remote).toBe(1);
		expect(s.net.putCalls).toHaveLength(1);
	});

	it('classifies published, publishing and stage-2 rows without rerunning matching or sentiment', async () => {
		const s = setup();
		const a = await seedPublished(s, 'a', SPOILER_TEXT);
		const b = await seedPublished(s, 'b', 'Watched Paddington 2, no spoilers, just lovely', { status: 'publishing' });
		const c = await seedPublished(s, 'c', 'Paddington 2 premise: a bear wants a pop-up book', { status: 'pending', stage: 2, storedText: true });
		const r = await s.run();
		expect(r.spoilers).toMatchObject({ yes: 1, no: 2 });
		expect(s.ai.calls.every((x) => Object.keys(x.input.fields as object).join() === 'spoilers')).toBe(true);
		expect(row(s.fake, a.uri)).toMatchObject({ spoilers: 1, sentiment: 80, tmdb_id: 346648, status: 'published' });
		expect(row(s.fake, b.uri)).toMatchObject({ spoilers: 0, status: 'publishing' });
		expect(row(s.fake, c.uri)).toMatchObject({ spoilers: 0, status: 'pending' });
		// Stored text was used for c; only a and b needed the AppView.
		expect(s.net.requests.filter((x) => x.includes('getPosts')).length).toBe(1);
	});

	it('charges the one-time backfill pool and is resumable', async () => {
		const s = setup({ SPOILER_RETRO_PER_RUN: '2' });
		for (const k of ['a', 'b', 'c', 'd', 'e']) await seedPublished(s, k, SPOILER_TEXT);
		await s.run();
		expect(s.ai.calls.length).toBe(2);
		await s.run();
		await s.run();
		await s.run();
		expect(s.ai.calls.length).toBe(5);
		expect((await budgetStatus(s.d1, BACKFILL_BUCKET))!.reserved_pico).toBe(5 * 300 * 100_000);
		expect(await budgetStatus(s.d1, T0)).toBeNull();
	});

	it('does not launch fallback calls after a live gateway refusal', async () => {
		const s = setup();
		await seedPublished(s, 'a', SPOILER_TEXT);
		s.js.frames = [ev({ seq: 1, rkey: 'b' })];
		let calls = 0;
		s.ai.run = async () => {
			calls++;
			throw new Error('429 Too Many Requests');
		};
		const r = await s.run();
		expect(r.ai).toMatchObject({ clef_gateway_cap: 1 });
		expect(r.spoilers).toBeUndefined();
		expect(calls).toBe(1);
	});

	it.each(['disabled', 'exhausted', 'window'])('skips queue, AppView and reservations when blocked by %s, then recovers', async (reason) => {
		const s = setup();
		const a = await seedPublished(s, 'a', SPOILER_TEXT);
		if (reason === 'window') {
			// Just short of the $10 window left after protecting a $5 live month.
			s.fake.sqlite.exec(`INSERT INTO ai_day (day, charged_pico) VALUES ('2026-11-18', ${10e12 - 1000})`);
		} else {
			s.env.BACKFILL_LIMIT_MICRO_USD = '9000000';
			s.fake.sqlite.prepare('INSERT INTO budget_month (month, disabled, reserved_pico) VALUES (?, ?, ?)')
				.run(BACKFILL_BUCKET, reason === 'disabled' ? 1 : 0, reason === 'exhausted' ? 9e12 : 0);
		}
		const work: string[] = [];
		s.fake.beforeStatement = (sql) => {
			if (/posts_missing_spoilers|INSERT INTO (in_flight|budget_month|ai_day)/.test(sql)) work.push(sql);
		};
		for (const now of [T0, T0 + 120_000]) {
			expect((await s.run(clock(now))).spoilers).toEqual({ budget_skipped: 1 });
		}
		expect(work).toEqual([]);
		expect(s.net.requests.some((url) => url.includes('getPosts'))).toBe(false);
		expect(s.ai.calls).toHaveLength(0);
		expect(row(s.fake, a.uri)).toMatchObject({ spoilers: null, spoiler_note: null });

		if (reason === 'disabled') s.fake.sqlite.exec("UPDATE budget_month SET disabled = 0 WHERE month = 'backfill'");
		if (reason === 'exhausted') s.env.BACKFILL_LIMIT_MICRO_USD = '10000000';
		// The charge from November 18 leaves the rolling window on December 19.
		expect((await s.run(clock(T0 + 86_400_000))).spoilers).toEqual({ yes: 1 });
		expect(s.ai.calls).toHaveLength(1);
		expect(row(s.fake, a.uri).spoilers).toBe(1);
	});

	it('still requires atomic authorization if the pool closes after the eligibility check', async () => {
		const s = setup();
		const a = await seedPublished(s, 'a', SPOILER_TEXT);
		s.fake.beforeStatement = (sql) => {
			if (sql.includes('posts_missing_spoilers')) {
				s.fake.beforeStatement = undefined;
				s.fake.sqlite.exec("INSERT INTO budget_month (month, disabled) VALUES ('backfill', 1)");
			}
		};
		expect((await s.run()).spoilers).toEqual({ budget: 1 });
		expect(s.ai.calls).toHaveLength(0);
		expect(s.fake.query('SELECT id FROM in_flight')).toHaveLength(0);
		expect(row(s.fake, a.uri).spoilers).toBeNull();
	});

	it('can spend unused calls on fallback when only the live pacing cap denies a hold', async () => {
		const s = setup({ AI_MAX_CALLS_PER_RUN: '1' });
		await seedPublished(s, 'a', SPOILER_TEXT);
		s.js.frames = [ev({ seq: 1, rkey: 'b' })];
		s.fake.sqlite.exec(`INSERT INTO budget_month (month, reserved_pico) VALUES ('2026-12', ${Math.floor(5e12 * 18 / 31)})`);
		const r = await s.run();
		expect(r.ai).toEqual({ clef_budget: 1 });
		expect(r.spoilers).toEqual({ yes: 1 });
		expect(s.ai.calls).toHaveLength(1);
		expect(s.fake.query('SELECT month FROM budget_month WHERE attempts > 0')).toEqual([{ month: BACKFILL_BUCKET }]);
	});

	it('never classifies a changed, deleted or hidden source', async () => {
		const s = setup();
		const a = await seedPublished(s, 'a', SPOILER_TEXT);
		const b = await seedPublished(s, 'b', SPOILER_TEXT);
		const c = await seedPublished(s, 'c', SPOILER_TEXT);
		s.net.posts.set(a.uri, { cid: 'bafyreiedited', did: AUTHOR, text: SPOILER_TEXT });
		s.net.posts.delete(b.uri);
		s.net.posts.set(c.uri, { cid: c.cid, did: AUTHOR, text: SPOILER_TEXT, labels: [{ val: '!hide' }] });
		await s.run();
		expect(s.ai.calls.length).toBe(0);
		for (const x of [a, b, c]) expect(row(s.fake, x.uri)).toMatchObject({ spoilers: null, spoiler_note: 'source_changed' });
	});

	it('waits when the AppView is unavailable instead of giving up', async () => {
		const s = setup();
		const a = await seedPublished(s, 'a', SPOILER_TEXT);
		const down = (async (input: RequestInfo | URL, init?: RequestInit) =>
			String(input).includes('app.bsky.feed.getPosts') ? new Response('', { status: 503 }) : s.fetch(input, init)) as typeof fetch;
		const r = await runOnce(s.env, { jetstream: s.js, ai: s.ai, fetch: down, now: clock(), log: quiet });
		expect(r.spoilers).toEqual({});
		expect(row(s.fake, a.uri)).toMatchObject({ spoilers: null, spoiler_note: null });
	});

	it('gives up after three AI failures and keeps holds', async () => {
		const s = setup({}, new FakeAi({ throwOn: 'spoilers' }));
		const a = await seedPublished(s, 'a', SPOILER_TEXT);
		for (let i = 0; i < 4; i++) await s.run();
		expect(s.ai.calls.length).toBe(3);
		expect(row(s.fake, a.uri)).toMatchObject({ spoilers: null, spoiler_note: 'ai_failed' });
	});

	it('a result for a row whose CID changed meanwhile is dropped', async () => {
		const s = setup();
		const a = await seedPublished(s, 'a', SPOILER_TEXT, { status: 'publishing', storedText: true });
		const ai = new FakeAi({ spoilers: true });
		const run = ai.run.bind(ai);
		ai.run = async (...args: Parameters<typeof ai.run>) => {
			s.fake.sqlite.exec(`UPDATE posts SET cid = 'bafyreinewversion', status = 'retract' WHERE uri = '${a.uri}'`);
			return run(...args);
		};
		await runOnce(s.env, { jetstream: s.js, ai, fetch: fakeNet().fetch, now: clock(), log: quiet });
		expect(row(s.fake, a.uri)).toMatchObject({ spoilers: null, status: 'retract' });
	});

	it('is off by default', async () => {
		const s = setup({ SPOILER_RETRO_PER_RUN: undefined });
		await seedPublished(s, 'a', SPOILER_TEXT);
		expect((await s.run()).spoilers).toBeUndefined();
		expect(s.ai.calls).toHaveLength(0);
	});
});

describe('spoiler PDS updates', () => {
	async function classified(env: Record<string, string | undefined> = {}) {
		const s = setup(env);
		const a = await seedPublished(s, 'a', SPOILER_TEXT);
		const b = await seedPublished(s, 'b', 'Watched Paddington 2, simply lovely');
		await s.run();
		return { s, a, b };
	}

	it('adds containsSpoilers: true with a swap, preserving every field; false stays absent', async () => {
		const { s, a, b } = await classified();
		await s.run();
		expect(s.net.pdsRecords.get(a.key)).toEqual({ ...a.record, containsSpoilers: true });
		expect(s.net.pdsRecords.get(b.key)).toEqual(b.record);
		expect(s.net.putCalls.length).toBe(1);
		expect(s.net.putCalls[0].swapRecord).toBe(recordCid(a.record));
		expect(row(s.fake, a.uri)).toMatchObject({ spoiler_remote: 1, spoiler_note: null });
		expect(row(s.fake, b.uri)).toMatchObject({ spoilers: 0, spoiler_remote: null });
		// Idempotent: nothing more to do.
		await s.run(clock(T0 + 120_000));
		expect(s.net.putCalls.length).toBe(1);
		// Charged 2 update points.
		expect(s.fake.query<{ p: number }>('SELECT sum(points) AS p FROM write_points')[0].p).toBe(2);
	});

	it('never overwrites a changed or foreign record and never recreates a deleted one', async () => {
		const { s, a, b } = await classified();
		const c = await seedPublished(s, 'c', SPOILER_TEXT);
		s.fake.sqlite.prepare('UPDATE posts SET spoilers = 1 WHERE uri = ?').run(c.uri);
		s.net.pdsRecords.set(a.key, { ...a.record, tmdbId: 1 });
		s.net.pdsRecords.set(c.key, { $type: 'something.else' });
		s.net.pdsRecords.delete(b.key);
		await s.run();
		expect(s.net.putCalls.length).toBe(0);
		expect(s.net.pdsRecords.get(a.key)).toEqual({ ...a.record, tmdbId: 1 });
		expect(s.net.pdsRecords.get(c.key)).toEqual({ $type: 'something.else' });
		expect(s.net.pdsRecords.has(b.key)).toBe(false);
		expect(row(s.fake, a.uri).spoiler_note).toBe('record_changed');
		expect(row(s.fake, c.uri).spoiler_note).toBe('record_changed');
	});

	it('a record changed between read and write is refused by the swap and re-read later', async () => {
		const { s, a } = await classified();
		const orig = s.net.putCalls.push.bind(s.net.putCalls);
		let changed = false;
		s.net.putCalls.push = (...items) => {
			if (!changed) {
				changed = true;
				s.net.pdsRecords.set(a.key, { ...a.record, sentiment: 10 });
			}
			return orig(...items);
		};
		await s.run();
		expect(s.net.pdsRecords.get(a.key)).toEqual({ ...a.record, sentiment: 10 });
		expect(row(s.fake, a.uri)).toMatchObject({ spoiler_remote: null, spoiler_note: null });
		// Next run sees the changed record (sentiment differs is still ours by subject/author/tmdb),
		// so it updates on top of the current version without losing the new field.
		await s.run(clock(T0 + 120_000));
		expect(s.net.pdsRecords.get(a.key)).toEqual({ ...a.record, sentiment: 10, containsSpoilers: true });
	});

	it('a lost response is detected on re-read and not written again', async () => {
		const { s, a } = await classified();
		s.net.putFails = 0;
		// Apply the write but lose the response.
		s.net.pdsRecords.set(a.key, { ...a.record, containsSpoilers: true });
		await s.run();
		expect(s.net.putCalls.length).toBe(0);
		expect(row(s.fake, a.uri)).toMatchObject({ spoiler_remote: 1, spoiler_note: null });
	});

	it('rows queued for retraction are retracted, never updated', async () => {
		const { s, a } = await classified();
		s.fake.sqlite.exec(`UPDATE posts SET status = 'retract' WHERE uri = '${a.uri}'`);
		await s.run();
		expect(s.net.putCalls.length).toBe(0);
		expect(s.net.pdsRecords.has(a.key)).toBe(false);
	});

	it('respects spoiler write points and the 429 backoff', async () => {
		const { s } = await classified();
		s.fake.sqlite.exec(`INSERT INTO write_points (minute, points) VALUES (${Math.floor(T0 / 60_000)}, 4199)`);
		const r = await s.run();
		expect(r.stopped).toBe('write_points_spoilers');
		expect(s.net.putCalls.length).toBe(0);
		s.fake.sqlite.exec(`INSERT INTO meta (key, value) VALUES ('pds_backoff_until', '${T0 + 3600_000}')`);
		s.fake.sqlite.exec('DELETE FROM write_points');
		await s.run(clock(T0 + 120_000));
		expect(s.net.putCalls.length).toBe(0);
	});

	it('is off by default', async () => {
		const { s } = await classified({ SPOILER_UPDATES_PER_RUN: undefined });
		await s.run();
		expect(s.net.putCalls.length).toBe(0);
	});
});
