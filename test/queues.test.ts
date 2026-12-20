import { expect, it } from 'vitest';
import { pendingCount } from '../src/db';
import { runOnce } from '../src/run';
import { mentionRkey, postUri } from '../src/util';
import { createDb } from './d1';
import { AUTHOR, FakeAi, FakeJetstream, PUBLISHER, T0, baseEnv, ev, fakeNet } from './helpers';

function setup() {
	const { d1, fake } = createDb();
	const { fetch, net } = fakeNet();
	const ai = new FakeAi();
	const env = baseEnv(d1, { BACKFILL_LIMIT_MICRO_USD: '10000000', SPOILER_RETRO_PER_RUN: '300', SPOILER_UPDATES_PER_RUN: '20' });
	const run = (frames: string[] = []) => runOnce(env, { fetch, ai, jetstream: new FakeJetstream(frames), now: () => T0, log: () => {} });
	const seed = (key: string, source: string, status: string, time: number) => {
		const uri = postUri(AUTHOR, key);
		fake.sqlite.prepare(
			`INSERT INTO posts (uri, did, rkey, cid, status, source, subject_created_at, event_ms, updated_at, spoilers)
			 VALUES (?, ?, ?, 'exact', ?, ?, '2024', ?, ?, 0)`
		).run(uri, AUTHOR, key, status, source, time, time);
		return uri;
	};
	return { d1, fake, net, ai, env, run, seed };
}

it('seeks live expiry ranges and authors, and scans only dedicated queues when idle', async () => {
	const { fake, d1, net, run } = setup();
	net.blockers = [AUTHOR];
	const plans: string[] = [];
	fake.beforeStatement = (sql) => {
		if (/\bposts\b/.test(sql)) {
			plans.push(...fake.query<{ detail: string }>(`EXPLAIN QUERY PLAN ${sql}`).map((r) => r.detail));
		}
	};
	await pendingCount(d1);
	await run();
	expect(plans.filter((p) => p.includes('posts_did_status'))).toEqual([
		expect.stringMatching(/SEARCH posts .*posts_did_status \(did=\? AND status=\?\)/),
		expect.stringMatching(/SEARCH posts .*posts_did_status \(did=\? AND status=\?\)/)
	]);
	for (const range of ['posts_live_tombstones (updated_at<?)', 'posts_live_pending (event_ms<?)', 'posts_live_pending (event_ms>?)', 'posts_retract (next_at<?)']) {
		expect(plans).toContainEqual(expect.stringContaining(range));
	}
	for (const queue of ['posts_live_publishing', 'posts_spoiler_update', 'posts_missing_spoilers']) {
		expect(plans).toContainEqual(expect.stringContaining(queue));
	}
	expect(plans).not.toContain('SCAN posts');
});

it('retains the exact 24h, 6h and 70d boundaries and never ages out historical rows', async () => {
	const { fake, env, run, seed } = setup();
	env.MODE = 'ingest';
	for (const status of ['pending', 'dry_run', 'rejected']) {
		const cutoff = T0 - (status === 'pending' ? 24 : 6) * 3600_000;
		seed(`expired-${status}`, 'live', status, cutoff - 1);
		seed(`boundary-${status}`, 'live', status, cutoff);
		seed(`historical-${status}`, 'backfill', status, 0);
	}
	seed('published', 'backfill', 'published', 0);
	seed('publishing', 'live', 'publishing', 0);
	const cutoff = T0 - 70 * 86_400_000;
	fake.sqlite.exec(`INSERT INTO ai_attempt (month, model, hold_pico, status, created_at)
		VALUES ('2026-10', 'clefFlash', 123, 'failed', ${cutoff - 1}), ('2026-10', 'clefFlash', 123, 'settled', ${cutoff})`);
	await run();
	expect(fake.query('SELECT created_at FROM ai_attempt')).toEqual([{ created_at: cutoff }]);
	expect(fake.query<{ rkey: string }>('SELECT rkey FROM posts ORDER BY rkey').map((r) => r.rkey)).toEqual([
		'boundary-dry_run', 'boundary-pending', 'boundary-rejected', 'historical-dry_run', 'historical-pending', 'historical-rejected', 'published', 'publishing'
	]);
});

it('does not spend or republish on historical replays and still retracts historical edits and deletes', async () => {
	const { fake, net, ai, run, seed } = setup();
	seed('reject', 'backfill', 'rejected', 0);
	for (const key of ['edit', 'delete']) {
		const uri = seed(key, 'backfill', 'published', 0);
		net.pdsRecords.set(`${PUBLISHER}/watch.atmo.movie.mention/${await mentionRkey(uri)}`, { subject: { uri, cid: 'exact' } });
	}
	await run(['edit', 'delete', 'reject'].map((rkey, i) => ev({ seq: i + 1, rkey, cid: 'exact' })));
	expect(ai.calls).toHaveLength(0);
	expect(net.applyCalls).toBe(0);
	expect(net.pdsRecords.size).toBe(2);
	const r = await run([ev({ seq: 4, rkey: 'edit', op: 'update' }), ev({ seq: 5, rkey: 'delete', op: 'delete' })]);
	expect(r.retracted).toBe(2);
	expect(net.pdsRecords.size).toBe(0);
	expect(fake.query('SELECT status, text, link_title FROM posts')).toEqual([{ status: 'rejected', text: null, link_title: null }]);
});
