import { runOnce } from 'pipeline';
import { baseEnv, ev, FakeAi, FakeJetstream, fakeNet, T0 } from '../test/helpers';
import { postUri } from '../src/util';

// first() does not expose meta. Execute the identical SQL with all(), then take row 0.
function meter(db: D1Database) {
	const totals = { read: 0, written: 0, statements: 0 };
	const groups: Record<string, number[]> = {};
	const queues: Record<string, { queries: number; read: number; peak: number }> = {};
	function count(sql: string, result: D1Result) {
		const { rows_read, rows_written } = result.meta;
		if (![rows_read, rows_written].every(Number.isFinite)) throw new Error('D1 metrics unavailable');
		totals.statements++;
		totals.read += rows_read;
		totals.written += rows_written;
		const index = sql.match(/SELECT \* FROM posts INDEXED BY (posts_\w+)/)?.[1];
		if (index) {
			const q = queues[index] ??= { queries: 0, read: 0, peak: 0 };
			q.queries++;
			q.read += rows_read;
			q.peak = Math.max(q.peak, rows_read);
		}
		const group = sql.trim().replace(/\s+/g, ' ').split(' ').slice(0, 3).join(' ');
		const g = groups[group] ??= [0, 0];
		g[0] += rows_read;
		g[1] += rows_written;
		return result;
	}
	const wrap = (sql, stmt) => ({
		sql, stmt, bind: (...args) => wrap(sql, stmt.bind(...args)),
		run: async () => count(sql, await stmt.run()), all: async () => count(sql, await stmt.all()),
		first: async () => count(sql, await stmt.all()).results[0] ?? null
	});
	return { totals, groups, queues, binding: {
		prepare: (sql) => wrap(sql, db.prepare(sql)),
		batch: async (statements) => (await db.batch(statements.map((s) => s.stmt))).map((r, i) => count(statements[i].sql, r))
	} };
}
const tick = 120000;
const day = 86400000;
const did = (i: number) => `did:plc:${String(i).padStart(24, 'a')}`;
const range = (n: number) => Array.from({ length: n }, (_, i) => i);
const candidates = (i: number) => Math.floor(i * 14000 / 720);

async function seed(db, scenario, runs) {
	await db.batch(SQL.map((sql) => db.prepare(sql)));
	const seedRows = (n, fields, values) => db.prepare(`WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM seq WHERE i+1 < ${n}) INSERT INTO ${fields} SELECT ${values} FROM seq`);
	const fields = 'posts(uri,did,rkey,cid,status,source,subject_created_at,event_ms,updated_at,spoilers,text)';
	const legacyExpiry = OLD || scenario === 'cutover';
	await db.batch([
		seedRows(125293, fields, `'at://did:plc:history/app.bsky.feed.post/'||i, 'did:plc:history', i, 'historic', CASE WHEN i<16094 THEN 'published' ELSE 'rejected' END,'backfill','2026',0,0,0,NULL`),
		seedRows(31, 'ai_day(day,charged_pico)', `date(${T0/1000}-i*86400,'unixepoch'),100000000000`),
		seedRows(750, 'write_points(minute,points)', `${T0/60000}-2*(i+1),3`),
		// After 70 days the new version has no more legacy call logs to expire.
		...(legacyExpiry ? [seedRows(Math.floor(805*runs/36), 'ai_attempt(month,model,hold_pico,status,created_at)', `'old','clefFlash',100,'settled',${T0-70*day-1}+(i*36/805)*${tick}`)] : []),
		db.prepare("INSERT INTO budget_month(month,reserved_pico) VALUES ('backfill',9999999999999),('2026-12',2000000000000)")
	]);
	if (scenario === 'cutover') await seedRows(1860, fields, `'at://did:plc:old/app.bsky.feed.post/'||i,'did:plc:old',i,'oldcid000','pending','live','2026',${T0-3600000}+i,0,NULL,'Just watched Paddington 2, loved the film'`).run();
	if (scenario === 'skipped') {
		// The same timestamp and same unknown DID force the tie-break seek.
		const skipped = (n, key, status, spoilers) => seedRows(n, fields,
			`'at://${did(200000)}/app.bsky.feed.post/${key}'||i,'${did(200000)}',i,'bafyreiunknown','${status}','live','2026',${T0},${T0},${spoilers},NULL`);
		await db.batch([
			skipped(1860, 'pending', 'pending', 0), skipped(5000, 'publishing', 'publishing', 0),
			skipped(5000, 'missing', 'published', 'NULL'), skipped(5000, 'update', 'published', 1),
			db.prepare("UPDATE budget_month SET reserved_pico = 0 WHERE month = 'backfill'")
		]);
	}
	if (!COMPACT || scenario === 'cutover') await seedRows(180*18, fields, `'at://did:plc:prior/app.bsky.feed.post/'||i,'did:plc:prior',i,'priorcid','rejected','live','2026',0,${T0-6*3600000-1}+(i/18)*${tick},NULL,NULL`).run();
	else await db.batch(range(3).map((p) => db.prepare("INSERT INTO live_pages VALUES (?, 'seen', ?)").bind(p+1, JSON.stringify(range(1080).map((j) => {
		const i = p*1080+j;
		return { uri: postUri(did(i+500000), 'prior'), cid: 'bafyrei'+'x'.repeat(52), until: T0-1+Math.floor(i/18)*tick };
	})))));
}

let state;
export default { async fetch(req, { DB }) {
	const url = new URL(req.url);
	const scenario = url.pathname.slice(1);
	const peak = scenario === 'peak';
	const runs = scenario === 'steady' ? Number(url.searchParams.get('runs')) : peak ? 4 : scenario === 'skipped' ? 3 : 12;
	const run = Number(url.searchParams.get('run'));
	if (run === 0) {
		await seed(DB, scenario, runs);
		state = { ...fakeNet(), ...meter(DB), seq: 0, summary: { events:0, candidates:0, calls:0, published:0, retracted:0, dropped:0 } };
		state.net.prefs = range(3050).map((i) => [did(i+100000),'self',{ scope: { $type:'#globalScope' }, preferences:{ inference:{ allow:false } } }]);
		state.net.relayExtra = range(227).map((i) => did(i+200000));
	}
	const { totals, groups, queues, binding, net, fetch, summary } = state;
	const env = baseEnv(binding, { AI_MONTHLY_LIMIT_MICRO_USD:'8000000', BACKFILL_LIMIT_MICRO_USD:'10000000', SPOILER_RETRO_PER_RUN:'300', SPOILER_UPDATES_PER_RUN:'20', CANDIDATES_PER_RUN:'100', AI_MAX_CALLS_PER_RUN:'200' });
	if (scenario === 'skipped') env.AI_MAX_CALLS_PER_RUN = '400';
	let seq = state.seq;
	{
		const now = T0 + run*tick;
		net.snapshotMs = T0 + Math.floor(run/30)*30*tick;
		net.snapshotCursor = 1+Math.floor(run/30);
		if (run % 12 === 5) net.blockers.push(did(300000+run));
		const frames = [];
		const n = scenario === 'skipped' ? 0 : peak ? 240 : candidates(run+1)-candidates(run);
		const timeMs = now-10000;
		for (let j = 0; j < n; j++) {
			const i = (peak ? run*240 : candidates(run)) + j;
			const cid = `bafyrei${String(i).padStart(52,'a')}`;
			const text = `Just watched Paddington 2 and I loved every minute of this film. Candidate ${i}`;
			frames.push(ev({ seq: ++seq, rkey:'post', cid, did:did(i), text, timeMs }));
			net.posts.set(postUri(did(i),'post'), { cid, did:did(i), text });
		}
		if (run % 12 === 6) frames.push(ev({ seq: ++seq, op:'delete', did:did(600000), rkey:'gone', timeMs }));
		if (run % 12 === 7) frames.push(ev({ seq: ++seq, op:'update', did:did(0), rkey:'post', timeMs }));
		const count = scenario === 'skipped' ? 0 : peak ? 60000 : 5000;
		while (frames.length < count) frames.push(ev({ seq: ++seq, op: frames.length%20===0 ? 'delete':'create', text:'nice weather', timeMs }));
		const ai = { run: async (model, input, options) => {
			summary.calls++;
			const i = Number(input.state.match(/Candidate (\d+)/)?.[1] ?? 99);
			const rated = (i*37)%100;
			return new FakeAi({ review:rated < (peak ? 39 : 15) ? 0.9 : 0.1, clairicReview:rated < 6, spoilers:false, inputTokens:model.includes('clef') ? 263:544 }).run(model,input,options);
		} };
		const report = await runOnce(env, { jetstream:new FakeJetstream(frames), ai, now:() => now, fetch, log:() => {} });
		if (report.status !== 'done' || !report.optOut?.available || report.stopped === 'flush_failed' || report.ai?.clef_db_error) throw new Error(JSON.stringify(report));
		for (const k of ['events','candidates','published','retracted','dropped']) summary[k] += report[k] ?? 0;
	}
	state.seq = seq;
	if (run+1 < runs) return new Response('ok');
	const top = (i) => Object.entries(groups).sort((a,b) => b[1][i]-a[1][i]).slice(0,10);
	// Out-of-band checks after the meter: work retained and total billed holds must agree too.
	const spend = await DB.prepare("SELECT reserved_pico, attempts FROM budget_month WHERE month = '2026-12'").first();
	let pending = await DB.prepare("SELECT count(*) AS n FROM posts WHERE status = 'pending'").first('n');
	if (COMPACT) pending += await DB.prepare("SELECT coalesce(sum(json_array_length(items)),0) AS n FROM live_pages WHERE kind = 'pending'").first('n');
	return Response.json({ runs, ...summary, pending, ...spend, ...totals, queues, topReads:top(0), topWrites:top(1) });
} };
