// Local only. Use Wrangler's pinned transitive dependencies, no new services or bindings.
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
const require = createRequire(createRequire(import.meta.url).resolve('wrangler'));
const { Miniflare, convertV4MiniflareOptions } = require('miniflare');
const { buildSync } = require('esbuild');
const base = 'efc0e3d6a34f44d97471d498b5426bf76bfced92';
const compact = '4d203682d9783aed331f9d226c5612fa93ba6c35';
const runs = Number(process.argv[2] || 36);
if (!Number.isInteger(runs) || runs < 1 || runs > 720) throw new Error('Expected 1 to 720 runs');
const baseline = new Map();
const dir = mkdtempSync(join(tmpdir(), 'discovery-'));
try {
	for (const version of [base, compact, 'working-tree']) {
		const root = version === 'working-tree' ? process.cwd() : join(dir, version);
		if (version !== 'working-tree') for (const part of ['src', 'migrations']) {
			mkdirSync(join(root, part), { recursive: true });
			const git = (...args) => execFileSync('git', args, { timeout: 10000, encoding: 'utf8' });
			for (const file of git('ls-tree', '-r', '--name-only', version, part).trim().split('\n')) {
				writeFileSync(join(root, file), git('show', `${version}:${file}`));
			}
		}
		const sql = readdirSync(join(root, 'migrations')).sort().flatMap((f) => readFileSync(join(root, 'migrations', f), 'utf8')
			.replace(/--[^\n]*/g, '').split(';').map((s) => s.trim()).filter(Boolean));
		const script = buildSync({ entryPoints: ['bench/worker.ts'], bundle: true, format: 'esm', write: false,
			alias: { pipeline: join(root, 'src/run.ts') }, define: { OLD: String(version === base), COMPACT: String(version === compact), SQL: JSON.stringify(sql) } }).outputFiles[0].text;
		for (const scenario of ['steady', 'peak', 'cutover', 'skipped']) {
			const mf = new Miniflare(convertV4MiniflareOptions({ workers: [{ name: 'bench', modules: true, script, compatibilityDate: '2026-12-01', d1Databases: ['DB'],
				outboundService: () => { throw new Error('network disabled'); } }] }));
			try {
				for (let run = 0; ; run++) {
					const response = await mf.dispatchFetch(`https://test/${scenario}?runs=${runs}&run=${run}`);
					const body = await response.text();
					if (!response.ok) throw new Error(body);
					if (body === 'ok') continue;
					const result = JSON.parse(body);
					console.log(JSON.stringify({ version, scenario, ...result }));
					if (version === 'working-tree' && scenario === 'skipped') {
						for (const [index, stats] of Object.entries(result.queues)) {
							const fallback = index === 'posts_missing_spoilers';
							if (stats.queries > result.runs * (fallback ? 3 : 1) || stats.peak > (fallback ? 305 : 105)) {
								throw new Error(`Unbounded skipped backlog scan: ${index}`);
							}
						}
					}
					if (version === base) baseline.set(scenario, result);
					else for (const key of ['events', 'candidates', 'calls', 'published', 'retracted', 'pending', 'attempts', 'reserved_pico']) {
						if (baseline.get(scenario)[key] !== result[key]) throw new Error(`${scenario} mismatch: ${key}`);
					}
					break;
				}
			} finally { await mf.dispose(); }
		}
	}
} finally { rmSync(dir, { recursive: true, force: true }); }
