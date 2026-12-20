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
const runs = Number(process.argv[2] || 36);
if (!Number.isInteger(runs) || runs < 1 || runs > 720) throw new Error('Expected 1 to 720 runs');
const baseline = new Map();
const dir = mkdtempSync(join(tmpdir(), 'discovery-'));
try {
	for (const part of ['src', 'migrations']) {
		mkdirSync(join(dir, part));
		const git = (...args) => execFileSync('git', args, { timeout: 10000, encoding: 'utf8' });
		for (const file of git('ls-tree', '-r', '--name-only', base, part).trim().split('\n')) {
			writeFileSync(join(dir, file), git('show', `${base}:${file}`));
		}
	}
	for (const old of [true, false]) {
		const root = old ? dir : process.cwd();
		const sql = readdirSync(join(root, 'migrations')).sort().flatMap((f) => readFileSync(join(root, 'migrations', f), 'utf8')
			.replace(/--[^\n]*/g, '').split(';').map((s) => s.trim()).filter(Boolean));
		const script = buildSync({ entryPoints: ['bench/worker.ts'], bundle: true, format: 'esm', write: false,
			alias: { pipeline: join(root, 'src/run.ts') }, define: { OLD: String(old), SQL: JSON.stringify(sql) } }).outputFiles[0].text;
		for (const scenario of ['steady', 'peak', 'cutover']) {
			const mf = new Miniflare(convertV4MiniflareOptions({ workers: [{ name: 'bench', modules: true, script, compatibilityDate: '2026-12-01', d1Databases: ['DB'],
				outboundService: () => { throw new Error('network disabled'); } }] }));
			try {
				for (let run = 0; ; run++) {
					const response = await mf.dispatchFetch(`https://test/${scenario}?runs=${runs}&run=${run}`);
					const body = await response.text();
					if (!response.ok) throw new Error(body);
					if (body === 'ok') continue;
					const result = JSON.parse(body);
					console.log(JSON.stringify({ version: old ? base : 'working-tree', scenario, ...result }));
					if (old) baseline.set(scenario, result);
					else for (const key of ['events', 'candidates', 'calls', 'published', 'retracted', 'pending', 'attempts', 'reserved_pico']) {
						if (baseline.get(scenario)[key] !== result[key]) throw new Error(`${scenario} mismatch: ${key}`);
					}
					break;
				}
			} finally { await mf.dispose(); }
		}
	}
} finally { rmSync(dir, { recursive: true, force: true }); }
