/**
 * Local backfill CLI. Read-only against Hubble, writes only a local SQLite file.
 *
 *   pnpm backfill collect --critics <file> [--did <did> ...] [--limit N] [--refresh]
 *   pnpm backfill status
 *   pnpm backfill export --out <file.sql> [--max N]
 *
 * Environment: BACKFILL_USER_AGENT (required for collect), BACKFILL_DB (default
 * .backfill/backfill.sqlite), BACKFILL_MAX_CAR_MB (default 256).
 */
import { mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { parseArgs } from 'node:util';
import { collectAll, openStore, parseCriticList, summarize, validateUserAgent } from './collect';
import { exportImportSql } from './export';

async function main(argv: string[]): Promise<number> {
	const [command, ...rest] = argv;
	const { values } = parseArgs({
		args: rest,
		options: {
			critics: { type: 'string' },
			did: { type: 'string', multiple: true },
			limit: { type: 'string' },
			refresh: { type: 'boolean', default: false },
			out: { type: 'string' },
			max: { type: 'string' }
		},
		strict: true
	});
	const dbPath = process.env.BACKFILL_DB || '.backfill/backfill.sqlite';
	mkdirSync(dirname(dbPath), { recursive: true });
	const db = openStore(dbPath);

	if (command === 'collect') {
		const dids: string[] = [];
		if (values.critics) {
			if (/all_scored\.json$/.test(values.critics)) {
				throw new Error('all_scored.json is the unreviewed research set; pass a curated list instead');
			}
			dids.push(...parseCriticList(readFileSync(values.critics, 'utf8')));
		}
		for (const d of values.did ?? []) dids.push(...parseCriticList(d));
		if (dids.length === 0) throw new Error('pass --critics <file> or --did <did>');
		const userAgent = validateUserAgent(process.env.BACKFILL_USER_AGENT);
		const maxMb = Number(process.env.BACKFILL_MAX_CAR_MB || '256');
		const result = await collectAll(db, [...new Set(dids)], {
			userAgent,
			maxCarBytes: maxMb * 1024 * 1024,
			refresh: values.refresh,
			limit: values.limit ? Number(values.limit) : undefined
		});
		console.log(JSON.stringify({ ...result, ...summarize(db) }, null, 1));
		return 0;
	}
	if (command === 'status') {
		console.log(JSON.stringify(summarize(db), null, 1));
		return 0;
	}
	if (command === 'export') {
		if (!values.out) throw new Error('pass --out <file.sql>');
		const n = exportImportSql(db, values.out, { max: values.max ? Number(values.max) : undefined });
		console.log(`wrote ${n} candidates to ${values.out}`);
		return 0;
	}
	console.error('usage: pnpm backfill <collect|status|export> ...  (see README "Backfill")');
	return 2;
}

main(process.argv.slice(2)).then(
	(code) => process.exit(code),
	(e) => {
		console.error(String(e instanceof Error ? e.message : e));
		process.exit(1);
	}
);
