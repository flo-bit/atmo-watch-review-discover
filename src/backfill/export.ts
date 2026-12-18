import { writeFileSync } from 'node:fs';
import type { DatabaseSync } from 'node:sqlite';

function sqlString(value: string | null): string {
	if (value === null) return 'NULL';
	return `'${value.replace(/\0/g, '').replace(/'/g, "''")}'`;
}

/**
 * Write collected candidates as an idempotent SQL import for the shared Worker D1.
 *
 * - Rows go into `posts` as source 'backfill', status 'pending', so the Worker handles AI,
 *   matching, publication, edits and deletes with its normal code.
 * - `ON CONFLICT (uri) DO NOTHING`: a post already tracked (live, published, rejected or
 *   imported earlier) is never inserted again, so nothing is charged or published twice.
 * - `bf_rank` is the post's newest-first position within its critic (over all collected rows,
 *   so it is stable across export batches), so the Worker's
 *   `ORDER BY bf_rank` takes the newest post of every critic before anyone's second.
 * - Local rows are marked exported only after the file is written.
 */
export function exportImportSql(db: DatabaseSync, out: string, opts: { max?: number; nowMs?: number } = {}): number {
	const rows = db
		.prepare(
			`SELECT * FROM (
			   SELECT uri, did, rkey, cid, text, link_title, subject_created_at, status,
			     row_number() OVER (PARTITION BY did ORDER BY subject_created_at DESC, rkey DESC) AS rank
			   FROM candidates
			 ) WHERE status = 'collected' ORDER BY rank, did LIMIT ?`
		)
		.all(opts.max ?? -1) as {
		uri: string;
		did: string;
		rkey: string;
		cid: string;
		text: string;
		link_title: string | null;
		subject_created_at: string;
		rank: number;
	}[];
	const now = opts.nowMs ?? Date.now();
	const lines = rows.map(
		(r) =>
			`INSERT INTO posts (uri, did, rkey, cid, status, text, link_title, subject_created_at, event_ms, updated_at, source, bf_rank) VALUES (` +
			[sqlString(r.uri), sqlString(r.did), sqlString(r.rkey), sqlString(r.cid), `'pending'`, sqlString(r.text), sqlString(r.link_title), sqlString(r.subject_created_at), now, now, `'backfill'`, r.rank].join(', ') +
			`) ON CONFLICT (uri) DO NOTHING;`
	);
	writeFileSync(out, lines.join('\n') + '\n');
	db.exec('BEGIN');
	try {
		const mark = db.prepare("UPDATE candidates SET status = 'exported' WHERE uri = ? AND status = 'collected'");
		for (const r of rows) mark.run(r.uri);
		db.exec('COMMIT');
	} catch (e) {
		db.exec('ROLLBACK');
		throw e;
	}
	return rows.length;
}
