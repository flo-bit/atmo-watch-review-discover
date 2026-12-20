import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

/**
 * Minimal D1 stand-in on Node's built-in SQLite (D1 is SQLite). Batches are transactions,
 * as in D1. Only the API surface this service uses is implemented.
 */
class Stmt {
	constructor(
		private readonly db: FakeD1,
		readonly sql: string,
		readonly params: SQLInputValue[] = []
	) {}
	bind(...values: unknown[]): Stmt {
		return new Stmt(this.db, this.sql, values.map((v) => (v === undefined ? null : (v as SQLInputValue))));
	}
	exec(): { results: Record<string, unknown>[]; meta: { changes: number } } {
		this.db.beforeStatement?.(this.sql);
		const s = this.db.sqlite.prepare(this.sql);
		if (s.columns().length > 0) {
			const rows = s.all(...this.params) as Record<string, unknown>[];
			return { results: rows.map((r) => ({ ...r })), meta: { changes: 0 } };
		}
		const info = s.run(...this.params);
		return { results: [], meta: { changes: Number(info.changes) } };
	}
	async run() {
		return { success: true, ...this.exec() };
	}
	async all() {
		return { success: true, ...this.exec() };
	}
	async first(col?: string) {
		const row = this.exec().results[0] ?? null;
		if (row && col) return row[col];
		return row;
	}
}

export class FakeD1 {
	readonly sqlite = new DatabaseSync(':memory:');
	/** Test hook: throw from here to simulate a D1 failure. */
	beforeStatement?: (sql: string) => void;

	prepare(sql: string): Stmt {
		return new Stmt(this, sql);
	}
	async batch(stmts: Stmt[]) {
		this.sqlite.exec('BEGIN');
		try {
			const out = stmts.map((s) => ({ success: true, ...s.exec() }));
			this.sqlite.exec('COMMIT');
			return out;
		} catch (e) {
			this.sqlite.exec('ROLLBACK');
			throw e;
		}
	}
	async exec(sql: string) {
		this.sqlite.exec(sql);
		return { count: 0, duration: 0 };
	}
	query<T = Record<string, unknown>>(sql: string, ...params: unknown[]): T[] {
		return this.sqlite.prepare(sql).all(...(params as SQLInputValue[])) as T[];
	}
}

/** Logical queue view for pipeline assertions. Seen pages store keys and expiry only. */
export function tracked(fake: FakeD1) {
	return fake.query<{ uri: string; cid: string; status: string; text: string | null; reason: string | null }>(`
		SELECT uri, cid, status, text, reason FROM posts UNION ALL
		SELECT value->>'uri', value->>'cid', CASE kind WHEN 'seen' THEN 'rejected' ELSE 'pending' END, value->>'text', NULL
		FROM live_pages, json_each(items) ORDER BY uri`);
}

export function createDb(): { d1: D1Database; fake: FakeD1 } {
	const fake = new FakeD1();
	const dir = join(import.meta.dirname, '..', 'migrations');
	for (const file of readdirSync(dir).sort()) fake.sqlite.exec(readFileSync(join(dir, file), 'utf8'));
	return { d1: fake as unknown as D1Database, fake };
}
