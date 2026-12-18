import { writeCar } from '@atcute/car';
import * as CID from '@atcute/cid';
import { encode } from '@atcute/cbor';
import { exportRepoCar, prepareCommit } from '@atcute/repo';

export interface FixtureRecord {
	collection: string;
	rkey: string;
	record: Record<string, unknown>;
}

/** Build a real repo CAR (unsigned) with optional unreachable extra blocks. */
export async function buildRepoCar(did: string, records: FixtureRecord[], opts: { orphan?: Record<string, unknown> } = {}): Promise<Uint8Array> {
	const c = await prepareCommit({
		did,
		rev: '3n4vxp4jpad2h',
		prevData: null,
		writes: records.map((r) => ({ action: 'create' as const, ...r })),
		signer: { sign: async () => new Uint8Array(64) }
	});
	if (!opts.orphan) {
		const chunks = [...exportRepoCar({ blocks: c.newBlocks, commitCid: c.cid })];
		const out = new Uint8Array(chunks.reduce((a, b) => a + b.length, 0));
		let o = 0;
		for (const ch of chunks) {
			out.set(ch, o);
			o += ch.length;
		}
		return out;
	}
	const blocks = [...c.newBlocks].map(([cid, data]) => ({ cid: CID.toLinkBytes(cid), data }));
	const extra = encode(opts.orphan);
	blocks.push({ cid: CID.createSync(0x71, extra).bytes, data: extra });
	return writeCar([c.cid], blocks);
}

export const post = (rkey: string, text: string, extra: Record<string, unknown> = {}): FixtureRecord => ({
	collection: 'app.bsky.feed.post',
	rkey,
	record: { $type: 'app.bsky.feed.post', text, langs: ['en'], createdAt: '2024-03-01T12:00:00.000Z', ...extra }
});
