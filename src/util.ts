const encoder = new TextEncoder();

export function utf8Bytes(value: string): number {
	return encoder.encode(value).length;
}

/** Truncate to at most `maxBytes` UTF-8 bytes without splitting a code point. */
export function truncateBytes(value: string, maxBytes: number): string {
	if (utf8Bytes(value) <= maxBytes) return value;
	let out = '';
	let used = 0;
	for (const ch of value) {
		const size = utf8Bytes(ch);
		if (used + size > maxBytes) break;
		out += ch;
		used += size;
	}
	return out;
}

/** Title normalization used for grounding checks and TMDB matching. */
export function normalizeTitle(value: string): string {
	return value
		.normalize('NFKD')
		.replace(/\p{M}+/gu, '')
		.toLowerCase()
		.replace(/&/g, ' and ')
		.replace(/['’`]/g, '')
		.replace(/[^\p{L}\p{N}]+/gu, ' ')
		.trim()
		.replace(/^(the|a|an) /, '')
		.replace(/\s+/g, ' ');
}

/** Same as normalizeTitle but keeps leading articles, for substring checks in text. */
export function normalizeText(value: string): string {
	return ` ${value
		.normalize('NFKD')
		.replace(/\p{M}+/gu, '')
		.toLowerCase()
		.replace(/&/g, ' and ')
		.replace(/['’`]/g, '')
		.replace(/[^\p{L}\p{N}]+/gu, ' ')
		.trim()
		.replace(/\s+/g, ' ')} `;
}

export async function sha256Hex(value: string): Promise<string> {
	const digest = await crypto.subtle.digest('SHA-256', encoder.encode(value));
	return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

/** Deterministic record key for the mention of a source post. Valid for Lexicon key type "any". */
export async function mentionRkey(postUri: string): Promise<string> {
	return `m${(await sha256Hex(postUri)).slice(0, 32)}`;
}

export function postUri(did: string, rkey: string): string {
	return `at://${did}/app.bsky.feed.post/${rkey}`;
}

export function utcMonth(nowMs: number): string {
	return new Date(nowMs).toISOString().slice(0, 7);
}

export function utcDay(nowMs: number): string {
	return new Date(nowMs).toISOString().slice(0, 10);
}

export function daysInUtcMonth(nowMs: number): number {
	const d = new Date(nowMs);
	return new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 0)).getUTCDate();
}

export function parseTime(value: unknown): number | null {
	if (typeof value !== 'string' || value.length > 64) return null;
	const ms = Date.parse(value);
	return Number.isFinite(ms) ? ms : null;
}

export function sleep(ms: number): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, ms));
}
