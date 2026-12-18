import { parseTime, truncateBytes } from './util';

export const MAX_TEXT_BYTES = 3000;
export const MAX_LINK_TITLE_BYTES = 300;
/** Posts dated more than this after the event are treated as invalid metadata. */
const FUTURE_SKEW_MS = 5 * 60_000;

/** Strict AT Protocol datetime: RFC 3339 with mandatory timezone. */
const DATETIME_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$/;

export function isAtprotoDatetime(value: unknown): value is string {
	return typeof value === 'string' && DATETIME_RE.test(value) && parseTime(value) !== null && !value.startsWith('0000');
}

const MOVIE_URL_RE =
	/(?:letterboxd\.com\/|boxd\.it\/|imdb\.com\/title\/tt\d|themoviedb\.org\/movie\/|rottentomatoes\.com\/m\/)/i;
const STRONG_RE =
	/\b(?:re-?watched|watched|filmsky|film ?review|movie ?review|letterboxd|cinematography|screenplay)\b|#(?:filmsky|filmreview|moviereview|letterboxd)\b/i;
const RATING_RE = /(?:\b(?:10|[0-9](?:\.5)?)\s?\/\s?10\b|[★⭐]{2,}|\b[0-5](?:\.5)?\s?\/\s?5\b)/u;
const FILM_WORD_RE = /\b(?:movie|movies|film|films|cinema|flick)\b/i;
const OPINION_RE =
	/\b(?:i|i'm|im|i've|ive|my|me|we)\b|\b(?:loved?|hated?|liked?|enjoyed|great|good|bad|awful|terrible|amazing|masterpiece|boring|overrated|underrated|favou?rite|best|worst|brilliant|beautiful|stunning|mid|fun|disappointing|incredible|perfect|recommend|saw|seen)\b/i;

export interface PostRecord {
	text?: unknown;
	langs?: unknown;
	reply?: unknown;
	createdAt?: unknown;
	embed?: unknown;
	facets?: unknown;
}

export interface Candidate {
	text: string;
	linkTitle: string | null;
	subjectCreatedAt: string;
}

export type FilterResult = { ok: true; candidate: Candidate } | { ok: false; reason: string };

function isEnglish(langs: unknown): boolean {
	if (!Array.isArray(langs) || langs.length === 0 || langs.length > 3) return false;
	return langs.some((l) => typeof l === 'string' && (l.toLowerCase() === 'en' || l.toLowerCase().startsWith('en-')));
}

/** External link, from a plain external embed or a record-with-media embed. */
function externalEmbed(embed: unknown): { uri: string; title: string } | null {
	if (!embed || typeof embed !== 'object') return null;
	const e = embed as Record<string, unknown>;
	const ext =
		e.$type === 'app.bsky.embed.external'
			? e.external
			: e.$type === 'app.bsky.embed.recordWithMedia'
				? (e.media as Record<string, unknown> | undefined)?.external
				: undefined;
	if (!ext || typeof ext !== 'object') return null;
	const x = ext as Record<string, unknown>;
	return {
		uri: typeof x.uri === 'string' ? x.uri.slice(0, 1000) : '',
		title: typeof x.title === 'string' ? x.title : ''
	};
}

function facetLinks(facets: unknown): string[] {
	if (!Array.isArray(facets)) return [];
	const out: string[] = [];
	for (const f of facets.slice(0, 50)) {
		const features = (f as { features?: unknown })?.features;
		if (!Array.isArray(features)) continue;
		for (const feat of features.slice(0, 10)) {
			const uri = (feat as { uri?: unknown })?.uri;
			if (typeof uri === 'string') out.push(uri.slice(0, 1000));
		}
	}
	return out;
}

export function matchesNarrowFilter(text: string, links: string[]): boolean {
	if (links.some((l) => MOVIE_URL_RE.test(l)) || MOVIE_URL_RE.test(text)) return true;
	if (STRONG_RE.test(text) || RATING_RE.test(text)) return true;
	return FILM_WORD_RE.test(text) && OPINION_RE.test(text);
}

/**
 * Cheap local filter for new creates. Never used for cleanup: updates and deletes
 * are always handled regardless of language or age.
 */
export function filterCreate(record: PostRecord, eventMs: number, freshnessMs: number): FilterResult {
	if (record.reply !== undefined) return { ok: false, reason: 'reply' };
	if (!isEnglish(record.langs)) return { ok: false, reason: 'lang' };
	if (typeof record.text !== 'string' || record.text.trim().length === 0) return { ok: false, reason: 'empty' };
	if (!isAtprotoDatetime(record.createdAt)) return { ok: false, reason: 'created_at' };
	const createdMs = parseTime(record.createdAt)!;
	if (createdMs > eventMs + FUTURE_SKEW_MS) return { ok: false, reason: 'future' };
	if (createdMs < eventMs - freshnessMs) return { ok: false, reason: 'stale' };

	const ext = externalEmbed(record.embed);
	const links = facetLinks(record.facets);
	if (ext?.uri) links.push(ext.uri);
	if (!matchesNarrowFilter(record.text, links)) return { ok: false, reason: 'filter' };

	const title = ext?.title.replace(/\s+/g, ' ').trim() ?? '';
	return {
		ok: true,
		candidate: {
			text: truncateBytes(record.text, MAX_TEXT_BYTES),
			linkTitle: title ? truncateBytes(title, MAX_LINK_TITLE_BYTES) : null,
			subjectCreatedAt: record.createdAt
		}
	};
}

/**
 * Text and link preview title of a post record, bounded like candidates. Used to rehydrate
 * already-decided posts from the AppView for spoiler classification. Null if there is no text.
 */
export function postTextAndLink(record: PostRecord | undefined): { text: string; linkTitle: string | null } | null {
	if (!record || typeof record.text !== 'string' || record.text.trim().length === 0) return null;
	const title = externalEmbed(record.embed)?.title.replace(/\s+/g, ' ').trim() ?? '';
	return {
		text: truncateBytes(record.text, MAX_TEXT_BYTES),
		linkTitle: title ? truncateBytes(title, MAX_LINK_TITLE_BYTES) : null
	};
}
