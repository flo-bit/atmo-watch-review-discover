import { normalizeTitle } from './util';

export interface TmdbMovie {
	id: number;
	title?: string;
	original_title?: string;
	release_date?: string;
	adult?: boolean;
	video?: boolean;
}

export type Resolution =
	| { ok: true; tmdbId: number }
	| { ok: false; reason: 'no_match' | 'ambiguous' | 'error' | 'unsupported' };

/** Strip a trailing "(2019)" or " 2019" from a title and return the year separately. */
export function splitTitleYear(title: string): { title: string; year: number | null } {
	const m = title.match(/^(.*\S)\s*[([]\s*(18[7-9]\d|19\d\d|20\d\d)\s*[)\]]\s*$/);
	if (m) return { title: m[1], year: Number(m[2]) };
	return { title, year: null };
}

function releaseYear(movie: TmdbMovie): number | null {
	const y = movie.release_date?.slice(0, 4);
	return y && /^\d{4}$/.test(y) ? Number(y) : null;
}

export const YEAR_TOLERANCE = 2;

/**
 * Conservative: first-page results whose title or original title equals the normalized
 * query. Without a year there must be exactly one. With a year, a unique exact-year match
 * wins; otherwise exactly one match within +-2 years (inclusive) is accepted. Two or more
 * at the best tier, or several inside the window with none exact, abstain. No popularity
 * fallback, so remakes are never guessed.
 */
export function pickMovie(results: TmdbMovie[], title: string, year: number | null): Resolution {
	const want = normalizeTitle(title);
	if (want.length < 2) return { ok: false, reason: 'unsupported' };
	const exact = results.filter(
		(m) =>
			Number.isSafeInteger(m.id) &&
			m.id > 0 &&
			!m.adult &&
			!m.video &&
			[m.title, m.original_title].some((t) => typeof t === 'string' && normalizeTitle(t) === want)
	);
	const unique = (list: TmdbMovie[]): Resolution =>
		list.length === 1 ? { ok: true, tmdbId: list[0].id } : { ok: false, reason: list.length === 0 ? 'no_match' : 'ambiguous' };
	if (year === null) return unique(exact);
	const sameYear = exact.filter((m) => releaseYear(m) === year);
	if (sameYear.length > 0) return unique(sameYear);
	return unique(
		exact.filter((m) => {
			const y = releaseYear(m);
			return y !== null && Math.abs(y - year) <= YEAR_TOLERANCE;
		})
	);
}

export async function resolveMovie(
	token: string,
	title: string,
	explicitYear: number | null,
	fetcher: typeof fetch = fetch
): Promise<Resolution> {
	const split = splitTitleYear(title);
	const year = explicitYear ?? split.year;
	if (explicitYear !== null && split.year !== null && explicitYear !== split.year) {
		return { ok: false, reason: 'ambiguous' };
	}
	const url = new URL('https://api.themoviedb.org/3/search/movie');
	url.searchParams.set('query', split.title);
	url.searchParams.set('include_adult', 'false');
	url.searchParams.set('language', 'en-US');
	url.searchParams.set('page', '1');
	try {
		const res = await fetcher(url, {
			headers: { authorization: `Bearer ${token}`, accept: 'application/json' },
			signal: AbortSignal.timeout(8000)
		});
		if (!res.ok) {
			await res.body?.cancel();
			return { ok: false, reason: 'error' };
		}
		const body = (await res.json()) as { results?: unknown };
		if (!Array.isArray(body.results)) return { ok: false, reason: 'error' };
		return pickMovie(body.results as TmdbMovie[], split.title, year);
	} catch {
		return { ok: false, reason: 'error' };
	}
}
