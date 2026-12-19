# Review discovery operations

A scheduled Cloudflare Worker that finds public Bluesky posts reviewing a movie and publishes a small `watch.atmo.movie.mention` record for each one. The records go to a dedicated publishing account. [atmo.watch](https://atmo.watch) indexes those associations and fetches the original posts from Bluesky for display. The [Watch app](https://github.com/flo-bit/atmo-watch) lives in a separate repository.

No UI, queue, Durable Object, Contrail or separate server. D1 holds only operational state. The publishing account's PDS is the source of truth for published mentions.

## How a run works

Two crons share one Worker:

- **Main run**, even minutes (`*/2 * * * *`): everything below. It holds the main D1 lease.
- **Backfill AI job**, odd minutes (`1-59/2 * * * *`): only AI and matching for imported backfill rows (see "Backfill"). It has its own lease and its own per-invocation limits, and never touches Jetstream, live rows or the PDS.

Each main run takes a single-writer lease in D1, then:

1. **Retractions.** Deletes mentions whose source post was deleted or edited, or that failed the pre-publication check. This step ignores the AI budget, the mode's AI settings, language and age.
2. **Ingest** (at most 45 s and `MAX_EVENTS_PER_RUN` events). Connects to the pinned Jetstream v2 host for `app.bsky.feed.post` commits, starting from the stored `seq`.
   - The cursor is inclusive and delivery is at-least-once, so events with `seq <=` the checkpoint are skipped.
   - New creates must pass a cheap local filter: English `langs`, not a reply, a valid `createdAt` that is no more than `FRESHNESS_MINUTES` older than the event time and not in the future, and narrow movie or review cues.
   - Burst imports of old posts are dropped here, because freshness compares `createdAt` with the event time, not with the processing time.
   - Rejected creates are never written to D1. A batch keeps at most 3 candidates per account.
   - Updates and deletes always invalidate known rows. A create then delete in one batch nets out.
   - Candidates, invalidations and the checkpoint commit in one D1 transaction every 15 s or 40,000 events. The transaction is fenced on the lease token. If it fails, nothing commits and the next run replays the batch.
   - The run stops when it reaches events newer than its own start time.
3. **Opt-outs** (`dry-run`, `live`, and `ingest` with a publisher). Loads the opt-out sets (see "Opt-outs") and, in one D1 transaction, moves every tracked row of an opted-out author out of the queues. If the sets are unavailable, steps 4 to 6 are skipped for this run.
4. **AI** (`dry-run` and `live` only, at most `AI_MAX_CALLS_PER_RUN` calls). Takes fresh pending posts, newest first, skipping opted-out and unknown authors.
   - Work runs in waves of up to 50 rows. One D1 batch reserves every hold, at most `AI_CONCURRENCY` calls run at once, and one batch settles them and applies the row updates.
   - Clef Flash answers one `noul` review question (kept at 0.50 or above) and one five-level `score` for sentiment, mapped to an integer from -100 to 100.
   - Survivors go to Clairic Flash for `review` (must be `true`) and `title` only, the two fields the benchmark measured.
   - Post text and the link preview title are labelled separately as untrusted input. The prompts tell both models to ignore instructions inside posts.
5. **Matching.** The generated title must appear in the author's text or, failing that, in the link title. Generic titles are refused.
   - A release year is derived locally, only when written directly after the title (`Dune (1984)`, `Dune [1984]`, `Dune 1984`) in the text or link title. Different adjacent years abstain (`year_conflict`). A year in the generated title that differs from the adjacent year also abstains.
   - TMDB `search/movie`, first page, results whose title or original title matches after normalization.
     - Without a year there must be exactly one.
     - With a year, a single exact-year match wins. Otherwise exactly one match within ±2 years (inclusive) is accepted.
     - Ties at the best tier abstain. There is no popularity fallback, so remakes without a year abstain.
   - Text is cleared as soon as a post is matched or rejected.
6. **Publish** (`live` only). Live mentions first, then backfill, up to `PUBLISH_PER_RUN` in one `com.atproto.repo.applyWrites` call.
   - Each post is rechecked on the public AppView first. It must still exist with the same CID and author, and carry no `!no-unauthenticated`, `!hide`, `!takedown` or adult labels.
   - Records are created at a deterministic rkey (`m` plus the first 32 hex characters of sha256 of the post URI). A create never overwrites: if the key exists, the whole commit is refused.
   - Write points are reserved in D1 first (see "PDS write limits"), then the rows are marked `write_state = 'sent'`.
   - A complete, valid response marks the rows published. A 401 or 429 means nothing was written, so the rows are cleared for retry. Anything else (timeouts, 5xx, a 400 from an existing key) leaves them `sent`.
   - Before any row marked `sent` is sent again, it is read back with `getRecord`:
     - Our record for this exact post version (`subject.uri` and `subject.cid` match): published, with no second write.
     - Absent: cleared and sent again.
     - Anything else at the key: never overwritten or deleted. The row is rejected as `rkey_conflict`.
   - Rows the legacy `putRecord` version attempted (`attempts > 0`) are verified the same way, so an existing record is adopted, not rewritten.
   - If a source is deleted or edited while the call is in flight, the row has already moved to `retract`, and the new record is deleted next run.
   - Nothing is ever posted to Bluesky feeds.
7. **Cleanup.**
   - Pending rows expire after 24 h.
   - Rejected and dry-run tombstones are deleted after 6 h. They only exist to stop duplicate delivery from spending again.
   - Attempt logs are deleted after 70 days.

### Failure handling

| Situation | Behavior |
|---|---|
| Worker timeout or crash mid-run | Uncommitted events are replayed from the last checkpoint. The lease expires after 5 min. |
| Overlapping cron runs | The second run sees the lease and exits. |
| Stale holder writes after losing the lease | The checkpoint transaction and AI reservations are fenced on the lease token and fail. |
| Jetstream disconnect | Partial progress up to the last flush is kept. |
| `CursorTooOld` | The checkpoint resets to the live tip and the gap is recorded in `meta` (`gaps`, `last_gap`). Missed creates are not recovered. Deletes and edits in the gap are also missed; see "Stale associations". |
| `FutureCursor` (HTTP error before upgrade, or a `#info` frame after it), `OutdatedCursor` `#info`, or a `seq` below the cursor or going backwards | Stops without committing the uncommitted batch and keeps the checkpoint. Needs a person to look. |
| `JETSTREAM_URL` or `PUBLISHER_DID` differs from the value pinned in D1 (`meta.pinned_jetstream`, `meta.pinned_publisher`) | The run stops with `pin_mismatch` before connecting or logging in. See "Changing the source or publisher". |
| Post deleted, then recreated at the same URI | The old version is retracted even if the new one is dropped because pending is full. |
| AI error or timeout | The full hold stays charged. The post backs off and is rejected after 4 attempts. |
| TMDB error | Backoff and retry. No-match or ambiguous abstains. |
| PDS error | Backoff. A publish is abandoned (and retracted) after 4 attempts. Retractions are retried forever. Redirects from the PDS or DID resolution are treated as errors. |
| Put applied but response lost | The retry writes the identical record. `createdAt` is fixed in D1 when publication is decided. |
| `listRecords` returns 200 with a malformed body | The `retract` run fails and keeps all tracking rows. |
| `putRecord` or `deleteRecord` returns 2xx with HTML, an empty body or a non-object | Treated as a failure. The row stays `publishing` or `retract` and is retried. A delete accepts an empty JSON object `{}`. |
| `putRecord` returns a different record URI or a malformed CID | Treated as a failure and retried. The CID's shape is checked, not recomputed. |
| Pending table full (`MAX_PENDING`) | New candidates are dropped and counted in `meta.dropped_pending_full`. |

### Stale associations

Published mentions are never rechecked. The service fetches a post from the AppView only once, just before publishing, to confirm it still exists with the same CID and author and has no hiding or adult labels. After that, it only reacts to deletes and edits it sees on Jetstream. These are retracted at once, whatever the language, the post's age or the state of the AI budget.

This leaves two known ways for a mention to go stale:

- **Cursor gaps.** A delete or edit that happens during a `CursorTooOld` gap is never seen. The mention keeps pointing at a post that no longer exists or has changed. Gaps are counted in `meta.gaps`.
- **Moderation after publication.** Labels or takedowns applied later are not noticed.

Both are acceptable because the mention holds a `strongRef`. Consumers must still hydrate the post and apply their own moderation, and a missing post or a CID mismatch shows the mention is stale. There is no maintenance service or automatic reconciliation. `MODE=retract` removes everything if needed.

## Opt-outs

An author is opted out if they block atmo.watch on Bluesky, or if their `community.lexicon.preference.ai` records deny AI inference. Both are treated the same:

- Their posts never reach the models: not live, backfill, stage 2 or spoiler retro classification.
- Nothing of theirs is published, and published spoiler records are not updated.
- Every association already tracked for them is retracted, including authors who have stopped posting, backfill rows, rows in flight and dry-run decisions.

Unblocking or allowing inference again only affects new posts. Retracted mentions are not recreated.

### Sources

Each main run loads three whole sets with public, unauthenticated reads. There are no requests per author.

| Set | Source | Measured on 2026-12-19 |
|---|---|---|
| Inference preferences | Alluvium `GET /alluvium/head`, then `GET /export?collection=community.lexicon.preference.ai` only when the snapshot changed | 3,414 records from 3,413 accounts, 2.2 MB, one request of about 1.3 s; 3,050 deny inference |
| Blocks of atmo.watch | Constellation `blue.microcosm.links.getBacklinks?subject=<publisher DID>&source=app.bsky.graph.block:subject`, 100 per page | 0 blockers, one request. Positive control: bsky.app returns 12,924 in pages, and the AppView's `getRelationships` confirms sampled entries as `blockedBy` |
| Accounts with preference records | Relay `com.atproto.sync.listReposByCollection` | 3,640 accounts, two requests |

- **Preferences.** One verdict per account from all its records ([lexicon](https://lexicon.garden/lexicon/did:plc:mtr7qrqtcyseedx3jyr5o7db/community.lexicon.preference.ai), schema verified at its authority):
  - Only `preferences.inference.allow` counts. `training`, `embedding` and `syntheticContent` are ignored.
  - Overrides that apply to us win over the account-wide default. An applicable override is an `entityScope` naming `atmo.watch` or the publisher DID, or a `collectionScope` for `app.bsky.feed.post`. If any applicable override denies, the account is denied; otherwise any that allows wins.
  - Without an applicable override, a `globalScope` record with `allow: false` denies.
  - Scope types match the full ref or `#ref`, in any case. The snapshot contains both `#globalScope` and `#globalscope`. The record key alone (`self`) is never trusted.
  - Overrides for other entities or collections are ignored.
- **Unknown accounts.** Some accounts are skipped but not retracted:
  - A denial under a missing or unknown scope.
  - A relevant value that cannot be read.
  - An account the relay lists for the collection that is missing from the snapshot (227 on 2026-12-19). In a sample of 15 such accounts, 11 repos were gone, 3 were active and denied inference, and 1 was unreachable.

  These authors are treated as opted out for processing only. Nothing of theirs is deleted on that basis.
- **Blocks.** Only direct `app.bsky.graph.block` records count. Blocks through a subscribed moderation list are not covered: atmo.watch is on no lists (Constellation shows 0 `listitem` backlinks), and resolving lists would need per-list lookups. Constellation's `total` also counts records it then hides (for example from deactivated accounts), so a page may hold fewer records than `total`.

### Freshness and caching

- The computed sets are cached in one `meta` row (`optout_cache`, about 230 kB at today's size) for 100 seconds. Each main run therefore reloads blocks and the relay listing, and the odd-minute job reuses the main run's result.
- The 2.2 MB export is downloaded again only when Alluvium's snapshot cursor changes, about once an hour.
- **Latency.**
  - A new block takes effect within one main run, about 2 to 4 minutes, plus Constellation's indexing delay (seconds).
  - A new or changed preference record takes effect after Alluvium's next hourly build, so up to about 1 to 2 hours.
  - A post can be processed by AI in that window. Once the denial is visible, all of the author's mentions are retracted anyway.

### Fail closed

A load either succeeds completely or counts as unavailable. Any of these makes it unavailable:

- An HTTP error, a timeout (20 s per request, 40 s for the whole refresh), malformed JSON or a malformed DID.
- An export without its end line, or with a record count that differs from the end line.
- An Alluvium head that excludes the collection, or a snapshot older than 4 hours.
- A Constellation or relay cursor that is missing, malformed or repeated, or more Constellation records than its `total`.
- More than 100 Constellation pages, 25 relay pages or 15,000 accounts per source, or a cache row over 1.8 MB.

While the sets are unavailable (`optout_unavailable` in the log, `optOut.available: false` in the run line):

- There is no AI (live, backfill, spoiler retro), no publishing and no spoiler record updates.
- Ingest, the checkpoint and retractions already queued keep running.
- No new opt-out retractions are queued.
- Each run tries again. A cached set is never used after its snapshot turns 4 hours old.

### Retraction

The main run's opt-out step uses two statements, with the deny set bound once as a JSON array through `json_each`, so the statement count does not grow with the set size:

- **Possibly on the PDS** (`published`, or `publishing` that was sent or attempted): moved to `retract` with reason `opted_out`. The existing retraction step deletes them under the delete tier of the write points, the 429 backoff and endless retries with backoff. It deletes only our record at the deterministic key, at up to 100 a run.
- **Everything else** (`pending`, `dry_run`, never-sent `publishing`): becomes a `rejected` tombstone with reason `opted_out`, so it is never processed or published, even when Jetstream delivers it again or a dry run is switched to live.

The retraction runs from D1, which tracks every mention this service published. A mention that exists only on the PDS (for example after D1 was reset) is not found this way; `MODE=retract` covers that case. On 2026-12-19 the publisher repo held 10,828 mentions from 841 authors, of which 3 mentions from 3 authors belong to accounts that currently deny inference.

### Cost and limits

- Per main run: 3 to 4 public requests, plus the 2.2 MB export once an hour. The odd-minute job usually makes none.
- D1: one cached `meta` read and two indexed `UPDATE`s. Each work query adds `did NOT IN (SELECT value FROM json_each(?))`.
- Measured in local workerd with the real sets (3,050 denied, 227 unknown, a 107 kB bound JSON array, 2,000 tracked rows):
  - A full refresh took 1.8 s.
  - A cached load took 5 to 9 ms.
  - Applying denials took 5 to 18 ms.
- The bound array is a string parameter, not one parameter per DID, so D1's 100-parameter and 100 KB statement-length limits do not apply to it. The 2 MB string limit does, and the 15,000-account caps keep the arrays well below it.
- No AI is spent and no write points are used to load the sets.

### Configuration

| Variable | Default | |
|---|---|---|
| `ALLUVIUM_URL` | `https://backfill.atmo.tools` | Preference snapshot |
| `CONSTELLATION_URL` | `https://constellation.microcosm.blue` | Block backlinks |
| `RELAY_URL` | `https://relay1.us-east.bsky.network` | Coverage check |
| `OPTOUT_HANDLE` | `atmo.watch` | Matched by `entityScope` overrides |
| `OPTOUT_SUBJECT_DID` | `PUBLISHER_DID` | Only for a dry run without a publisher. With a publisher, it must equal `PUBLISHER_DID`. |

### Checks

```sql
-- opted-out rows still to be deleted, and dropped candidates
SELECT status, count(*) FROM posts WHERE reason = 'opted_out' GROUP BY 1;
-- age of the cached sets and snapshot
SELECT json_extract(value, '$.at') AS loaded_ms, json_extract(value, '$.timeUs') / 1000 AS snapshot_ms,
       json_array_length(value, '$.prefDeny') AS pref_deny, json_array_length(value, '$.blocks') AS blocks,
       json_array_length(value, '$.relayMissing') + json_array_length(value, '$.prefUnknown') AS unknown
FROM meta WHERE key = 'optout_cache';
```

To force a reload, run `DELETE FROM meta WHERE key = 'optout_cache'`.

### Rollout

1. Apply `0005_optout.sql` remotely (`wrangler d1 migrations apply review-discovery --remote`). It only adds the `posts (did, status)` index, so the running version is unaffected.
2. Deploy. The first main run downloads the snapshot and queues retractions for opted-out authors: 3 mentions as of 2026-12-19, deleted in that run or the next under the delete write points. Check the `optOut` field in the `run` log line (`available: true`, `toRetract`, `dropped`).
3. If `optOut.available` stays false, AI and publishing pause. Look at the `optout_unavailable` reason. Retractions and ingest keep working.

## Record

[`lexicons/watch/atmo/movie/mention.json`](lexicons/watch/atmo/movie/mention.json):

```json
{
  "$type": "watch.atmo.movie.mention",
  "subject": { "uri": "at://did:plc:author/app.bsky.feed.post/3abc", "cid": "bafy..." },
  "author": "did:plc:author",
  "subjectCreatedAt": "2026-12-18T11:59:00.000Z",
  "tmdbId": 346648,
  "sentiment": 80,
  "containsSpoilers": true,
  "createdAt": "2026-12-18T12:01:00.000Z"
}
```

- `author` is always derived from `subject.uri`. It is never the publisher's DID, and the service refuses to describe the publisher's own posts.
- `subjectCreatedAt` is the source post's own `createdAt`, validated as a datetime. It is not the ingestion time.
- `sentiment` is a model estimate, not a rating. It is omitted when unknown.
- `containsSpoilers` is optional. It is true when the post itself reveals deaths, twists, endings, surprise cameos or post-credits scenes, or carries an explicit spoiler warning. It is false otherwise. It is omitted when unknown, and on older records classified as false.
- No post text, title or preview content is copied.
- The key type is `any` because the rkey is derived from the source URI.

## Cost controls

### AI budget in code (primary guard)

All amounts are **gross**: published Workers AI token rates (Clef Flash $0.038 and Clairic Flash $0.10 per million input tokens). No fee is added, and the daily free neuron allowance is not assumed. Real postpaid charges can only be lower.

| Pool | Setting | Default | Max | Window |
|---|---|---|---|---|
| Live | `AI_MONTHLY_LIMIT_MICRO_USD` | 5,000,000 ($5) | 8,000,000 | UTC month, paced by day |
| Backfill | `BACKFILL_LIMIT_MICRO_USD` | 0 (off) | 10,000,000 | one-time, never resets |
| Both | `AI_WINDOW_LIMIT_MICRO_USD` | 15,000,000 | 15,000,000 | rolling 31 UTC days |

- **Live.** Keep $5 while the backfill runs. Afterwards it can be raised to about $8 to make use of the free daily allowance. Small overruns are acceptable; the gateway rule is the hard stop.
- **Backfill.** A separate one-time pool, counted across every run, including paid dry runs. It never draws on the live pool.
- **Window.** Both pools together over the last 31 UTC days. This keeps the gateway's $15 sliding 30-day spend rule from being reached. Backfill can only use the window minus a full live month, so live keeps priority.
- **Reserve before every attempt.** Before each model call, one D1 transaction checks the lease, the pool and the window, then inserts the attempt and adds its hold to both. Concurrent callers cannot both pass. A D1 error denies the call.
- **Integer accounting.** All amounts are integer pico-USD.
- **Conservative holds, not averages.**
  - The hold is passes × 3 × min(context window, request bytes + 4,096) × the per-token price.
  - Clef Flash is held as 1 pass. Clairic Flash is held as 3 passes, even though 2 are expected for the current fields.
  - The response's `usage.passes` counts decode steps, not billing. Real Clairic responses reported 4 to 11 with normal `input_tokens`, so it is ignored. Only `usage.input_tokens` settles.
  - The 4,096-token template allowance, the bytes-to-tokens bound and the factor of 3 for provider-internal retries are this project's assumptions. Cloudflare does not document them as limits.
  - Typical holds are about $0.0006 (Clef Flash) and $0.005 (Clairic Flash). Typical actual costs are about $0.00001 and $0.0001.
- **Settlement.**
  - When the answers validate and `usage.input_tokens` is a strictly positive integer, the attempt is charged its reported gross cost and the rest of the hold is released.
  - Each hold is released at most once.
  - Errors, timeouts, invalid answers, and missing, zero or invalid usage keep the full hold.
  - If writing the settlement fails, the full hold stays reserved and AI stops for that run.
  - If the reported cost exceeds its hold, that pool is disabled. This is checked even when the answers are malformed.
  - Set `AI_RELEASE_UNUSED=false` to keep full holds.
- **Gateway refusals.** A 429 or spend-limit error from the gateway stops all AI work for that run. The next run tries once more, so a capped gateway sees at most one refused call per 2 minutes.
- **No hidden retries.** Gateway retries are set to 1 attempt, the cache is skipped, logging is off (`collectLog: false`) and each call times out at 25 s.
- **Per-run bounds.** `AI_MAX_CALLS_PER_RUN` and `CANDIDATES_PER_RUN` limit each run. Backfill work comes after live work and uses only the calls left over. Retries back off.

Check spend with:

```sh
wrangler d1 execute review-discovery --remote --command \
  "SELECT month, reserved_pico / 1e12 AS usd, attempts, disabled, overrun_pico FROM budget_month"
wrangler d1 execute review-discovery --remote --command \
  "SELECT sum(charged_pico) / 1e12 AS usd_31d FROM ai_day WHERE day >= date('now', '-30 days')"
```

(`month` is a UTC month for live, or `backfill` for the one-time pool.)

### AI gateway

- The only accepted gateway is `atmo-watch-reviews`. Any other `AI_GATEWAY_ID` fails config.
- Workers AI billing is postpaid at standard rates with the daily free neurons.
- Authentication is on. The Worker calls through its AI binding, which does not need a token.
- The spend rule is $15 gross over a sliding 30 days, shared by live and backfill.
- Cloudflare documents that spend limits are estimates recorded after each request completes, so concurrent requests can exceed them slightly. If evaluation fails, the request is allowed.

### What cannot be guaranteed

- **Not a billing guarantee.** The code bounds what this Worker reserves. It cannot prove what Cloudflare bills.
  - The guard depends on published prices staying as coded. If a price rises, update `MODELS` in `src/budget.ts`.
  - It also depends on the hold assumptions above. If one is wrong, the overrun check notices only after the response and disables the month. One run (at most `AI_MAX_CALLS_PER_RUN` sequential calls) can exceed the limit before that happens.
  - A call that fails after the provider billed it keeps only its own hold. Nothing checks the invoice.
- **Other spenders.** Anything else that uses the same gateway is not counted by the code, but it does count against the gateway rule.
- **Infrastructure is not part of the $5.** See below.

### Realistic AI coverage at the default limit

Local benchmark estimates: about 263 input tokens per Clef Flash call and 544 per Clairic Flash call, with about 39% of Clef-screened candidates going on to Clairic.

- That is about $0.00001 per candidate for Clef and about $0.00002 averaged for Clairic, roughly $0.00003 per candidate, gross.
- At the default `AI_MONTHLY_LIMIT_MICRO_USD=5000000` ($5), that is about 160,000 candidates a month, roughly 5,000 a day.
- Throughput limits are higher: 24 calls per run × 720 runs a day is about 17,000 calls a day.
- The local smoke run kept 8 candidates out of 1,795 events (0.45%). The planning sample and the smoke run both show about 40 post commits a second, roughly 3.5 million a day. That would be about 16,000 candidates a day, so AI would screen around a third of them, newest first.
- This is an estimate from small samples, not a measured week. The rest expire unscreened after 24 hours or are never stored once `MAX_PENDING` is full (`meta.dropped_pending_full`).

### Infrastructure cost (separate from the AI ceiling)

Not covered by the $5 AI ceiling and not metered by the code. Estimates use Workers Paid prices and allowances as of December 2026.

| Item | Estimate per month | Bound in config |
|---|---|---|
| Cron invocations | about 22,000 requests, far below 10 million included | `*/2` cron |
| CPU | Local parse and filter cost is about 4 ms per 1,000 events, and a 2-minute window is typically about 5,000 events. Bursts reach 66,000. Estimated 0.05 to 0.5 s per run, about 1 to 11 million CPU ms, inside the 30 million included. Not measured in production. | `cpu_ms: 10000`, `MAX_EVENTS_PER_RUN` |
| CPU worst case | 22,320 runs × 10 s = 223 million ms, about $3.90 above the included amount | `cpu_ms` |
| D1 rows written | Each stored candidate costs about 5 rows to insert (table plus primary key and three indexes) and about 10 more to update and delete. About 16,000 candidates a day comes to roughly 7 million rows. Checkpoints add a few rows per flush. Total is inside the 50 million included. | `MAX_PENDING`, per-account cap, TTLs |
| D1 rows read and storage | Indexed queries. Published mentions are kept until their source changes, and each is a small row. | `MAX_PENDING` |
| Workers Logs | One structured line per run plus errors, about 25,000 a month | none |
| Subrequests | One WebSocket plus at most a few dozen fetches per run. Subrequests are not billed. | per-run caps |

- Workers Paid ($5/month base) is required and probably already exists for atmo.watch.
- An account-wide Workers spending limit can be set in the dashboard. It covers request and CPU charges across every Worker on the account, can stop atmo.watch too, and is not exact.
- Public Jetstream, the AppView and TMDB are free but rate-limited, and TMDB's terms apply for commercial use.

## Safety

- **Publisher identity.** `PUBLISHER_DID`, `PUBLISHER_PDS_URL` and `PUBLISHER_APP_PASSWORD` must all be set for `live` and `retract`.
  - Before logging in, the Worker resolves the DID document and requires its PDS to equal `PUBLISHER_PDS_URL`.
  - After `createSession`, it requires the session DID to equal `PUBLISHER_DID`. Any mismatch refuses to publish.
  - Writes always target `repo = PUBLISHER_DID`.
  - Redirects are refused on DID resolution, login and every PDS call.
  - The DID is pinned in D1 on first use. A later run with a different `PUBLISHER_DID` stops before logging in.
  - Logins are capped at 50 per day, and the access token is cached in D1 until 10 minutes before it expires.
  - Use an app password for a new account that does nothing else.
- **Invalid config does nothing.** Invalid or missing config fails the run before it connects to anything. The default `MODE` is `off`.
- **Modes:**
  - `off`: nothing.
  - `ingest`: Jetstream and the checkpoint only. If a publisher is configured, it still processes retractions.
  - `dry-run`: AI and matching. Logs the would-be records in the `run` log event and publishes nothing.
  - `live`: publishes.
  - `retract`: shutdown. Lists the publisher's `watch.atmo.movie.mention` records on its PDS and deletes up to 100 per run until none remain.

### Changing the source or publisher

The checkpoint only makes sense for one Jetstream host, and tracked mentions belong to one repo. Do not edit the pins casually.

- **Jetstream host.** Stop the Worker, run `DELETE FROM meta WHERE key = 'pinned_jetstream'; UPDATE checkpoint SET seq = NULL;`, then deploy with the new URL. Posts between the two hosts are not recovered.
- **Publisher.** First run `MODE=retract` with the old account until `shutdown_complete`. Then delete `meta.pinned_publisher` and `meta.session`, and configure the new account.

## Setup

Requires Node 24 and pnpm 10.

```sh
pnpm install
pnpm check
pnpm test
pnpm db:migrate:local
```

### Local smoke run (read-only)

`wrangler.smoke.jsonc` runs `ingest` mode against public Jetstream with no AI binding and no publisher:

```sh
pnpm wrangler d1 migrations apply review-discovery-smoke --local -c wrangler.smoke.jsonc
pnpm wrangler dev -c wrangler.smoke.jsonc --test-scheduled --port 8799
curl "http://127.0.0.1:8799/__scheduled?cron=*/2+*+*+*+*"   # sets the checkpoint at the tip
sleep 60
curl "http://127.0.0.1:8799/__scheduled?cron=*/2+*+*+*+*"   # replays from the stored seq
```

The `run` log line reports events, candidates, the checkpoint and why ingest stopped. Stop `wrangler dev` afterwards.

### Manual deployment

1. The D1 database `review-discovery` exists and its id is in `wrangler.jsonc`. Run `wrangler d1 migrations apply review-discovery --remote`.
2. The AI Gateway `atmo-watch-reviews` exists (see "Gateway").
3. The publisher is atmo.watch (`did:plc:vtoxifxivaabq2pw3x5srqt6`, PDS from its DID document). Both are set in `wrangler.jsonc`. If the account moves PDS, update `PUBLISHER_PDS_URL`; until then the Worker refuses to log in.
4. Set secrets with `wrangler secret put TMDB_READ_TOKEN` and `wrangler secret put PUBLISHER_APP_PASSWORD`.
5. Deploy with `MODE=ingest` and watch a few runs. Then switch to `dry-run` for a day and review the logged decisions and spend. Then switch to `live`.

### Stop and shut down

- **Pause.** Set `MODE=off` and deploy. Published records stay up and are no longer maintained.
- **Pause but keep honouring deletes.** Use `MODE=ingest` with the publisher configured.
- **Remove everything.** Use `MODE=retract` until the log shows `shutdown_complete`, then delete the Worker. Optionally delete the D1 database and the gateway.
- **Emergency AI stop without a deploy.** Run `UPDATE budget_month SET disabled = 1` on the current month. Ingest and retractions keep working.

## Backfill

A local CLI collects historical review candidates for a curated list of critics from [Hubble](https://hubble.microcosm.blue/api/). The shared Worker then processes and publishes them like live posts. There is no second publisher, so tracking, idempotency, edits and deletes stay in one place.

### 1. Collect (read-only, free)

```sh
BACKFILL_USER_AGENT='atmo-watch-review-backfill/0.1 (contact: @atmo.watch)' \
  pnpm backfill collect --critics critics.json      # or --did did:plc:... (repeatable)
pnpm backfill status
```

- **Input.** A JSON array of DIDs, or of objects with a `did` field, or one DID per line (text after whitespace and `#` comments is ignored). The research file `all_scored.json` is refused; pass a curated list.
- **User-Agent.** Hubble requires one that names the app and includes a contact email or Atmosphere account. The CLI refuses to run without it.
- **Source.** `com.atproto.sync.getRepo` returns the whole repo as one CAR file, not a paged list.
  - The CLI streams it through `@atcute/repo`, which verifies each block against its CID and only yields records reachable from the current MST root.
  - It checks that the commit's DID is the requested one and ignores everything except `app.bsky.feed.post`.
  - Posts go through the live filter (no replies, English `langs`, valid `createdAt`, review cues). The live freshness window does not apply to history.
- **Bounds.**
  - Critics are fetched one at a time, with a 2 s pause between them.
  - 429 responses honour `Retry-After`; errors back off, up to 4 attempts.
  - Each archive is capped at 256 MB (`BACKFILL_MAX_CAR_MB`).
  - The CAR is never written to disk. Only candidate rows are stored, in `.backfill/backfill.sqlite` (gitignored; override with `BACKFILL_DB`).
- **Resuming.** Re-running skips finished critics. `--refresh` downloads again and replaces rows that have not been exported yet. `--limit N` caps one run. Unknown or gone repos are marked skipped.

### 2. Export and import into the Worker D1

```sh
pnpm backfill export --out .backfill/import-001.sql [--max 5000]
wrangler d1 execute review-discovery --remote --file .backfill/import-001.sql
```

- **Rows.** They become `posts` rows with `source = 'backfill'` and status `pending`.
- **Idempotent.** `ON CONFLICT (uri) DO NOTHING` means re-importing a file, or importing a post the Worker already tracks (live, published, rejected or imported earlier), changes nothing. Nothing is charged or published twice.
- **Fair order.** `bf_rank` is each post's newest-first position within its critic. The Worker takes every critic's newest post before anyone's second.
- **No expiry.** Imported rows do not expire by age, and their rejected tombstones are kept.
- **Exported rows.** They are marked locally and are not exported again.

### 3. Paid processing and publication (in the Worker)

- **Off by default.** `BACKFILL_LIMIT_MICRO_USD` is 0, so imported rows are left alone. Set it (up to 10,000,000) to start.
- **AI: the odd-minute backfill job.**
  - It claims up to `BACKFILL_CANDIDATES_PER_RUN` rows in rank order with a token and a 5-minute deadline.
  - It runs them in waves at `AI_CONCURRENCY`, within `AI_MAX_CALLS_PER_RUN`. Backfill uses the same AI, title grounding, local year and TMDB matching as live.
  - Every row update requires the row to still be `pending`, with the same CID and the same claim. A stale or overlapping job therefore cannot undo an invalidation or touch a replaced version. Claims of a crashed job expire and the rows are picked up again.
  - It pauses (`stopped: write_backlog`) while `BACKFILL_MAX_WRITE_BACKLOG` or more backfill mentions wait to be published.
  - Measured locally: 300 candidates and 600 AI calls take 41 D1 round trips, under the 1,000-query limit per invocation.
- **Dry run.** In `dry-run` mode, decisions are stored as `dry_run`. Switching to `live` publishes them without new AI calls.
- **Live: the main run.**
  - It publishes live mentions first, then backfill, in one `applyWrites` call of up to `PUBLISH_PER_RUN` (max 200). Backfill is limited by `BACKFILL_PUBLISH_PER_RUN` and by its write-point tier.
  - The cached session is reused across runs; logins are capped at 50 a day.
  - Edits and deletes of historical posts seen on Jetstream are retracted like live ones.

### PDS write limits

The PDS counts repo writes per account in points: 5,000 per hour and 35,000 per day. An `applyWrites` create costs 3, a `deleteRecord` 1, and the old `putRecord` 2.

- **Reserved before each call.** Points are reserved in D1 before every write call, including retries and deletes, in per-minute buckets (`write_points`).
- **Never refunded.** A crash or an unknown outcome can only over-count, never double-write.
- **Rolling windows.** The windows cover the last 61 and 1,441 minutes, slightly wider than the PDS's.

| Tier | Hourly cap | Daily cap |
|---|---|---|
| Deletes (retractions) | `PDS_WRITE_POINTS_HOUR` (4,800) | `PDS_WRITE_POINTS_DAY` (34,500) |
| Live creates | 4,700 | 34,000 |
| Backfill creates | 4,200 (1,400 records) | 31,500 (10,500 records) |

- **On 429.** The PDS's `ratelimit-reset` is stored in `meta.pds_backoff_until` (at least 2 minutes, at most an hour). No writes are attempted until then.
- **Seeding.** Migration `0003` seeds `write_points` from mentions published in the last 24 hours, at 3 points each. That over-counts the old 2-point `putRecord` calls. To add a manual buffer, for example for retractions the old version made:

```sql
INSERT INTO write_points (minute, points)
VALUES (CAST(strftime('%s', 'now') AS INTEGER) / 60, 300)
ON CONFLICT (minute) DO UPDATE SET points = points + excluded.points;
```

### Throughput settings

Rough rate: 300 candidates every 4 minutes at about a 16% match rate gives about 720 matches an hour. Raise `BACKFILL_CANDIDATES_PER_RUN` toward 400 if more are needed; publishing is capped at about 1,400 an hour anyway.

| Setting | Current production | Fast backfill |
|---|---|---|
| `AI_MAX_CALLS_PER_RUN` | 100 | 700 |
| `AI_CONCURRENCY` | (new) | 6 (or 8) |
| `BACKFILL_CANDIDATES_PER_RUN` | 50 | 300 |
| `PUBLISH_PER_RUN` | (new) | 200 |
| `BACKFILL_PUBLISH_PER_RUN` | 10 | 200 |
| `BACKFILL_MAX_WRITE_BACKLOG` | (new) | 1500 |
| `PDS_WRITE_POINTS_HOUR` / `_DAY` | (new) | 4800 / 34500 |

At 200 per main run (30 runs an hour), the backfill write tier is the binding limit: about 1,400 creates an hour and 10,500 a day.

### Rollout

1. Apply `0003_throughput.sql` to the remote D1 while the old version runs.
   - It only adds columns and tables. The old code ignores them.
   - The seed counts mentions published so far.
2. Optionally add a manual `write_points` buffer.
3. Deploy with the current settings and check one main run and one odd-minute job (`backfill_ai_run` log line).
4. Raise the settings in the table above.

## Spoilers

### New posts

The existing Clairic Flash call has a third field, `spoilers`, so there is no extra call. The conservative hold is unchanged: it shares the boolean pass with `review`.

- **Guidance.** True for a death, twist or reveal, ending, surprise cameo or post-credits scene, or an explicit spoiler warning. False for "no spoilers", a premise or setup synopsis, or opinions, ratings and praise.
- **Post versus link.** Only the post text is judged. The link preview title counts only if the title itself states the spoiler, and the model is told never to guess what a linked article or video contains.
- **Unknown.** An invalid or missing answer leaves `spoilers` NULL and never fails the review decision. The create then omits `containsSpoilers`.
- **Stored.** D1 keeps `posts.spoilers` (NULL, 0 or 1) and `posts.spoiler_remote`, which is what the PDS record carries.

### Already decided posts (retro classification)

The odd-minute job runs it first, before the backfill backlog guard, so it is independent of the historical publish backlog.

- **Rows.** Up to `SPOILER_RETRO_PER_RUN` rows with `spoilers IS NULL`: `publishing` first (their create then carries the field), then `pending` at stage 2, then `published`.
- **Text.** Stored text when present. Otherwise the post is re-read from the AppView with the same exact CID, author and moderation-label check as publishing. A changed, deleted or hidden source is noted `spoiler_note = 'source_changed'` and never classified. If the AppView is down, the run waits.
- **One small call.** A Clairic Flash call with only the `spoilers` field, in the same batched waves, reservations and concurrency. Matching, title, year and sentiment are not rerun.
- **Budget.** Charged to the one-time backfill pool, which includes the window rule that keeps live priority.
- **Writes.** Results only fill the spoiler columns of the same CID, so they cannot race the main writer. After 3 AI failures a row is noted `ai_failed`.

### Updating old records

The main even-minute job updates records after publishing new mentions and before the final retraction pass.

- **Which rows.** Up to `SPOILER_UPDATES_PER_RUN` rows that are `published`, `spoilers = 1` and `spoiler_remote IS NULL`. Old false results are left absent remotely.
- **Read and check.** `getRecord`, then require our `$type`, `subject.uri` and `subject.cid`, `author` and `tmdbId`, and no `containsSpoilers` yet.
  - Absent: noted `record_absent`, never recreated.
  - Different: noted `record_changed`, never overwritten.
  - Already carries a value (for example a lost earlier response): adopted.
- **Write.** `putRecord` with `swapRecord` set to the CID just read, and the existing value plus `containsSpoilers: true`, so every field is kept. If the record changed in between, the PDS refuses (`InvalidSwap`) and the next run reads again.
- **Write points.** 2 points each in the backfill tier, below the live and delete headroom. The 429 backoff applies.
- **Retractions win.** Rows moved to `retract` by an edit or delete are never selected.

### Rollout

1. Apply `0004_spoilers.sql` remotely. It is additive, so the running version ignores it. Then deploy.
   - New posts get `containsSpoilers` at once, with no flag.
2. Retroactive classification: `SPOILER_RETRO_PER_RUN=300`.
   - It needs `BACKFILL_LIMIT_MICRO_USD > 0` (already 10000000).
   - It works even with `BACKFILL_CANDIDATES_PER_RUN=0`, and while backfill AI is paused for the write backlog.
3. Record updates once write points allow: `SPOILER_UPDATES_PER_RUN=20`, about 600 an hour.
   - These compete only with backfill creates, never with live or deletes.
   - Leave it at 0 until the daily allowance refills if you want all of today's points for creates.

**Cost.** About 13,000 decided rows (10,512 published, 526 publishing and the stage-2 share of pending) at about 450 input tokens each, at $0.10/M gross, is about $0.60 from the $10 pool. The conservative hold per call is about $0.004, released on settlement. Updates cost 2 write points per true result, and no AI.

**Progress queries:**

```sql
-- classification progress
SELECT status, spoilers, spoiler_note, count(*) FROM posts
WHERE status IN ('publishing', 'published') OR (status = 'pending' AND stage = 2)
GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;
-- remote updates still to do, and done
SELECT sum(spoiler_remote IS NULL AND spoiler_note IS NULL) AS todo,
       sum(spoiler_remote = 1) AS done
FROM posts WHERE status = 'published' AND spoilers = 1;
-- one-time pool spend
SELECT reserved_pico / 1e12 AS usd FROM budget_month WHERE month = 'backfill';
```

## Known limitations

- Opt-outs: preference changes take effect after Alluvium's hourly build, list blocks are not honoured, and accounts the snapshot misses are skipped but not retracted. AI and publishing pause whenever Alluvium, Constellation or the relay is unavailable. See "Opt-outs".
- The thresholds come from small labelled benchmarks and are not calibrated for precision.
- The English filter trusts self-declared `langs`.
- After a `CursorTooOld` gap, missed creates, deletes and edits are lost. See "Stale associations".
- Real D1 latency and CPU time for a 66k-event burst have not been measured. The local parse and filter cost about 4 ms of CPU per 1,000 events.
