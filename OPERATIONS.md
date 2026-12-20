# Review discovery operations

A scheduled Cloudflare Worker that finds public Bluesky posts reviewing a movie and publishes a small `watch.atmo.movie.mention` record for each one. The records go to a dedicated publishing account. [atmo.watch](https://atmo.watch) indexes those associations and fetches the original posts from Bluesky for display. The [Watch app](https://github.com/flo-bit/atmo-watch) lives in a separate repository.

No UI, queue, Durable Object, Contrail or separate server. D1 holds only operational state. The publishing account's PDS is the source of truth for published mentions.

## How a run works

One cron runs every two minutes (`*/2 * * * *`). Each run takes a single-writer lease in D1, then:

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
   - Work runs in waves of up to 50 rows. One D1 batch reserves every hold, at most `AI_CONCURRENCY` calls run at once, and one batch settles them. A separate batch saves the decisions.
   - Clef Flash answers one `noul` review question (kept at 0.50 or above) and one five-level `score` for sentiment, mapped to an integer from -100 to 100.
   - Survivors go to Clairic Flash for `review` (must be `true`) and `title`, plus an optional `spoilers` answer.
   - Post text and the link preview title are labelled separately as untrusted input. The prompts tell both models to ignore instructions inside posts.
5. **Matching.** The generated title must appear in the author's text or, failing that, in the link title. Generic titles are refused.
   - A release year is derived locally, only when written directly after the title (`Dune (1984)`, `Dune [1984]`, `Dune 1984`) in the text or link title. Different adjacent years abstain (`year_conflict`). A year in the generated title that differs from the adjacent year also abstains.
   - TMDB `search/movie`, first page, results whose title or original title matches after normalization.
     - Without a year there must be exactly one.
     - With a year, a single exact-year match wins. Otherwise exactly one match within ±2 years (inclusive) is accepted.
     - Ties at the best tier abstain. There is no popularity fallback, so remakes without a year abstain.
   - Text is cleared as soon as a post is matched or rejected.
6. **Publish** (`live` only). Up to `PUBLISH_PER_RUN` live mentions (max 25) in one `com.atproto.repo.applyWrites` call.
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
7. **Spoiler updates and retractions.** In live mode, patch eligible records with a verified swap. Run another retraction pass in every active mode.
8. **Cleanup.** Every run expires live pending rows older than 24 h by event time, live rejected and dry-run tombstones older than 6 h by update time, and attempt logs older than 70 days. These are indexed range deletes even when nothing expires. Historical tombstones do not age out.
9. **Spoiler fallback.** With valid opt-out sets and spare time and calls, fill missing answers. This can lead to a record update on a later run. See [Spoilers](#spoilers).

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
| PDS error | Backoff. Stop after six create attempts only on definite refusal or verified absence. Unknown writes are verified before retry. Retractions are retried forever. Redirects from the PDS or DID resolution are treated as errors. |
| Create applied but response lost | Read back and adopt the matching record. `createdAt` is fixed in D1 when publication is decided. |
| `listRecords` returns 200 with a malformed body | The `retract` run fails and keeps all tracking rows. |
| `putRecord` or `deleteRecord` returns 2xx with HTML, an empty body or a non-object | Treated as a failure. The row stays `publishing` or `retract` and is retried. A delete accepts an empty JSON object `{}`. |
| `putRecord` returns a different record URI or a malformed CID | Treated as a failure and retried. The CID's shape is checked, not recomputed. |
| Pending table full (`MAX_PENDING`) | New candidates are dropped and counted in `meta.dropped_pending_full`. |

### Stale associations

The service checks the AppView before publishing and when it needs to recover missing spoiler answers, not periodically. It reacts to deletes and edits it sees on Jetstream. These are retracted at once, whatever the language, the post's age or the state of the AI budget.

This leaves two known ways for a mention to go stale:

- **Cursor gaps.** A delete or edit that happens during a `CursorTooOld` gap is never seen. The mention keeps pointing at a post that no longer exists or has changed. Gaps are counted in `meta.gaps`.
- **Moderation after publication.** Labels or takedowns applied later are not noticed.

Both are acceptable because the mention holds a `strongRef`. Consumers must still hydrate the post and apply their own moderation, and a missing post or a CID mismatch shows the mention is stale. There is no maintenance service or automatic reconciliation. `MODE=retract` removes everything if needed.

## Opt-outs

An author is opted out if they block atmo.watch on Bluesky, or if their `community.lexicon.preference.ai` records deny AI inference. Both are treated the same:

- Their posts never reach the models, including spoiler fallback.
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

- The computed sets are cached in one `meta` row (`optout_cache`, about 230 kB at today's size) for 100 seconds. Each normally scheduled run therefore reloads blocks and the relay listing.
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

- There is no AI, publishing or spoiler record update.
- Ingest, the checkpoint and retractions already queued keep running.
- No new opt-out retractions are queued.
- Each run tries again. A cached set is never used after its snapshot turns 4 hours old.

### Retraction

Every run with opt-outs enabled uses two updates in one transaction. Each binds the deny set as one JSON array through `json_each` and seeks `(did, status)` via `posts_did_status`. A failed batch rolls back both updates and stops AI, publishing and record updates (`optout_apply_failed`).

- **Possibly on the PDS** (`published`, or `publishing` that was sent or attempted): moved to `retract` with reason `opted_out`. The existing retraction step deletes them under the delete tier of the write points, the 429 backoff and endless retries with backoff. It deletes only our record at the deterministic key, at up to 100 a run.
- **Everything else** (`pending`, `dry_run`, never-sent `publishing`): becomes a `rejected` tombstone with reason `opted_out`, so it is never processed or published, even when Jetstream delivers it again or a dry run is switched to live.

The retraction runs from D1, which tracks every mention this service published. A mention that exists only on the PDS (for example after D1 was reset) is not found this way; `MODE=retract` covers that case.

### Cost and limits

- Per main run: 3 to 4 public requests, plus the 2.2 MB export once an hour.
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

Check `optOut` in the `run` log (`available`, `toRetract`, `dropped`). Look for `optout_unavailable` or `optout_apply_failed` if processing pauses.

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
| Spoiler fallback | `BACKFILL_LIMIT_MICRO_USD` | 0 (off) | 10,000,000 | one-time, never resets |
| Both | `AI_WINDOW_LIMIT_MICRO_USD` | 15,000,000 | 15,000,000 | rolling 31 UTC days |

- **Live.** On UTC day d of an n-day month the cumulative cap is d/n of the limit.
- **Spoiler fallback.** Uses only the remainder of the one-time `backfill` ledger, including all previous spend. Do not reset it. This is why the old budget setting still exists.
- **Window.** Both pools together over the last 31 UTC days. The fallback can only use the window minus a full live month, so live keeps priority.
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
  - One transaction finishes the wave's individual `ai_attempt` rows and adjusts the reservation month and day once each. Every update must match exactly one row or the `fence` check aborts the batch. A duplicate cannot refund twice. Overruns are counted even when other refunds make the net delta negative.
  - Only a provably unlaunched call is fully refunded and removed from the attempt count. Its audit row remains, settled at zero.
  - Errors, timeouts, invalid answers, and missing, zero or invalid usage keep the full hold.
  - If writing the settlement fails, the full hold stays reserved and AI stops for that run.
  - If the reported cost exceeds its hold, that pool is disabled. This is checked even when the answers are malformed.
  - Set `AI_RELEASE_UNUSED=false` to keep full holds.
- **Gateway refusals.** A 429 or spend-limit error from the gateway stops all AI work for that run. The next run tries once more, so a capped gateway sees at most one refused call per 2 minutes.
- **No hidden retries.** Gateway retries are set to 1 attempt, the cache is skipped, logging is off (`collectLog: false`) and each call times out at 25 s.
- **Per-run bounds.** `AI_MAX_CALLS_PER_RUN` and `CANDIDATES_PER_RUN` limit each run. Spoiler fallback uses only calls left over after live work. Retries back off.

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
- The spend rule is $15 gross over a sliding 30 days, shared by both pools.
- Cloudflare documents that spend limits are estimates recorded after each request completes, so concurrent requests can exceed them slightly. If evaluation fails, the request is allowed.

### What cannot be guaranteed

- **Not a billing guarantee.** The code bounds what this Worker reserves. It cannot prove what Cloudflare bills.
  - The guard depends on published prices staying as coded. If a price rises, update `MODELS` in `src/budget.ts`.
  - It also depends on the hold assumptions above. If one is wrong, the overrun check notices only after the response and disables the month. In-flight calls can exceed the limit before that happens.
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
| D1 | Prior daily sample: 130.9 million reads and 1.23 million writes. This included historical processing. Do not extrapolate it to steady-state costs. See [D1 rollout](#d1-rollout) for local comparisons. | `MAX_PENDING`, per-account cap, TTLs |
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

Apply migrations through `0006_live_queues.sql` **before deploying this Worker**. Its queries require those indexes. For an existing installation, follow [D1 rollout](#d1-rollout) first. The checked-in defaults are not the deployed settings.

1. The D1 database `review-discovery` exists and its id is in `wrangler.jsonc`. Run `wrangler d1 migrations apply review-discovery --remote`.
2. The AI Gateway `atmo-watch-reviews` exists (see "Gateway").
3. The publisher is atmo.watch (`did:plc:vtoxifxivaabq2pw3x5srqt6`, PDS from its DID document). Both are set in `wrangler.jsonc`. If the account moves PDS, update `PUBLISHER_PDS_URL`; until then the Worker refuses to log in.
4. Set secrets with `wrangler secret put TMDB_READ_TOKEN` and `wrangler secret put PUBLISHER_APP_PASSWORD`.
5. Deploy with `MODE=ingest` and watch a few runs. Then switch to `dry-run` for a day and review the logged decisions and spend. Then switch to `live`.

### Stop and shut down

- **Pause.** Set `MODE=off` and deploy. Published records stay up and are no longer maintained.
- **Pause but keep honouring deletes.** Use `MODE=ingest` with the publisher configured.
- **Remove everything.** Use `MODE=retract` until the log shows `shutdown_complete`, then delete the Worker. Optionally delete the D1 database and the gateway.
- **Emergency AI stop without a deploy.** Disable both the current UTC month and `backfill` in `budget_month`. Ensure both rows exist. This does not cancel in-flight calls or disable a future month. Ingest and retractions keep working.

## D1 rollout

The one-time import has finished. There is no collector, import path, odd-minute job, claim processing, automatic historical dry-run promotion or historical create queue. Edits, deletes, opt-outs, spoiler handling and retractions still cover historical associations. `backfill.atmo.tools` is the active opt-out snapshot source, not part of the retired import.

### Before deploying

1. Stop imports permanently. Check these counts on the old version. Resolve any historical pending, publishing (including uncertain writes), dry-run or retract rows before switching. Check both spoiler queues separately; investigate unexpected work and let the old job drain a large backlog first. The last snapshot had 109,199 rejected and 16,094 published historical rows, no other historical states, and no outstanding spoiler work.

```sql
SELECT status, count(*) FROM posts WHERE source = 'backfill' GROUP BY status;
SELECT count(*) FROM posts WHERE spoilers IS NULL AND spoiler_note IS NULL
  AND (status IN ('publishing', 'published') OR (status = 'pending' AND stage = 2));
SELECT count(*) FROM posts WHERE status = 'published' AND spoilers = 1
  AND spoiler_remote IS NULL AND spoiler_note IS NULL;
```

2. Save deployed settings and version, verify recovery options, and pause both old jobs briefly (`MODE=off`). Wait for in-flight work and both leases to expire, then repeat the checks. Do not reset the checkpoint. Keep the pause within Jetstream retention.
3. Apply migrations through `0006_live_queues.sql` **before** deploying the new code. It builds five small partial indexes and drops four broad indexes, not tables or data. Allow for one-time index scans and D1 write costs. The new SQL names required indexes explicitly; a missing index is an error. Verify `PRAGMA index_list('posts')`, including `posts_did_status` and `posts_spoiler_update` from earlier migrations.
4. Deploy with the one even-minute trigger. Restore the intended mode and current limits, not the checked-in defaults. Remove `BACKFILL_CANDIDATES_PER_RUN`, `BACKFILL_PUBLISH_PER_RUN` and `BACKFILL_MAX_WRITE_BACKLOG`. Keep the existing spoiler settings (`SPOILER_RETRO_PER_RUN=300`, `SPOILER_UPDATES_PER_RUN=20`, `BACKFILL_LIMIT_MICRO_USD=10000000` at last check) and both budget ledgers. Old `PUBLISH_PER_RUN` values above 25 still cap live creates at 25.
5. Check `run` logs for advancing checkpoint, opt-out refresh, AI and PDS results, retractions, spoiler queues and errors. Compare D1 Insights by query across comparable windows. Check both budget totals and settled/failed/reserved audit counts. The retired trigger is ignored during propagation.
6. Rollback: pause first. Restore the dropped index definitions from migrations 0001, 0002 and 0004 before running the old version at normal cadence. Leave new indexes and all state intact. Restore prior config and schedules without replaying imports. Do not roll back database contents to undo an index change.

### Local measurements

Miniflare D1, Wrangler 4.176.0, base `0be632d` versus migration 0006. Synthetic 109,199 old historical rejects, 16,094 published with spoilers false, no pending or expired live rows, 3,050 nonmatching denied DIDs, cached opt-outs, mock network. Summed `meta.rows_read` over one warm two-minute cycle (old main plus odd job versus new main). These are not projected production totals.

| Work | Before | After | New plan |
|---|---:|---:|---|
| Live tombstone delete | 109,202 | 1 | Range seek on `posts_live_tombstones(updated_at)` |
| Spoiler update selection | 16,095 | 1 | Empty partial `posts_spoiler_update` |
| Opt-out retraction | 19,146 | 9,151 | `posts_did_status(did, status)` instead of status OR scans |
| Opt-out rejection | 9,151 | 9,151 | Same author/status seeks, now explicit |
| Whole idle cycle | 153,626 | 18,323 | Includes both opt-out updates and the fallback eligibility check (one `ai_day` row) |

A successful 50-call wave with existing month/day rows and 300 input tokens per Clef call went from 400 to 256 statements, 650 to 552 reads and 400 to 302 D1 rows written. Both charged 570,000,000 pico-USD. A duplicate settlement rolled back on the `fence` constraint. `test/queues.test.ts` checks actual Worker SQL plans and TTL boundaries. `test/throughput.test.ts` checks SQLite logical changes, not D1 index charges.

### Retention decisions

- Keep housekeeping every active run. Indexed expiry avoids a new scheduler, delayed privacy deadlines and large catch-up deletes. Keep 70 days of per-attempt audit detail across month boundaries. The rolling guard reads `ai_day`, not the audit log. Shorter retention would reduce storage, not steady-state insert/delete counts, and would discard audit history. Keep ordered, per-attempt reservations so smaller requests can still fit after a denial.
- Do not delete historical rejects in this rollout. URI conflicts still suppress repeated imports and exact-version replays. The rows no longer enlarge the hot queues. Do not reapply old import files: they can reintroduce raw text with no worker to consume it.
- Separate, approval-required pruning option: first retire every import artifact and old writer, verify no retained text, and design a minimal URI/CID tombstone with atomic replay checks, edit/delete invalidation and no author text. Test same-version repeats, replacement CIDs, opt-outs, a stale import and rollback before any move. Only then consider a bounded, verified migration of historical rejects. Never prune published, uncertain or retracting rows. Leave legacy columns and `job_lease` alone to avoid a table rewrite and preserve rollback.

## PDS write limits

The PDS counts repo writes per account in points: 5,000 per hour and 35,000 per day. An `applyWrites` create costs 3, a `deleteRecord` 1, and the old `putRecord` 2.

- **Reserved before each call.** Points are reserved in D1 before every write call, including retries and deletes, in per-minute buckets (`write_points`).
- **Never refunded.** A crash or an unknown outcome can only over-count, never double-write.
- **Rolling windows.** The windows cover the last 61 and 1,441 minutes, slightly wider than the PDS's.

| Tier | Hourly cap | Daily cap |
|---|---|---|
| Deletes (retractions) | `PDS_WRITE_POINTS_HOUR` (4,800) | `PDS_WRITE_POINTS_DAY` (34,500) |
| Live creates | 4,700 | 34,000 |
| Spoiler updates | 4,200 | 31,500 |

- **On 429.** The PDS's `ratelimit-reset` is stored in `meta.pds_backoff_until` (at least 2 minutes, at most an hour). No writes are attempted until then.

## Spoilers

### New posts

The existing Clairic Flash call has a third field, `spoilers`, so there is no extra call. The conservative hold is unchanged: it shares the boolean pass with `review`.

- **Guidance.** True for a death, twist or reveal, ending, surprise cameo or post-credits scene, or an explicit spoiler warning. False for "no spoilers", a premise or setup synopsis, or opinions, ratings and praise.
- **Post versus link.** Only the post text is judged. The link preview title counts only if the title itself states the spoiler, and the model is told never to guess what a linked article or video contains.
- **Unknown.** An invalid or missing answer leaves `spoilers` NULL and never fails the review decision. The create then omits `containsSpoilers`.
- **Stored.** D1 keeps `posts.spoilers` (NULL, 0 or 1) and `posts.spoiler_remote`, which is what the PDS record carries.

### Missing spoiler answers

New live rows can still lack a valid spoiler answer. Fallback runs after publication, retractions and cleanup under the same lease and opt-outs, only with spare time and calls. A live pacing denial stops further live waves but does not consume a call or block the separate fallback pool. A gateway refusal, accounting error or overrun stops both. Monitor both queue counts in [D1 rollout](#d1-rollout) for lag.

- **Rows.** Up to `SPOILER_RETRO_PER_RUN` missing answers: first posts still awaiting publication, then stage-2 pending posts, then published posts.
- **Text.** Stored text when present. Otherwise the post is re-read from the AppView with the same exact CID, author and moderation-label check as publishing. A changed, deleted or hidden source is noted `spoiler_note = 'source_changed'` and never classified. If the AppView is down, the run waits.
- **One small call.** A Clairic Flash call with only the `spoilers` field, in the same batched waves, reservations and concurrency. Matching, title, year and sentiment are not rerun.
- **Budget.** Before selecting rows or calling the AppView, check the one-time pool and rolling window, leaving a full live month free. If the pool is disabled or even the smallest hold cannot fit, `spoilers.budget_skipped: 1` means the queue was not read. The next run checks again. Actual requests can cost more: every call still needs an atomic reservation against the current lease and both limits.
- **Writes.** Results only fill the spoiler columns of the same CID, so they cannot race the main writer. After 3 AI failures a row is noted `ai_failed`.

### Updating old records

The live run updates records after publishing new mentions and before the final retraction pass.

- **Which rows.** Up to `SPOILER_UPDATES_PER_RUN` rows that are `published`, `spoilers = 1` and `spoiler_remote IS NULL`. Old false results are left absent remotely.
- **Read and check.** `getRecord`, then require our `$type`, `subject.uri` and `subject.cid`, `author` and `tmdbId`, and no `containsSpoilers` yet.
  - Absent: noted `record_absent`, never recreated.
  - Different: noted `record_changed`, never overwritten.
  - Already carries a value (for example a lost earlier response): adopted.
- **Write.** `putRecord` with `swapRecord` set to the CID just read, and the existing value plus `containsSpoilers: true`, so every field is kept. If the record changed in between, the PDS refuses (`InvalidSwap`) and the next run reads again.
- **Write points.** 2 points each in the spoiler tier, below the live and delete headroom. The 429 backoff applies.
- **Retractions win.** Rows moved to `retract` by an edit or delete are never selected.

## Known limitations

- Opt-outs: preference changes take effect after Alluvium's hourly build, list blocks are not honoured, and accounts the snapshot misses are skipped but not retracted. AI and publishing pause whenever Alluvium, Constellation or the relay is unavailable. See "Opt-outs".
- The thresholds come from small labelled benchmarks and are not calibrated for precision.
- The English filter trusts self-declared `langs`.
- After a `CursorTooOld` gap, missed creates, deletes and edits are lost. See "Stale associations".
- Real D1 latency and CPU time for a 66k-event burst have not been measured. The local parse and filter cost about 4 ms of CPU per 1,000 events.
