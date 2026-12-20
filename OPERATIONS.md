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
   - Candidates, invalidations and the checkpoint commit in one fenced D1 transaction every 15 s, 40,000 events or 300 candidates, whichever comes first. Candidates, retries, text-free rejection tombstones, publication state and associations stay in the existing `posts` table. A failed transaction leaves the checkpoint unchanged.
   - The run stops when it reaches events newer than its own start time.
3. **Opt-outs** (`dry-run`, `live`, and `ingest` with a publisher). Loads the opt-out sets (see "Opt-outs") and, in one D1 transaction, moves every tracked row of an opted-out author out of the queues. If the sets are unavailable, steps 4 to 6 are skipped for this run.
4. **AI** (`dry-run` and `live` only, at most `AI_MAX_CALLS_PER_RUN` calls). Takes fresh pending posts, newest first, skipping opted-out and unknown authors.
   - Work runs in waves of up to 50 rows, at most `AI_CONCURRENCY` calls at once. Reserve the wave, run it, settle, then commit stage progress and decisions and clear the crash journal together. Old pending rows drain in place.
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
8. **Cleanup.** Each run expires pending work after 24 h by event time and live replay keys after 6 h by decision time. Indexed deletes handle `posts`, old per-call audit logs (70 days), login counts and PDS point buckets. Historical tombstones do not age out.
9. **Spoiler fallback.** With valid opt-out sets and spare time and calls, fill missing answers. This can lead to a record update on a later run. See [Spoilers](#spoilers).

### Failure handling

| Situation | Behavior |
|---|---|
| Worker timeout or crash mid-run | Resume at the last committed checkpoint after the 5 min lease expires. `in_flight` keys consume a retry, even if a crash happened before launch. A fenced recovery transaction advances retries and clears the journal together. |
| Overlapping cron runs | The second run sees the lease and exits. |
| Stale holder writes after losing the lease | The checkpoint transaction and AI reservations are fenced on the lease token and fail. |
| Jetstream disconnect | Partial progress up to the last flush is kept. |
| `CursorTooOld` | The checkpoint resets to the live tip and the gap is recorded in `meta` (`gaps`, `last_gap`). Missed creates are not recovered. Deletes and edits in the gap are also missed; see "Stale associations". |
| `FutureCursor` (HTTP error before upgrade, or a `#info` frame after it), `OutdatedCursor` `#info`, or a `seq` below the cursor or going backwards | Stops without committing the uncommitted batch and keeps the checkpoint. Needs a person to look. |
| `JETSTREAM_URL` or `PUBLISHER_DID` differs from the value pinned in D1 (`meta.pinned_jetstream`, `meta.pinned_publisher`) | The run stops with `pin_mismatch` before connecting or logging in. See "Changing the source or publisher". |
| Post deleted, then recreated at the same URI | As on efc0e3d6, an older association awaiting deletion keeps the URI. Retract it rather than overwrite tracking. A conflicting recreate is skipped, now reported as `run.droppedRecreate`. |
| AI error or timeout | The full hold stays charged. The post backs off and is rejected after 4 attempts. |
| TMDB error | Backoff and retry. No-match or ambiguous abstains. |
| PDS error | Backoff. Stop after six create attempts only on definite refusal or verified absence. Unknown writes are verified before retry. Retractions are retried forever. Redirects from the PDS or DID resolution are treated as errors. |
| Create applied but response lost | Read back and adopt the matching record. `createdAt` is fixed in D1 when publication is decided. |
| `listRecords` returns 200 with a malformed body | The `retract` run fails and keeps all tracking rows. |
| `putRecord` or `deleteRecord` returns 2xx with HTML, an empty body or a non-object | Treated as a failure. The row stays `publishing` or `retract` and is retried. A delete accepts an empty JSON object `{}`. |
| `putRecord` returns a different record URI or a malformed CID | Treated as a failure and retried. The CID's shape is checked, not recomputed. |
| Pending capacity reached (`MAX_PENDING`) | As before, drop excess new candidates, never existing work. Count in `meta.dropped_pending_full` and `run.dropped`. Edits and deletes still apply. |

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

- The computed sets are cached in one `meta` row (`optout_cache`, about 230 kB at today's size) for 100 seconds. Reuse requires enough remaining validity for the rest of the 95-second work window. Otherwise refresh early, even if a late previous tick left a few seconds on the cache. If that refresh fails, do not fall back to the old cache. Every AI launch and publish still checks actual expiry.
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
- No new opt-out decisions are made. Outstanding retractions from a previously validated snapshot still apply, even if the current refresh fails.
- Each run tries again. A cached set is never used after its snapshot turns 4 hours old.

### Retraction

`meta.optout_applied` contains the last successfully applied denial set, independent of `optout_cache`. On change, the fenced cache write also records `optout_due`. Before another refresh, finish any outstanding application, even after a crash, expiry or unblock. This is a queued retraction obligation, not permission to process posts. A failed apply stops AI, publishing and record updates (`optout_apply_failed`).

Only newly denied DIDs need the two `(did, status)` index updates. Commit those updates, advance `optout_applied` (including removals) and clear `optout_due` together. The first run applies the full deny set. Ingest already knows the last applied denials: a new candidate from such an author becomes a text-free rejection immediately, even during a refresh outage or crash. This conservative rule can miss a post arriving on the tick that learns of an unblock. Prior permission never authorizes processing. Every run filters pending work, publishes, spoiler updates and fallback in memory against both denied and unknown authors. A cached export cannot acquire a new timestamp by reusing the cursor. A source, publisher or entity configuration change invalidates the cache. Do not mix writers.

- **Possibly on the PDS** (`published`, or `publishing` that was sent or attempted): moved to `retract` with reason `opted_out`. The existing retraction step deletes them under the delete tier of the write points, the 429 backoff and endless retries with backoff. It deletes only our record at the deterministic key, at up to 100 a run.
- **Everything else** (`pending`, `dry_run`, never-sent `publishing`): becomes a `rejected` tombstone with reason `opted_out` in `posts`.

The retraction runs from D1, which tracks every mention this service published. A mention that exists only on the PDS (for example after D1 was reset) is not found this way; `MODE=retract` covers that case.

### Cost and limits

- Per main run: 3 to 4 public requests, plus the 2.2 MB export once an hour.
- D1: point reads for the cache, due and applied sets. No SQL expansion of the unchanged deny or skip sets. Each eligibility query reads at most `max(100, requested count)` rows, once per tick for pending, publishing and spoiler updates and once per priority for spoiler classification. If skipped or delayed entries fill the window, a fenced `meta.scan:*` cursor resumes at the next indexed `(timestamp, uri)` on the next tick. A short window or enough eligible rows resets priority to the head. These cursors are not checkpoints: a crash can change order, not drop work. Large backlogs may take many ticks to traverse. Capacity counts and expiry are separate from these bounded selections.
- Earlier local workerd measurements for a full apply (3,050 denied, 227 unknown, a 107 kB bound JSON array, 2,000 tracked rows):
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
- **Reserve before every wave.** One D1 transaction checks the lease, pool and rolling window against the sum of the individual holds, inserts a unique `in_flight` journal and charges both ledgers. Near a limit, plan a smaller subset in order, then repeat both atomic checks. A small call can fit after a larger one is denied. A D1 error denies the wave.
- **Integer accounting.** All amounts are integer pico-USD.
- **Conservative holds, not averages.**
  - The hold is passes × 3 × min(context window, request bytes + 4,096) × the per-token price.
  - Clef Flash is held as 1 pass. Clairic Flash is held as 3 passes, even though 2 are expected for the current fields.
  - The response's `usage.passes` counts decode steps, not billing. Real Clairic responses reported 4 to 11 with normal `input_tokens`, so it is ignored. Only `usage.input_tokens` settles.
  - The 4,096-token template allowance, the bytes-to-tokens bound and the factor of 3 for provider-internal retries are this project's assumptions. Cloudflare does not document them as limits.
  - Typical holds are about $0.0006 (Clef Flash) and $0.005 (Clairic Flash). Typical actual costs are about $0.00001 and $0.0001.
- **Settlement.**
  - When the answers validate and `usage.input_tokens` is a strictly positive integer, the attempt is charged its reported gross cost and the rest of the hold is released.
  - One transaction marks the journal settled and adjusts the reservation month and day once each. Match the wave ID, original month, day and complete ordered hold vector. Every update must match exactly one row or the `fence` check aborts the batch. A duplicate cannot refund twice. Overruns are counted even when other refunds make the net delta negative.
  - Only a provably unlaunched call is fully refunded and removed from the attempt count. New calls do not create `ai_attempt` rows. `budget_month.gross_holds` counts authorized pico-USD before any refunds; `failures` and `unlaunched` count settled failures and unlaunched calls. These diagnostics start at cutover. The existing `attempts`, `reserved_pico`, `disabled`, `overrun_pico` and `ai_day` retain their full history.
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
- **Publisher.** Before shutdown, finish any `in_flight` or `optout_due` recovery with the old account. Run `MODE=retract` until `shutdown_complete`. Pause and drain the lease, then delete `meta.pinned_publisher`, `meta.session`, `meta.optout_cache` and `meta.optout_applied`, and configure the new account.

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

Apply migrations through `0007_batches.sql` **before deploying this Worker**. Its queries require those indexes. For an existing installation, follow [D1 rollout](#d1-rollout) first. The checked-in defaults are not the deployed settings.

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

### Batch cutover (0007, from efc0e3d6)

1. Save the deployed version, mode, limits, secrets inventory and trigger. Verify D1 recovery options. Pause with `MODE=off` and wait for every invocation and the five-minute lease to expire. Keep the pause within Jetstream retention. Use one writer only. Record the checkpoint, publisher/source pins, `budget_month`, `ai_day`, point totals, post counts by source/status/stage, retraction and uncertain-write counts. Investigate any unexpected historical queue. Do not clear the checkpoint or any ledger.
2. Apply this version of `0007_batches.sql` once after 0006. It adds `in_flight`, three zero-default diagnostic counters, and rebuilds four partial indexes for tied-timestamp seeks. Allow for one-time index scans and writes. Verify `PRAGMA index_list('posts')`, counts, pins and totals. No rows move: existing pending work (about 1,860 rows at planning time) keeps its stage, answers, retries and TTL. It can still expire if budget or throughput is insufficient. The unpublished compact experiment `4d203682` used a different local 0007: never mix them. Start comparisons on separate fresh databases.
3. Deploy the new version while paused. Restore deployed settings, not repository defaults. Use `ingest` with the pinned publisher for an initial check if appropriate: it honors retractions, refreshes opt-outs and queues posts but cannot spend AI. Restore the intended mode and even-minute schedule promptly. The new cache scope forces a full refresh on first use. Check `run.optOut`, `recovered`, `expired`, `dropped`, checkpoint progress, both spoiler queues, PDS outcomes and budget totals. A nonempty journal during an invocation is normal; repeated recoveries, a persistent `optout_due`, growing queues or failed flushes need investigation. Compare D1 Insights over matched windows.

```sql
SELECT source, status, stage, count(*) FROM posts GROUP BY 1,2,3;
SELECT key, value FROM meta WHERE key LIKE 'scan:%';
SELECT month, day, settled, json_array_length(work) AS tasks FROM in_flight;
SELECT key, json_array_length(value) AS authors FROM meta WHERE key IN ('optout_applied','optout_due');
SELECT seq, updated_at FROM checkpoint;
```

### Rollback to efc0e3d6

- Index names and predicates remain compatible with efc0e3d6. **After a run, do not simply switch binaries.** The old version cannot see the retry journal or outstanding denial set. Never restore an old database snapshot to undo this deployment: that can forgive spend and orphan PDS writes.
- Pause and drain the lease as above. If `in_flight` or `optout_due` is nonempty, use the new code in publisher-enabled `ingest` to finish recovery first, then pause and check again. If recovery cannot finish, stay paused and repair it. Do not delete the journal or refund uncertain reservations by hand.
- With both journals empty and the worker paused, clear `optout_cache`, `optout_applied` and `scan:*` from `meta` to force fresh source reads and full denial application on any later upgrade. Restore the saved version and configuration. No queue conversion is needed. Leave the new schema, PDS state, write points, all spend ledgers and the checkpoint intact.

### Reproducible local measurements (0007)

Run `slots run build -- node bench/d1.mjs 720` on Florian's Mac with the pinned dependencies and both comparison commits present (`36` is a short smoke sample). It bundles each `runOnce` with its own migrations into local Miniflare/workerd, simulates a separate request per invocation and blocks external networking. All calls to AI, Jetstream, opt-out sources, TMDB, AppView and PDS are fakes. The meter sums **D1 `meta.rows_read` and `meta.rows_written`**, including D1's index accounting, for every statement and batch, including lease/pins, opt-out refresh and apply, ingest, inference, publishing, point reservations, retractions, spoiler checks and cleanup. `first()` is metered via the same SQL with `all()` and row zero. Setup, seed data, migration and operator checks are excluded.

| Scenario | efc0e3d6 reads / writes | Compact 4d203682 reads / writes | Current reads / writes |
|---|---:|---:|---:|
| Steady day, 720 runs | 19,891,578 / 238,707 | 820,460 / 25,679 | 866,861 / 132,012 |
| Peak, four runs | 144,999 / 8,890 | 35,456 / 352 | 38,189 / 5,514 |
| Cutover, first twelve runs | 394,339 / 12,720 | 56,102 / 3,904 | 55,294 / 5,469 |
| Skipped-author backlog, three runs | 195,658 / 138 | 6,800,512 / 25 | 20,347 / 92 |

- Steady: **95.6% fewer reads and 44.7% fewer writes than deployed**. All three handled 3.6 million events, 14,000 candidates, 16,100 model calls, 840 creates and one retraction with equal ledger charges. About 5% of events are unrelated deletes. One full denial application plus 60 additions. Keeping the original `posts` queue adds 46,401 reads and 106,333 writes per day versus compact. It misses the 30,000-write goal, but avoids a second storage format, page size and repair issues, and a manual rollback conversion. Most of the read savings come from opt-out deltas and filtering.
- Skipped: a single unknown author, tied timestamps, 1,860 pending, 5,000 publishing, 5,000 missing spoiler answers and 5,000 eligible for spoiler updates. No inference or PDS writes. Queue selections alone read 1,808 rows across three ticks, including at most 101 per pending, publishing or update query and 301 per fallback query. The totals include the initial full denial apply. The compact prototype's unbounded OFFSET loop amplified reads on this case. This is a stress case, not an expected daily volume.
- Same synthetic history for all three: 109,199 rejected and 16,094 published historical posts, 31 days of AI charges, a near-empty remaining spoiler pool, 750 prior point buckets, 3,050 denied and 227 unknown authors. Expiring six-hour keys are seeded in each layout. The steady comparison assumes 70-day retention has reached equilibrium: the base expires 16,100 old call logs; the new version no longer produces them. **During transition, old logs still expire**: in this local sample that adds about 16,100 writes and reads per equivalent day to the new version. Old pending/tombstone cleanup also costs extra. The daily target is not a transition guarantee.
- Peak: 60,000 events and 240 candidates per run, 39% first-stage pass rate, 100 candidates and 200 calls allowed per run. All made 556 calls, published 24 and kept 560 waiting. Cutover starts each version with the same old expiring tombstones, per-call logs and 1,860 live pending rows plus 233 new candidates over 12 ticks; all made 1,236 calls, published 14 and kept 893 waiting. When budget stalls, counting a full 2,000-row pending queue once per active flush can itself cost over a million reads per day.
- These are local counts, not billing or latency guarantees. Steady uses a synthetic 15% first-stage pass rate, 263/544 input tokens, 6% final matches, $8 live monthly ceiling with headroom mid-month, current spoiler answers and no provider outages. The fixture is sized for throughput, not a forecast of deployed settings or sustained monthly coverage. Different pass rates, failures, many edits, backlog, opt-out churn and active spoiler work change the result. A higher acceptance rate may exhaust the budget well before all candidates run. No paid inference or real service was used.

### Historical reference: migration 0006 only

The steps below describe the previous deployment, not the current cutover.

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

- Continue expiring legacy per-attempt audit detail at 70 days. The rolling guard reads `ai_day`, not the audit log.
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
