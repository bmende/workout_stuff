# Acquisition implementation checkpoint

## Available commands

- `coaching strava activities` (latest 10)
- `coaching strava activities --start 2025-01-01 --limit 5`
- `coaching strava activities --end 2025-03-31 --limit 5`
- `coaching strava activities --start 2025-01-01 --end 2025-03-31`
- `coaching strava activity ACTIVITY_ID`
- `coaching strava streams ACTIVITY_ID --keys time,distance,heartrate,watts`
- `coaching strava sync --start YYYY-MM-DD --end YYYY-MM-DD --limit 20 --pages 1`
- `coaching coros activities --start YYYY-MM-DD --end YYYY-MM-DD --limit 20`
- `coaching coros sync --start YYYY-MM-DD --end YYYY-MM-DD --limit 20` (same persisted history)
- `coaching coros activity LABEL_ID --sport-type SPORT_TYPE`
- `coaching coros laps LABEL_ID --sport-type SPORT_TYPE`

Earlier flat commands remain compatibility aliases. The nested COROS commands
select a known history pair and execute under one lock; no separate selection
step is required. Scheduling controls are `coaching sync status|enable|disable|run-due`;
`enable` and `disable` additionally require a provider name.

Strava queries return private activity data to stdout; redirect only to protected
storage and do not paste output publicly. Activity queries accept independently
optional start and end dates, with no 31-day cutoff. `--limit` caps total results
(1–50, default 10); `--pages` is a request cap (1–5, default 1), not a multiplier.
The same rules apply to the flat `coaching strava-activities` command. Query
provenance reports unset bounds as `null` and flags results as truncated if the
cap may have left matches out.

Explicit `strava sync` persists summaries and queues separate detail and stream
requests. Both dates are required, at most 31 days apart. Dates send UTC start
midnight and the midnight following the end date. `--limit` is the page size
(default 20); `--pages` is the per-invocation page cap (default one). Repeat the
same dates and page size to resume a partial manual window. The disabled-by-default
scheduled job resumes its own fixed window before opening another rolling window.
Each committed page stores summaries, both jobs, and continuation together.

`coverage.state=ended` means a short page was observed, not that discovery is
exhaustive. Strava's scope, date boundaries, and offset ordering are not verified
as a snapshot. New IDs at the same timestamp can advance normally. Repeated IDs,
a newer start after an older one, or a 100-page window cap block traversal without
guessing a cursor. `strava reconcile` uses the same bounds and caps as `strava sync`,
but always starts a new manual traversal at page 1 and retains older windows and
seen IDs. It records the previous manual window for the same bounds, if any.
Resume a partial reconciliation with `strava sync` on the same bounds and page
size rather than repeatedly restarting it. Reconciliation is observational and
never resets per-component attempts just because a source reappears.

`coaching strava drain` skips discovery and processes due jobs. Sync first makes
at least half its attempt budget available to already-due jobs, in oldest-due
order, then discovers and drains with the remaining budget. A small run may spend
its entire budget on prior work. Discovery errors don't discard jobs. Each job
can use up to five component tries, persisted with retry backoff even when a request
cap prevents retrying an observed server failure. Individual HTTP retries count
separately against the invocation budget. A rejected HTTP
response is not proof that an activity or stream is unavailable. A valid keyed
response with no requested samples is recorded as unavailable; missing fields in a
nonempty response are limitations. All nine supported keys are requested together.

Sync and drain default to 60 actual HTTP attempts (including retry GETs and token
refresh POSTs); `--max-requests` accepts 1–120. Managed requests use a 120-second
monotonic admission/stream-check budget, up to 10 seconds per HTTP timeout phase,
12 MiB per response, 64 MiB per invocation, and a two-million stream sample budget.
A stream response larger than the full sample budget is blocked; one that only
exceeds the remaining budget is deferred so smaller due jobs can proceed.
These are not hard whole-process deadlines or provider daily throttles. Responses
are read without negotiated compression. CLI raw queries use the same writer lock
and persisted cooldown (read and overall quotas, Retry-After, and a quarter-hour
fallback for ambiguous 429s), but do not retain provider payloads. Managed calls
classify HTTP errors without reading their bodies and do not sleep through cooldown.
A valid final successful response is committed before any subsequent request can
proceed; interrupted requests can be replayed. Scheduled Strava results include
the acquisition report in `sync run-due` and `sync status`. Provider failures enter
scheduler retry backoff, respecting any longer cooldown; a normal page cap does not
count as failure.

`strava refresh` explicitly requeues completed detail or stream jobs and drains
only the selection under the shared request/cooldown budget. `strava reset`
locally requeues blocked, exhausted, or unavailable jobs. Both validate the whole
selection (up to 20 local source IDs, one or both components) before changing job
state. Last-good acquisitions survive failed or unavailable refreshes. Job status
reports the maintenance action separately; use drain to resume outstanding work.
Regular rediscovery does not requeue completed or terminal jobs. The earlier
`StravaClient.incremental_sync` writer is retired; use `sync_strava` instead.

Schema 7 records immutable fetch observations separately from deduplicated raw
JSON acquisitions, including the requested provider identity and actual observation
time. It does not infer bindings for schema 6 acquisitions. Obtain new summary,
detail and stream observations to build a snapshot for those sources. The internal
`current_strava_snapshot(store, source_id)` returns local fetch references and an
acquisition-input fingerprint when the current summary and detail agree on identity,
UTC start and elapsed duration, and the stream fetch was bound to those anchor
generations. Timestamps with more than six fractional second digits are rejected
rather than rounded or truncated. Changing either anchor invalidates the old binding, even if the
metadata later reverts. A bounded, strictly increasing non-negative integer time
axis must be present; nonzero offsets are preserved. Identical refetches and title
edits do not change the input fingerprint. This is neither a normalized matching
fingerprint nor proof that auxiliary series align: normalization, alignment,
matching rules and link decisions remain deferred. Detail and streams are not
promoted into `current_components`.

COROS history preserves raw responses privately and upserts source records without
automatic cross-provider linking. Detail and laps require an exact previously
queried identity pair. Their terminal output references private provenance rather
than printing health/location payloads. Unknown response formats fail closed.
Live schemas are validated before executing an allowlisted read operation.

## Verified live, with explicit time-limited user authorization

A small recent-window query returned seven activities from each provider. One
COROS detail call succeeded; Strava detail and four requested stream fields also
succeeded. No account identifiers or samples are recorded here. The providers'
results have not been linked, and count equality does not establish identity.
COROS history used JSON-encoded display text with explicit LabelId/SportType pairs;
the parser accepts those fields conservatively and retains the source response.
Strava streams used keyed objects, now normalized without discarding metadata.

## Confirmed live comparison closeout

A native-run FIT and a user-confirmed Wahoo-synced cycling FIT downloaded,
validated and decoded successfully. The user explicitly confirmed one run and
one ride identity pair for comparison only. Four bounded read-only Strava GETs
retrieved details and six requested stream fields for these two activities.
Private owner-only machine-readable and human-readable reports retain source
identifiers, acquisition metadata, raw/file hashes, parser version, requested and
returned metadata, units, coverage, timing rules and unavailable-field reasons.
No raw samples, identifiers or exact workout metrics are included in this document.

Both pairs had matching FIT record/Strava time sample counts and elapsed spans.
The run returned all requested fields; cycling power was absent, as expected for
an outdoor ride without a power meter. FIT timestamp gaps and lap coverage were
reported rather than silently filled. The reports do not establish per-sample
value equality, GPS/route equivalence, or byte identity with a Wahoo-device original.
Strava laps were not retrieved. Wahoo origin is based on user confirmation, not
independent device attestation. No application source links or merges were created.
This completes the bounded aggregate comparison, not every acceptance criterion
of the broader implementation plan. No additional live calls are needed for closeout.

## Scheduled FIT acquisition checkpoint

The disabled-by-default COROS job now includes a direct FIT queue with per-item
retry state. Offline validation: 125 tests passed, two skipped; Ruff, whitespace
and repository privacy checks passed. Tests exercise the real command/quota/import
path using synthetic MCP responses, restart deduplication, exact-byte preservation,
and two activity identities sharing one content-addressed original. Quota rejection
is distinguished from activity failure and restores the scheduled reservation even
when scheduler and quota clocks differ. No live scheduler invocation was performed.

## Remaining work and known limitations

- `coaching coros fetch-fit LABEL_ID --sport-type SPORT_TYPE` requests one known activity using direct delivery;
  `--url-delivery --approved-host VERIFIED_HOST` explicitly selects URL delivery.
  Only a standard embedded binary resource or an explicit structured downloadUrl
  is accepted. Other formats and unverified hosts fail closed. A first live run-FIT
  attempt failed with an internal type error before a usable response was retained;
  it counted against the original authorized live attempt budget. The user later
  explicitly permitted further purposeful attempts. A subsequent native-run FIT
  and a cycling FIT both downloaded and decoded successfully; exact bytes and
  response provenance are private. Wahoo origin was subsequently user-confirmed;
  the explicitly confirmed comparison pairs are covered above. No source links
  were created.
- `sync run-due` constructs bounded acquisition jobs for authorized providers.
  It performs no network requests unless the provider is explicitly enabled and due.
  Each job covers at most seven days and 20 summaries; failures are independent.
  COROS also has a direct-delivery FIT queue for known run/cycling types, limited
  to two attempts per run, five scheduled attempts per activity, durable backoff,
  and the shared 50-attempt/24h quota. Downloaded pairs are skipped. No scheduler
  was enabled or installed; scheduled acquisition is tested with synthetic providers.
- The scheduler core persists exponential retry/checkpoint state and serializes
  callbacks; injected-job tests do not prove actual provider acquisition.
- Strava quota headers stop further calls on exhaustion. The client now honors
  valid numeric/HTTP-date Retry-After values on retryable responses, with at most
  three requests and a 30-second per-wait cap. Longer requested waits fail without
  sleeping or retrying early and expose safe delay metadata. Malformed values use
  bounded fallback backoff. The scheduler persists the larger of provider cooldown
  and normal backoff, measured from callback completion; restart tests verify no
  early retry. Invalid delay metadata falls back safely and unrepresentably long
  delays fail closed. Truncated sync windows do not advance checkpoints.
- Source payload provenance and schema compatibility need continued review before
  claiming the complete original implementation milestone.
- Live verification permission is time-limited and must be renewed before expiry
  or a live task likely to overrun it. Saved credentials alone do not renew consent.

Nested CLI checkpoint: 119 tests passed, two skipped; Ruff and the repository
privacy check passed. The new regression tests cover compatibility routing,
required COROS identity pairs, shared-lock execution, unknown-pair rejection,
main-command dispatch including FIT options, and disabled scheduling. Independent
review found no blocking defects; the noted dispatch coverage gap was addressed.
No live requests were made for this refactor.

Earlier acquisition checkpoint: 96 tests passed, two skipped; Ruff passed. A production
HTTPResponse adapter regression now covers pinned transport response consumption;
embedded FIT byte preservation/idempotence also has synthetic coverage. Review
added schema-dependent FIT arguments, but this is not a confirmed diagnosis of
the live type error. Later authorized retries and comparison are recorded above.
This earlier checkpoint alone was not evidence of live FIT or comparison success.

The bounded acquisition task is closed. A subsequent offline hardening pass added
non-empty synthetic FIT/FIT.GZ tests through the real decoder (including sentinel
and absent HR, gaps, lap units/timestamps, original bytes and reproducibility),
keyed Strava stream normalization/metadata regressions, and bounded Retry-After
client tests. A follow-up added persisted scheduler cooldowns and controlled-clock
restart/invalid-delay tests. Full suite: 147 passed, two skipped; Ruff and privacy
checks passed at that checkpoint. A subsequent reviewed FIT analysis slice adds
observed-interval time-weighted summaries, explicit timer pause handling, conservative
clock-recovery exclusions and native/compressed speed precedence. Full offline
suite: 184 passed, two skipped; Ruff, changed-file formatting and privacy checks
passed. See metrics.md for interval assumptions and limitations. Computed per-lap
summaries and a readable `review-fit SHA --text` view are now implemented in a
subsequent slice. Review validates private storage, rejects symlink/nonregular
originals, verifies the exact original-byte hash and decodes a bounded private
snapshot under the shared writer lock without database setup. The shared lock
opens without following symlinks and validates its file descriptor. Full suite:
225 passed, two skipped; Ruff, whitespace and privacy checks passed. Explicit
activity/source linking and safe backup/restore workflows remain follow-ups,
along with a runnable container persistence check. Container execution
remains unverified where the daemon is unavailable. Scheduled acquisition has
offline coverage only and remains disabled.
