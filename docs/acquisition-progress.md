# Acquisition implementation checkpoint

## Schema 16: separately opted-in automatic linking

The earlier manual-only checkpoint below remains historical. Schema 16 starts off and
only permits policy v1 to create a new canonical from two unlinked sources. The policy
rechecks current High evidence, mutual uniqueness, selected starts across the saved
library, decision history, and independent trace agreement in the guarded write
transaction. Automatic confirmations and undos retain ordinary decision receipts and
immutable provenance. An undo suppresses the pair for future automation, not manual review.

Activation is a separate local command; synthetic verification does not enable a real
store. Keep external scheduling and deployment gated on a verified recovery rehearsal
and the non-root container persistence check.

## Available commands

- `coaching strava activities` (latest 10)
- `coaching strava activities --start 2025-01-01 --limit 5`
- `coaching strava activities --end 2025-03-31 --limit 5`
- `coaching strava activities --start 2025-01-01 --end 2025-03-31`
- `coaching strava activity ACTIVITY_ID`
- `coaching strava streams ACTIVITY_ID --keys time,distance,heartrate,watts`
- `coaching strava sync --start YYYY-MM-DD --end YYYY-MM-DD --limit 20 --pages 1`
- `coaching coros activities --start YYYY-MM-DD --end YYYY-MM-DD --limit 20`
- `coaching coros sync --start YYYY-MM-DD --end YYYY-MM-DD --limit 20` (history and due FITs)
- `coaching coros drain` (due FITs only)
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

## COROS schema 8 backlog

Both raw history spellings commit validated summaries, eligible run/cycling FIT
jobs, and private envelope provenance with coverage in one database transaction.
Coverage is `possibly_truncated` at the requested cap and `unknown` below it,
including an empty list. There is no verified history cursor or exhaustion signal.
A failed database commit can leave a private, unreferenced response envelope.
Summary projection still maps only verified identity and sport.

Manual sync and the disabled-by-default scheduler use the same service. Discovery
gets at most one call and cannot spend the FIT attempt budget. Empty and transiently
failed history do not suppress draining. Authorization and provider cooldown stop
requests. Scheduler status and `sync run-due` retain the sanitized COROS report
and back off on provider failure, honoring a longer reported cooldown. Manual
`coros sync` and `coros drain` still print the report on provider failure and exit
with status 1; a normal budget stop or no due work is not a provider failure.
The queue survives restart and falling outside the history window. Order is due
time, first discovery, then local source ID. Each job allows up to
five queued tries with durable exponential backoff. Migration retains safely
matched legacy retry attempts, not legacy completion. Completion records the
existing verified FIT writer outcome; manual fetch still rechecks current bytes.
Completed jobs are not continuously re-audited or automatically refreshed.
Explicit single-activity fetch remains available; managed URL fallback is not.

Managed invocations default to five FIT attempts, accept up to ten manually, and
inspect at most twice that many candidates. Manual and scheduled acquisition use
one shared transport budget per run, even though individual reads open separate
MCP sessions. By default it admits up to 120 HTTP exchanges: COROS discovery,
OAuth and refresh, MCP initialization, tool inventory pages and calls, permitted
redirects and retries, session traffic, and approved FIT URL downloads. This is
an admission ceiling, not a rate throttle. The programmatic budget supports
1–240 requests, up to 300 seconds, and byte limits no higher than the defaults.

The usual 180-second monotonic window is checked at request admission and while
consuming bodies. Managed MCP operations have a 30-second foreground timeout;
if it fires after the transport window has elapsed, the run reports a time-budget
stop. A failed or cancelled foreground operation skips network session teardown.
After an RPC completes, session teardown has its own one-second timeout: a stalled
DELETE does not discard the result, but caller cancellation still propagates.
These timeouts are not hard deadlines for in-flight I/O, DNS, JSON/FIT parsing,
or local storage.
MCP bodies are limited before buffering or SSE parsing: wire and decoded
body bytes each have a 72 MiB per-response and 384 MiB per-run ceiling. MCP accepts
identity and bounded gzip; approved FIT URL downloads remain identity-only and
close redirect bodies without reading them. Headers, TLS framing, and local
parser memory are not included in those byte counters. The SDK closes a successful
SSE response at its final RPC event rather than waiting for EOF. Consumed bytes are
bounded and detectable framing errors are rejected, but unread bytes and EOF-only
checks (such as a missing trailing gzip checksum or short Content-Length) do not
invalidate a completed SSE event. Tool input schemas resolve locally, including
local JSON references; unknown schema resources are never fetched.

Saved history/detail/laps envelopes are still capped at 2 MB and FIT envelopes at
68 MB; FIT validation retains the existing 50 MB file bound and parser limits.
A transport budget stop is reported separately from provider failure; an already
successful final response is still saved. Metadata and tool HTTP 429 responses
persist a shared cooldown using `Retry-After` when available. The separate local
quota reserves at most 50 logical FIT attempts per rolling 24 hours. Connected
reads reserve immediately before the first admitted FIT tool POST, including
failed/interrupted attempts, but not if discovery or setup exhausts the budget.
A quota denial leaves the oldest job unchanged.
The legacy fixed counter can conservatively restrict admission for up to two days
from its saved window start; a backward wall clock fails closed. This is not a
claim about the provider's own quota. No unverified FIT absence or detail schema
is inferred.

### Explicit COROS maintenance (schema 13)

`coros refresh` accepts 1–20 distinct local IDs for completed FIT jobs, validates
all before starting, and makes at most ten direct FIT attempts per invocation.
It shares the normal FIT quota, transport caps, cooldown, and verified writer.
Each selection has its own retained refresh record; `coros refresh-status` shows
its latest state (`pending`, `requested`, `deferred`, `failed`, or `completed`).
Deferred and interrupted requests are not automatically retried. If a committed
intent has recoverable bytes, `coros recover-fit` can finish that refresh. A failed
refresh leaves the normal job, prior bytes, and evidence unchanged. Identical
bytes reuse the original acquisition; new bytes create a new immutable version.
The newest successful intent selects the current FIT, even when it returns to an
older acquisition. Recovering an older intent retains its history without displacing
a newer success. Selection and matching invalidation commit together; receiving
the already-current bytes advances intent order but does not invalidate matching.

`coros reset` atomically requeues 1–20 distinct eligible `blocked` or `exhausted`
jobs offline. `coros reconcile` explicitly repeats one supported history window
without draining or resetting FIT jobs. Neither ordinary rediscovery nor
reconciliation renews attempt budgets. History still has no established paging
or exhaustive absence semantics: a capped result is `possibly_truncated` and a
short result is `unknown`. Conditional COROS detail mapping remains unverified.

Recovery and legacy verification are separate, offline commands with 1–20 rows
per page, using an existing private database. Migration runs under their writer
lock. `coros fit-orphans` requires schema 13 and SQLite deserialize support. Under
the cooperative writer lock (which may create `.writer.lock`), it copies at most
128 MiB from the pinned database descriptor into SQLite memory. It never opens
SQLite on the database path, checkpoints data, or creates SQLite sidecars. It
refuses nonempty WAL or rollback journals and unsafe sidecars. Close other users
of the store and use checkpointed storage; do not delete journal files to bypass
the check. Detected database changes during the call discard the page. This is
not a guarantee against writers bypassing the cooperative lock.

Each call inspects at most 128 new entries in the first 4,096 directory entries.
`visited_entries` counts all entries returned by iteration, including cursor
replay and one lookahead; its per-call maximum is 4,097. This is not a total
walk budget: a full 32-page scan with no early result limits can visit 67,616
entries in aggregate, and result-limited walks can replay more. A directory-entry
change invalidates the cursor, but child metadata and database reference changes
between pages do not. Use stable storage for a useful inventory. Only owner-private,
regular, size-bounded entries with exact digest-shaped FIT names are candidates.
An intent filename match is not evidence that the file contains those bytes or
belongs to any activity. No content is verified and no files or records are
associated, registered, or deleted.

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
  Each scheduled history request covers at most seven days and 20 summaries;
  due COROS FIT work can be older. No scheduler was enabled or installed;
  scheduled acquisition is tested with synthetic providers.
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

## Schema 11: guarded match decisions and canonical lifecycle

Run `coaching init` to migrate an existing store. `matches confirm ASSESSMENT_ID`
shows the preview and asks before applying when input and output are terminals.
`confirm --preview`, `confirm --json`, and non-terminal `confirm` only preview unless
an explicit `--apply` is used (which cannot be combined with `--preview`).
`matches reject ASSESSMENT_ID`, `matches unlink SOURCE_ID`, and
`matches primary ACTIVITY_ID --source SOURCE_ID` preview without prompting. To apply
a preview token, repeat the same command and options with `--apply PREVIEW_TOKEN`.
The preview shows the reviewed assessment (for pair decisions), associations, and
exact canonical values, primary, and provenance before and after the proposed change.

Apply takes the shared writer lock and rebuilds the proposal in an immediate SQLite
transaction. Tokens bind to this store and command, the selected pair's current
semantic matching inputs, the assessment and rules, and the reviewed canonical
state and membership. A fresh assessment is needed after relevant pair evidence,
rules or pair links change; if only the canonical proposal changes, preview again.
An identical or irrelevant refresh does not invalidate the token as long as the
current usable matching inputs remain equivalent. Assessment confidence and ambiguity
describe the historical candidate search, not a fresh search for other candidates.
Hard contradictions cannot be overridden, and the command cannot move a linked source
or join two canonicals. Replaying a successfully applied token returns its original
receipt without another write; confirmation replay requires its original links to
remain in place. If a fresh assessment shows that both sources already belong to
one canonical, it is not actionable: there is no new preview token or receipt.

Decision history is append-only. List/show report the selected assessment alongside
current decision status and the prior rejection ID if present. Rejection is keyed to
the pair (in either direction) and semantic evidence, not fetch time, title, GPS,
power, or assessment/rules version. Rules-only reassessment keeps the rejection.
Changed evidence requires reassessment and is labeled reopened if still eligible;
returning to previously rejected evidence restores its rejection. Neither assessment
nor acquisition automatically applies a decision.

For a new canonical, primary selection prefers the source with more available
canonical fields (known sport class, UTC start, measured distance), then usable
normalized evidence over summary evidence, then the smaller local source ID. Use
`confirm --primary SOURCE_ID` to override that choice, not eligibility. Values come
from the primary alone; known values record the local source and matching fingerprint,
and unknowns aren't filled from the other source. Attaching to an existing canonical
leaves its primary, values and provenance unchanged. To update them, use the separate
`matches primary` preview/apply command with a linked source.

Unlinking a non-primary leaves the values alone. Unlinking a primary with sources
remaining requires `--replacement SOURCE_ID`, and previews that source's values. Last
unlink deactivates a match-created canonical but keeps the row, immutable decisions,
provider evidence and original files. Legacy/standalone canonicals remain active and
keep their original values when there is no replacement. Schema 11 does not infer
primaries or rewrite legacy associations. Legacy assessments with invalid source IDs
cannot be listed, shown, or applied. Unrecognized or malformed legacy canonical
values cannot be printed as exact proposals; review refuses them rather than exposing
arbitrary text. See [sport totals](metrics.md) for counting and unknown distance.

With SQLite foreign keys enabled, the schema requires every non-null primary to
be a member of its canonical at commit. A match-created active canonical must have
a primary; an inactive canonical must be match-created, with neither a primary
nor source links. The service can update links and primary together inside one
transaction. SQL checks receipt roles and verifies pair and evidence references
against the immutable assessment. For unlink receipts, SQL checks the post-delete
state: the source exists and is now unlinked. It cannot prove that the source ever
belonged to the activity named in the receipt.

The guarded decision service verifies the token against the current preview,
recomputes eligibility where applicable, and verifies the reviewed values and
provenance. For an unlink it verifies the source's exact current canonical
membership, removes that association, and records the actual prior canonical in
one transaction under the shared writer lock. Direct SQL decision writes are
unsupported: database constraints do not authenticate tokens, reviewed values,
or prior unlink membership. Receipt replay trusts the stored receipt as a record
written by the service; it does not authenticate manually inserted rows.

## Schema 12: matching after acquisition

Manual and scheduled Strava and COROS sync/drain process committed matching work after
acquisition. This local step can run even if discovery fails or provider access is in
cooldown. It never confirms, links, or writes to a provider. It does not enable scheduling.

- `coaching matches list` shows one published assessment per pair, with current, stale,
  or withdrawn status, the decision (including prior rejection), and each source's
  processing and evidence status. A previously assessed pair outside the current
  bounded search is withdrawn, not an active suggestion. Explicit `matches assess`
  writes history without replacing the worker's published result. `--source SOURCE_ID`
  matches either member; `--before ASSESSMENT_ID`
  pages backwards. `list --history` and `show ASSESSMENT_ID` still read immutable history.
- `coaching matches work` shows durable processing status even for sources with no
  suggestions; use `--after SOURCE_ID` to page. Neither command needs provider credentials.
- `coaching matches reconcile --limit 8` explicitly discovers retained local sources
  in bounded pages. Repeat while `reconcile.more` is true, then run `coaching matches
  drain` until no local work remains. Reconciliation finds pre-schema-12 data and
  rechecks completed inputs without replacing unfinished reservations or cursors.
  Exhausted work stays terminal until its acquisition changes. No snapshot or FIT ID is
  required. Migration itself does not enqueue or read raw data from every old source.

Acquisition changes enqueue local work in the same SQLite transaction. Current detailed
inputs are the coherent Strava head and the newest retained COROS acquisition after
identity and byte verification; a rejected input does not cause an older FIT to be
substituted. Blocked or unavailable Strava components invalidate matching without deleting
last-good fetches. Unsupported compressed FIT timestamps fail closed and are shown in
work status. A comparison using summary fallback remains provisional. Rejection is
bound to matching fingerprints, not fetch IDs or rules versions; new immutable provenance
for an identical refresh does not reopen a rejection.

Acquisition, normalization, and canonical link changes advance a persisted search
revision. This conservatively makes published results stale immediately, including
pairs not returned by a capped search. Work resumes in bounded steps for previously
tracked sources. A partial pass keeps its cursor and original revision; if the
pool changes before it finishes, its results stay stale and a follow-up pass is
queued. Pending sources, partial passes, and stale completed sources each get a
turn even when new work keeps arriving. Results also stay stale while pending
evidence could still add competitors. An unrelated change can therefore temporarily
make otherwise unchanged pairs stale. Reconciliation keeps the committed evidence
selection until recheck finishes and does not advance the revision for an unchanged
failure. Changes to legacy COROS FIT markers invalidate the pool immediately and
are checked lazily as tracked COROS sources are revisited.

Scheduled runs use one local drain after both provider callbacks, even when no
provider is due or enabled. Its report is separate from provider retries and cooldowns.
A local drain admits 8 source steps by default (maximum 20), with a three-second monotonic
admission window checked between steps, not a hard deadline on an in-progress parse or
transaction. Each step uses the existing byte, sample, FIT-frame and index-hit caps;
it considers up to 16 search candidates and 8 already-known pairs, with a persisted
cursor for further known pairs, including those no longer in the start window. Discovery
cap overflow remains visible as incomplete search; it is not an exhaustive candidate scan.
Interrupted reservations are reclaimed under the shared writer lock, with up to three
consecutive interrupted attempts per step. Work rotates among sources instead of letting
one large or bad source block the rest. Locally damaged files that did not change through
an acquisition transaction can be rechecked with explicit reconciliation.

## Schema 10: bounded local match suggestions

`coaching matches assess SOURCE_ID` explicitly records cross-provider assessments for one
local source. Use `matches list --history --source SOURCE_ID` for historical assessments
initiated from that source, and `--before ASSESSMENT_ID` to page backwards.
`coaching evidence buildlocal SOURCE_ID --strava-snapshot SNAPSHOT_ID` or
`--coros-fit-acquisition ACQUISITION_ID` normalizes one explicitly selected retained input.
Assessment, list, show, and evidence build don't fetch, link, merge, reject, or load
provider credentials. The schema 11 decision commands above are separate.

The search uses indexed UTC starts from immutable summary and normalized evidence within
±300 seconds, plus existing same-canonical links. It validates search hits against the same
selected input used in comparison, not the compatibility start on the source record.
It assesses at most 16 distinct candidates (`--limit` can lower this), with a separate
32-hit bound per evidence index. Historical versions and same-provider summary hits can
consume that budget; overflow means competitors may remain unassessed.

Detailed comparison selects the current coherent Strava snapshot or the newest retained
COROS FIT acquisition, **not** the newest usable FIT normalization. For that selected
input, only its latest normalization row is considered: a newer unsupported or invalid
row masks older supported rows. An unbuilt or unusable selection can fall back to the
promoted immutable summary (legacy evidence only if no promoted summary exists), never
an older normalized input. Explicit summary subtype is retained; COROS identity-only
history supplies no FIT timing or sport measurements. Unanchored sources outside an
existing group are not searchable. Multiple
plausible results, an incomplete search, or an unassessed reverse competitor prevent a
unique high suggestion. A high result is local to the searchable pool, not proof that
all activities have been acquired or normalized.

`local-match-v1` reports signed candidate-minus-source UTC start/end, elapsed,
timer/moving time and total-distance residuals. Known sport or subtype disagreement and
different canonical groups make a pair ineligible. Metadata hard limits are 90 s (start),
120 s (end), max(120 s, 15%) for elapsed, max(120 s, 25%) for comparable timer/moving
semantics, and max(300 m, 20%) for total distance. FIT timer and Strava moving time are
not interchangeable: large cross-semantics differences are uncertainty. Unknown fields
are not contradictions.

Distance progression (m/s) and HR (bpm) use fixed 10-second UTC bins covered continuously
by valid active samples in both inputs. Edges over 10 seconds, pauses, unknown activity
state and missing samples break coverage. Endpoints use nearest samples within 2 seconds
of each target and each other, never time shifting or interpolation. At least 60 seconds
and 50% of the larger elapsed UTC span minus known pauses is required per channel; unknown
time stays in the denominator. Median and 75th-percentile absolute residuals are reported.
Strong conflicts (median at least 1.5 m/s or 18 bpm, or 75th percentile at least twice
that) veto rather than averaging with positive evidence. Close series have a 75th
percentile at most 0.45 m/s and 6 bpm, respectively. High requires both close series,
close start (≤20 s), known compatible sport/subtype, sufficient metadata, and no detected
ambiguity. Medium needs at least one close series (or is a downgraded high); low covers
sparse or weak evidence and ineligible results. Bands are heuristics, not probabilities.
There is no GPS or power scoring. Inputs above 24,000 points, 4 MB of normalized JSON,
or seven days of duration are not compared as detailed evidence.

## Retained-data compatibility verification

The Strava time-sampling interpretation and strict-first Garmin compatibility
changes were verified against retained responses without refetching them. The
subsequent COROS replay implementation adds schema 15: a saved embedded FIT can
complete an eligible unfinished acquisition while preserving the original fetch
time and recording a separate processing timestamp. New requests have independent
observation identities; replay and recovery reject superseded observations and
malformed provenance. Legacy responses retain their original bytes and are
identified explicitly as legacy evidence rather than assigned a new observation.

The bounded private verification made and integrity-checked a SQLite backup under
the shared writer lock before migration from schema 14 to 15. One retained COROS
FIT was accepted using compatibility decoding, and local matching processed four
work items and four assessments without errors. Exact protected-state comparisons
found no changes to links, decisions, canonical ownership, scheduler state, quota,
or acquisition attempts. No provider request was made. Compatibility exclusions
and incomplete HR/timer evidence remain explicit limitations; successful replay
is not a claim of complete fidelity or a strong match. Strava auxiliary alignment
and the usefulness of current suggestions remain separate verification tasks.

Automated verification at this checkpoint: 846 passed; container execution and a
wrong-owner fixture were skipped because the environment could not support them.
This does not close the full acquisition-and-matching acceptance checklist.

## Acquisition-and-matching acceptance checkpoint

The L1–L11 mapping in `acquisition-and-matching-plan.md` was checked against the
current test names. Two missing explicit assertions were added: persistence of all
nine populated Strava streams, and redaction of malformed sensitive provider data
through sync/status. Independent review covered those tests, the alignment change,
and the confirmed-source review/summary-timing slice. Final automated verification
was 911 passed and two environment skips (Docker unavailable; wrong-owner fixture
unavailable), with Ruff, whitespace and staged privacy checks passing.

After a verified schema-15 backup, a provider-free local reconcile processed 26 work
items and 12 assessments in three bounded calls, with no errors or exhausted work.
Four v5 normalized rows were appended; all previous normalized rows and acquisition
metadata were preserved. Exact protected-state comparisons found no changes to
links, decisions, canonical ownership, scheduler/provider state, quota or acquisition
attempts. The limits are cooperative admission bounds, not hard interruption of an
already admitted operation.

The resulting current view contained two eligible, undecided, provisional low-band
suggestions, both with close UTC-start support and no detected ambiguity. Detailed
inputs from both providers now contain timing, distance and HR series, but availability
is not sufficient comparable coverage. Both suggestions still report insufficient
HR/distance-progression coverage, differing timer/moving semantics and unknown subtype.
No links were applied. Low bands follow the existing detailed-evidence confidence
policy; this checkpoint does not recalibrate those bands or establish match accuracy.

L1–L11 have synthetic executable coverage and this bounded saved-data workflow has
been verified. This closes the acquisition-and-matching implementation audit with
those qualifications, not every manual fidelity scenario or the original container
milestone. COROS detail mapping was unresolved at this checkpoint; the subsequent detail
inspection below establishes a bounded supplemental summary. Full field-level
combined analysis is beyond the summary-level review below. Scheduling
configuration was preserved, not enabled, disabled or independently deployed.

## Timing-led matching and actual trace verification

`local-match-v2` replaces the earlier detailed-evidence-first confidence policy.
Validated detailed start/end bounds within 20 seconds can support High unless
contradictory evidence or unresolved candidate competition prevents it. Missing
subtype or traces alone no longer caps confidence. A derived end is part of that
single timing check, not independent corroboration. Explicit conflicting source
sports remain a hard contradiction even when normalization reports unknown sport.
These are heuristic bands, not probabilities or automatic link decisions.

Identity trace comparison is separate from active training-time analysis. If a
reported timer/moving total conflicts with recorded state intervals, validated
recorded intervals can still support identity checks under the visible
`unverified_recorded_state` basis. This never relabels normalized training state as
active or changes workout metrics. Null samples, gaps, transitions and UTC endpoint
alignment safeguards remain. Each channel reports whether comparison occurred,
window counts, seconds, coverage, median/P75 residuals and exclusions; no comparison
has null residuals, not a fabricated zero difference. Tests deliberately alter HR
and distance traces to prove they veto timing-close pairs. Retained-state and source
conflict digests independently protect assessment/preview freshness without changing
legacy rejection identity keys.

After independent review and a verified private backup, provider-free reassessment
of the two saved pairs produced High for both. The corresponding earlier
assessments were 13 and 15; their immutable history was preserved. Both HR and
distance channels actually evaluated 248 windows / 2,480 seconds / 94.51% coverage
for the first pair and 564 windows / 5,640 seconds / 98.91% for the second. Median
and P75 residuals were zero in both channels for both pairs; this does not assert
all individual windows were identical. Independent replay from exact referenced
inputs matched the persisted comparison results. Four assessments were appended;
normalized data and protected links, decisions, canonical ownership, scheduler
state, quota and acquisition attempts were unchanged. No provider request or real
link application occurred. Verification: 982 passed, two environment skips; review
findings concerning source conflicts and fallback labeling were corrected and
independently rechecked before reassessment.

## Confidence after confirmation

`local-match-v3` separates evidence confidence from decision eligibility. A pair
already linked to the same canonical activity can retain High when its timing and
evidence support it, but remains non-plausible for new-candidate competition.
Actual contradictions still produce Low. Rules-version freshness invalidates old
assessments without rewriting them, and v2 history remains readable.

A verified-backup, provider-free refresh processed 36 work items with no errors.
Its initial verification failed because it required the entire normalized table
to remain identical. Subsequent read-only comparison against that same backup
established six valid additions, with no modified or deleted normalized rows.
Those acquisitions already existed before the refresh; each addition matched a
local no-save rebuild and verified current input. All protected tables were
unchanged, all old assessments survived, and 16 v3 assessments were appended.
Both existing linked pairs now have current High assessments, remain
already-resolved/non-plausible, and have HR and distance trace comparisons.
The original failed verification report was not overwritten or called successful.
No second mutating refresh was needed. Automated verification: 1,001 passed,
two environment skips; independent code review passed. No real link, decision,
provider acquisition or scheduling change was made by this fix.

## Explicit connection verification and isolated review check

Ordinary `coaching status` remains offline and does not initialize or migrate the
database. `coaching status --verify` performs bounded read-only live checks, with
`--provider strava` or `--provider coros` selecting just one. Results separate local
credential inventory from UTC-stamped success/failure evidence. Strava checks a
one-item activity-list read; COROS verifies bearer-authenticated initialization and
tool discovery, not activity-tool permission or FIT availability. There is no
interactive authorization, browser, activity import or scheduler change. Existing
refresh flows use the shared writer lock; COROS preserves a valid refresh token
when a successful refresh response omits its replacement. Checks are not persisted
as a claim of ongoing connectivity. Mock protocol tests cover rotation, omission,
redaction, selection, locking and unchanged database state. No live check was run
against real providers during implementation.

A separate private simulation copied a consistent real database snapshot and one
verified FIT into an isolated private directory. One current provisional candidate
was confirmed and its receipt replayed only in that copy. Both providers produced
normalized summary and detailed review sections, including explicit disagreements,
FIT interval/lap metrics and Strava sample summaries. This verifies execution on
saved inputs, not the real-world identity of the pair. The original database,
present sidecars, lock and referenced source file were checked byte-for-byte
unchanged; the temporary copy was removed. No real link or decision was applied.

## COROS detail supplement

A subsequent bounded inspection resolved the saved detail format: the two retained
responses were multiline display text, not structured measurement objects. Exact
labels exposed average cadence (spm), average power (W), average stride length (m),
training load, aerobic training effect and anaerobic training effect. The last
three are labeled numeric COROS scores; no physical units or cross-provider
comparability are inferred. These labels were not present in the retained history
responses. FIT cadence/power samples are not assumed equivalent to these summaries.

`coaching coros activity` now includes an optional allowlisted numeric summary
beside the existing retained-response provenance. Parsing supports direct display
text and a single MCP text block, including one JSON-string encoding. Duplicate,
malformed and unsupported fields are omitted; provider prose is never echoed by
this summary. Saved originals are unchanged. This is not normalized detail
acquisition, a match input or a replacement for FIT review. No new provider call
was needed. Current SDK wrapper support is covered synthetically, not claimed as
a fresh live detail observation. Verification: 926 passed, two environment skips;
independent review found only import formatting issues, which were corrected.

## Confirmed-source review and summary timing

`coaching review-activity ACTIVITY_ID` reads an active canonical activity's exact
frozen summary and field provenance alongside current selected evidence from its
explicitly confirmed source links. Complementary end, elapsed, moving and timer
observations remain separately attributed, with conflicts shown rather than
silently replacing canonical values. Moving duration and FIT timer duration are
not interchangeable. Selected input references and missing/unsupported evidence
are explicit. This first slice is summary-level: it does not union samples,
automatically confirm a suggestion, or claim complete combined FIT/stream analysis.
The command uses one read-only transaction and does not initialize or migrate a
store. Historical canonical values and current source observations may differ.

The detailed review extension adds separate `detailed_sources` sections for those
same confirmed links, using only each source's exact current input. Verified FIT
bytes feed the existing interval and lap review: weighted HR, power, cadence and
speed, per-field coverage, and source lap distance/timer/elapsed totals. Legacy and
enhanced speed coverage are shown separately. Strava uses its coherent retained
snapshot to report valid aligned sample min/mean/max for HR, power, elevation and
cadence, plus separately labeled provider-reported elevation gain. These sample
means are unweighted, not workout time averages; validated sampling basis and
resolution are visible. Neither source's results overwrite the other or the frozen
canonical summary, and no sample timelines are combined.

Strava sample screening is a local plausibility policy: HR 25–240 bpm, power
0–3,000 W, cadence 0–220 rpm, with zero power/cadence retained and exclusions
counted. Reported elevation gain outside 0–100,000 m is omitted. These are review
bounds, not medical thresholds or changes to original data, FIT decoding or matching.
Missing/unusable current inputs produce explicit limitations rather than falling
back to historical files. No GPS, raw samples, provider prose or private file paths
are returned. The FIT descriptor reader uses Linux `/proc/self/fd`; ordinary SQLite
read-only connections retain their existing WAL-sidecar behavior. Synthetic tests
cover source selection, file tampering/replacement, field exclusions, laps, sampling
metadata and deterministic output. Verification: 934 passed, two environment skips;
independent review findings were corrected before release. No real links, provider
calls or private-data migrations were needed for this extension.

New Strava queued summary acquisitions project valid positive elapsed seconds and,
when representable, an end derived from UTC start plus elapsed time. This supplies
metadata-only matching without requiring stream traces. The derived end is marked
in acquisition provenance, and the Strava projection version changes without
rewriting old acquisitions. Existing retained summaries are not silently upgraded;
COROS identity-only history does not acquire fabricated timing. These changes do
not alter the matcher's confidence thresholds: sparse evidence remains provisional.

## Schema 9: offline normalized evidence

After an explicit `Store.migrate()`, local code can call
`coaching.evidence_service.build_evidence(store, source_id, strava_snapshot_id=...)`
or supply `coros_fit_acquisition_id` instead. Each invocation builds one exact input,
including a historical snapshot if explicitly selected. No provider requests, background
work, candidate search, eligibility, scoring, or decisions occur. The result carries
local version/source IDs, parser and rules versions, a fingerprint, and limitation
codes. It does not return the private samples or paths.

Evidence rows are append-only, retain same-source references to the exact acquisitions,
and do not replace the originals or create a current-evidence pointer. Rebuilds with
the same inputs and versions are idempotent; a new parser or rules version creates a
new row. The semantic fingerprint hashes normalized anchors, durations, sport/subtype,
state intervals and actual retained time, distance and HR series. It does not hash
acquisition IDs, refresh times, titles, GPS, cadence, or power.

The `normalized-evidence-v4` builder rechecks each Strava metadata fetch's role, source,
anchor, and anchor generation against the streams' original bindings. Fetch IDs may
differ after a refresh if those checks still pass. Strava's [stream models](https://developers.strava.com/swagger/stream.json)
define `time.data` as integer seconds; `series_type` (`time` or `distance`) describes
the sampling basis, not the units. Either explicit basis can supply the time axis.
Normalization and retained replay reject a missing, null, or unknown time basis.
Raw snapshot creation still tolerates an omitted basis for compatibility. The
original metadata is retained unchanged.

Neither the stream models nor the [Get Activity Streams contract](https://developers.strava.com/docs/reference/#api-Streams-getActivityStreams)
promises that separate keys share an index, or that `original_size` equal to returned
length proves there was no resampling. The `normalized-evidence-v5` alignment policy is
a local heuristic applied identically to both sampling bases: both streams must
explicitly use the same recognized basis (`time` or `distance`), come from one verified
keyed response, have equal lengths and report `original_size` equal to returned length.
Resolution must also match (it may be absent on both). Validating these conditions is
not proof of shared sample indexes; this residual uncertainty applies to either basis.
Each auxiliary is checked independently and invalid metadata remains excluded. No gap
is filled. Version 4 remains immutable history; rebuilding under v5 is local and does
not refetch streams. Generic Strava rides or runs without a trainer flag have unknown
subtype; explicit virtual and e-bike sport types retain their subtype.

For a retained streams fetch with a legacy NULL endpoint, run
`coaching evidence reprocess-strava SOURCE_ID [SOURCE_ID ...]` with 1–20 distinct local
Strava source IDs. Schema 14 adds an immutable snapshot derivation referencing the
original fetches. The command rechecks current heads, retained response SHA-256 values,
identity, anchors and the original binding generations; it does not fetch or create a
new acquisition, alter history, or clear provider invalidations. It reports a status and
new or current snapshot ID (if any) for each local source. Derived snapshots queue local
matching work; use `coaching matches drain` to process it. Later summary or detail
refreshes with unchanged anchors can carry the verified endpoint into a new snapshot
without another replay, but only for the exact same retained streams fetch and original
binding generations. The refresh rechecks the retained data and endpoint bounds; it
cannot clear a streams invalidation or revive a binding after an anchor reverts.
Older normalized evidence remains in history; `coaching matches reconcile` can rebuild
existing inputs under v4.

For COROS, the exact acquisition label and sport must agree with the current raw source
and projected sport, bounded retained identity evidence, and legacy conflict checks.
Harmless metadata refreshes do not invalidate the acquisition. The builder verifies the
private FIT snapshot's exact bytes and parses those bytes with strict CRC/error handling.
It uses native session, record, and timer fields, not developer aliases. Compressed
header timestamps in these messages fail the build: the decoder's reconstruction can
be seeded by a developer field and is not accepted as proof of a native clock. FIT
subtypes are sport-specific (for example, treadmill is indoor running, not cycling).
Native e-biking sport or a cycling session with a native e-bike subtype is classified
as cycling/e-bike.
Multiple sessions produce no combined timeline. An invalid clock or distance reset
excludes the affected series; missing evidence is a limitation, not a contradiction.

All offsets are measured from the native UTC start, not the first sample. Coverage uses
the source start-to-end window: an observed edge needs valid endpoints at most 10 seconds
apart; active coverage also requires the whole edge to lie in a known active interval.
Strava moving intervals require agreement between adjacent boolean samples and are not
FIT timer intervals. A valid native timer or moving total must fit between known active
time and the coverage window minus known paused time. Unknown time can contribute any
amount within those bounds. FIT uses the UTC session window, ignores out-of-window
transitions (without carrying their state into the window), and allows 1 ms tolerance
at either bound. Strava uses the elapsed window with no extra tolerance. On conflict,
the builder preserves samples, observed coverage, and source intervals for diagnosis,
but marks the matching state as unknown and reports zero active coverage. Missing edges
are recorded per field, never interpolated. Each build is capped at 16 MB per stored
Strava component and 200,000 points per matching stream;
FIT uses the existing 50 MB file cap plus 250,000 decoded frames and 200,000 messages
per retained message type. Oversize input fails without storing a truncated version.
