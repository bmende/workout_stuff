# Complete acquisition and reviewable activity matching

Status: approved after final plan review; implementation in progress.
This is the governing design for this slice, not a claim that these features exist.

## Goal and boundaries

Provider sync acquires activity metadata and available detailed data, preserving
originals and provenance locally. Cross-provider candidates use both metadata and
stored time-series evidence. Only explicit user confirmation creates associations.

This plan supersedes older acceptance obligations for this slice only. Containers,
BeanLab deployment, backup/restore, coaching dashboards/plans, automatic linking,
GPS-route similarity, canonical merges and exhaustive backfill remain out of scope.
No provider writes, scheduler enablement or deployment. Existing raw query commands
retain their documented output contracts, but existing durable writers must adopt
the new invariants.

## 1. Stable identity, acquisitions and matching versions

Separate stable provider activity identity from append-only component acquisitions
and normalized matching-input versions. Preserve raw envelope/content hashes,
acquisition metadata and parser/normalization versions. Summary refresh must not
erase detail. Identical acquisitions and irrelevant title, GPS or power changes
must not reopen rejections when those fields are not matching evidence.

Assessments name exact input fingerprints and rule versions. Association/primary
changes can stale an apply without pretending workout evidence changed. Legacy
source rows migrate as legacy evidence, not proof of detailed acquisition.

Explicit source/acquisition/file relations support multiple activities sharing a
file hash. Preserve COROS label/sport observations; quarantine identity conflicts.
Migrate legacy associations only after identity, metadata and exact bytes verify.
Keep unresolved state/files visible without guessing from time, title or uniqueness.
Stage and validate bytes before committing acquisition, relation and completion;
reconcile orphan promoted bytes after interrupted commits without inventing links.

### Schema 3: explicit legacy COROS FIT verification

`Store.migrate()` upgrades the database only. It neither opens FIT originals nor
verifies old download markers. The Python API
`coaching.legacy_fit.verify_legacy_coros_fit_associations(store, limit=5, cursor=0)`
requires a migrated store and acquires the existing `.writer.lock` in the database's
data directory. Call it without already holding the lock. Each page handles up to
20 marker rows, with at most 50 MB of file bytes hashed per candidate. Pass the
returned `next_cursor` to resume until it is `None`. The cursor and each outcome's
`state_id` are local row IDs, not provider labels. Restart at zero to retry unresolved
rows or after database maintenance that can reassign row IDs, such as `VACUUM`.

Verification checks the saved source identity, retained claims, original metadata,
and the bytes of the owner-only file. It blocks a retained quarantine on the same
source, contradictory claims, and claims for the same label on a different source
row. If an indexed evidence range exceeds 100 records, the candidate stays unresolved
rather than being accepted from a partial scan. Legacy markers contain only a label
and sport pair: they cannot distinguish exact-pair reuse without retained evidence,
and a verified relation does not prove which historical row wrote the marker.

The API does not fetch, parse or infer identity from FIT bytes. A verified relation
is the completion record; it and the immutable FIT acquisition commit together.
Independent sources may reference the same original. Schema guards protect source
identity once an acquisition references it and protect a verified original's digest,
origin, path and byte count. Normal summary refresh and duplicate original imports
still work. SQLite replacement cannot overwrite retained component acquisitions,
and a retained quarantined identity observation blocks verification independently
of the component status. Existing source and original rows at ID `-1` are preserved
and do not block unrelated inserts. An insert that actually assigns ID `-1` to a
source, original, or acquisition is rejected to distinguish it from SQLite's
implicit-ID placeholder. Files, old markers and canonical links are not changed.

Unresolved outcomes return reason codes without raw values, identities or paths.
Missing, blank, or undecodable legacy timestamp text leaves that candidate unresolved
without interrupting the rest of the page. Nonpositive marker row IDs are unsupported
and fail the page. The verifier checks that the database pathname still names the
pinned directory and database before
and after opening SQLite and before commit. A detected swap aborts the active
transaction; earlier candidates may already have committed. These are checks at
transaction boundaries, not an atomic name binding for SQLite or its WAL. Keep the
namespace stable and parent directories trusted during verification. The owner-only
storage and cooperative lock do not protect against an actor who can swap and restore
paths between checks, or against same-user or privileged changes after verification.

### Schema 4: verified live COROS FIT completion

Manual and scheduled retrieval use the same live writer and the existing writer
lock. `live_fit_acquisitions` records the stable source row and label/sport pair,
FIT hash, verification time, parser version, tool, delivery mode, and the hash and
private path of the saved response envelope (which includes the request arguments).
`live_fit_source_file_relations` uses a composite foreign key to bind the exact
source and digest to that acquisition. Both are immutable. Separate sources can
share an original without sharing acquisition provenance. No canonical activity
or link is created. Schema 4 does not modify existing rows or access originals.

Live retrieval checks explicit `labelId` and `sportType` claims in the response
and selected delivery item against the saved request before retrieving the payload.
Malformed or conflicting claims block completion; a supported opaque delivery need
not include identity claims, and FIT bytes are not used to infer COROS identity.
Live retrieval fully parses the bounded payload and verifies the owner-only
content-addressed file against those exact bytes. It never overwrites an existing
file at the digest path. Original metadata, acquisition and relation commit
atomically after verification. A repeat can skip a provider request only when a
live relation, current source identity, and current file size and digest verify.
Legacy markers and legacy-only verification are historical evidence, not live
completion; raw FIT queries still retain a private response and return its reference
without creating a relation. Retained conflicting source evidence blocks live
completion. The local FIT file and database checks assume trusted parent directories
and cooperative writers, not protection against a privileged or same-user actor.

### Schema 5: explicit, bounded COROS FIT crash recovery

Schema 5 adds immutable intents and separate immutable completions; migration does
not backfill intents or read files. Manual and scheduled retrieval both commit an
intent in a separate Store transaction before publishing bytes. An intent records
the selected source row, provider, pair, and source snapshot (saved summary and fetch
time), saved response and request digests, exact FIT size and digest, acquisition time,
and strict validator/parser version. Embedded payloads are decoded from the saved
response. For approved HTTPS delivery, a receipt from the guarded downloader binds
the selected and final URL digests to the bytes hashed as they arrived; the writer
checks the snapshot against that receipt. This is trusted local retrieval evidence,
not a provider signature. Encoded HTTP transfers are not accepted. No SQLite
transaction spans downloading or FIT parsing.

For an already migrated store, call
`coaching.live_fit.recover_fit_intents(store, limit=5, cursor=0)` explicitly, without
holding the writer lock. It acquires the lock itself and never contacts a provider.
Pages handle at most 20 intents, with a cap of 50 MB per FIT and 68 MB per saved
response. Continue with `next_cursor` until it is `None`; start again at zero to
retry unresolved intents. Outcomes contain a local intent ID, status, and optional
reason code, not provider values, URLs, digests, or paths. An `already_complete`
outcome reports a committed completion, not a fresh file integrity check.

Pending intents are rechecked against the saved request and delivery, the current
source snapshot and retained conflicts/quarantine, and an owner-only no-follow FIT
snapshot with the recorded digest, size, and strict full-file parser result. A
missing or damaged file, changed evidence, or unavailable parser leaves the intent
unresolved. Even a byte-identical summary refresh invalidates the pending source
snapshot if it changes `fetched_at`. A parser upgrade that changes the recorded
version also blocks recovery. Run recovery before refreshing summaries or upgrading
the parser; if the snapshot or version no longer matches, use a fresh verified FIT
fetch instead. An original row for another digest that claims the exact destination
path leaves only that intent unresolved (`invalid_original_metadata`). Recovery does
not reconstruct missing files from saved responses or look for temporary stages.
Namespace/database safety failures abort the page;
earlier intents may already have committed. A new retrieval can reuse verified
bytes, but never replaces an existing digest entry. Original metadata, acquisition,
source-file relation and intent completion commit atomically; no canonical link is
created. Bytes without a valid intent are never associated, registered, or deleted
by recovery. `coaching coros recover-fit` and `coaching coros verify-legacy-fit`
expose these separate offline operations; any migration runs after acquiring the
writer lock. `coaching coros fit-orphans` is a bounded, read-only inventory of
unregistered FIT-shaped file entries, not verification or a recovery input.

The writer uses SQLite WAL with `synchronous=FULL` for both commits, syncs response
storage before intent commit, and syncs the FIT and containing directory before
completion. No end-to-end power-loss guarantee is claimed: SQLite, the filesystem,
and the underlying storage must honor those operations. File descriptors stay open
through commit; file, directory and database names are rechecked at transaction
boundaries, not atomically bound to SQLite or its WAL. Keep ancestors trusted and
the namespace stable, and use cooperative writers. These checks do not protect
against an actor who can swap and restore entries between checks or change them
later as the owner or a privileged user.

## 2. One durable acquisition service

Replace rolling-window-only work selection with durable discovery and component
jobs shared by manual commands and scheduled callbacks.

### Components and refresh

Validated Strava discovery atomically stores summary evidence and queues separate
activity-detail and stream jobs. All three components are explicit requirements
where supported; streams are not a substitute for the activity-detail endpoint.
Track each independently, retaining raw responses and immutable prior versions.
Ordinary rediscovery does not refetch complete components.

Request supported analysis streams: time, distance, latlng, altitude, heartrate,
velocity_smooth, cadence, watts and moving. Validate the supported request shape
and key cap rather than silently omitting fields to fit existing limits.

COROS acquisition includes supported history evidence and guarded FIT retrieval.
Supported activity-detail responses are conditional supplements, not an invented
schema requirement. Verified FIT-derived metadata can supply matching fields with
explicit provenance. Identity-only records cannot be time-matched until sufficient
evidence arrives. Unsupported schemas/delivery are blocked, transient failures
retryable, validated absence unavailable, and exhausted attempts distinct from both.
URL delivery remains explicitly approved and fail-closed, never automatic fallback.

Provide explicit bounded refresh of completed components, not merely resetting
failed attempts. Failed refresh retains last-good content and visible refresh state.
If start/elapsed/identity anchors change, old streams are not promoted as coherent
with new metadata without revalidation. Promote a coherent current evidence set;
stale applies only when their inputs or reviewed canonical proposal actually change.

### Discovery and backlog

Consolidate competing Strava sync paths into one contract; compatibility wrappers
must delegate. Persist fixed requested windows and continuation, deduplicate stable
IDs and handle equal timestamps without skipping records. Commit summary and jobs
before advancing progress. Full capped windows are partial, not complete.

Do not assume provider offset pagination is a stable snapshot. Use supported paging
or validated subdivision/overlap; report partial/blocked if equal-start saturation
or provider behavior prevents demonstrated progress. No exhaustive late-edit promise.

Use only verified COROS history shapes/parameters. Without established paging or
exhaustion semantics report possibly truncated/blocked, never invent a cursor.
Narrower reconciliation windows do not by themselves prove completeness.

Jobs survive aging out of discovery windows. Drain due work when discovery is empty
or fails unless provider-wide authentication/cooldown blocks requests. Reserve a
documented portion of each invocation's budget for due-detail work, and provide a
deliberately invoked drain-only mode. Use oldest-due order and stable tie-breaks.
Repeated successful capped discovery must not starve aged jobs.

Persist attempts, due time, interruption, blocked/exhausted reasons and progress.
Explicit reconciliation resets appropriate budgets; regular sync does not. Preserve
successful components across independent failures. Report discovery coverage,
component completion and outstanding work separately: successful invocation does
not mean all data or the requested window is complete.

### Existing mutation paths

Manual COROS FIT fetch and all existing durable discovery/FIT paths delegate to the
same verified acquisition writer, shared cooldown and lock, or are explicitly
retired. Remove state-only completion, including `mark_fit_downloaded` semantics
that can declare success without a verified digest/relation. Never short-circuit
on quarantined legacy downloaded markers. Manual and queued acquisition must be
idempotent and equivalent in provenance and completion behavior.

## 3. Budgets and provider cooldowns

Define documented per-invocation actual-request, monotonic-time, byte, sample,
FIT-record and local candidate-processing caps, including retries/auth refresh.
Persist provider cooldowns for manual and scheduled calls. Save a successful final
quota-consuming response before preventing further requests. Bound writer-lock
holding and avoid multiplied retries. Oversize/budget exhaustion defers work with
a visible reason, never silent truncation followed by completion. Scheduler adapters
remain thin and disabled; no external scheduler is installed.

## 4. Normalized evidence and matching

Strava streams require coherent acquisition batches; split batches need independently
validated time anchors, not equal lengths alone. Preserve UTC source start plus
nonzero elapsed offsets; validate units, metadata/resolution/original size when
provided, moving booleans, cadence sport meaning, invalid samples and distance resets.
FIT inputs preserve native-field provenance, absolute timestamps, timer events and
session boundaries. Do not combine multiple sessions without a verified relationship.

Candidate search includes unlinked/unlinked and unlinked/already-canonical sources.
Outdoor and virtual rides are incompatible by default; unknown subtype is explicit
uncertainty, not silently compatible certainty. Same-canonical assessments may be
shown as already resolved; apply replay is idempotent. Different existing canonical
groups cannot be merged through confirmation. Hard eligibility conflicts cannot be
overridden by a favorable confidence score.

Compare compatible sport, absolute start/end, elapsed versus timer durations,
coverage/pauses/gaps, aligned distance progression and sufficiently covered HR.
No power identity evidence; GPS stored but route similarity deferred. Specify bounded
alignment tolerances, coverage denominators and maximum gaps. Do not freely shift
workouts, zero-rebase elapsed offsets or interpolate across gaps to create agreement.

Assessments retain exact source/input/rules versions, numeric residuals, supporting
evidence, hard contradictions, missing-data uncertainty, coverage and permitted
adjustments. Show high/medium/low heuristic bands, not calibrated probabilities.
Missing evidence is not contradiction; strong contradictions cannot be averaged away.
Multiple plausible candidates are ambiguous. If caps leave competitors unevaluated,
report ambiguity not fully assessed, not a unique high-confidence match. Sparse
summary-only suggestions are provisional and may be knowingly confirmed through
explicit review if no hard eligibility conflict exists.

## 5. Review and guarded application

See the [schema 11 implementation guide](acquisition-progress.md#schema-11-guarded-match-decisions-and-canonical-lifecycle)
for the implemented commands, token behavior, and lifecycle policy.

Commands: `matches list`, `matches show ID`, `matches confirm ID`, `matches reject ID`.
Confirmation previews exact proposed canonical values, primary, source associations
and conflicts. Explicit apply is bound to the previewed assessment/proposal.

Replace/remove reassignment-capable `Store.confirm_link`; do not wrap it while leaving
a bypass. Confirmation, rejection, unlink and canonical changes use guarded shared-lock
transactions. Atomically compare evidence, current associations and canonical proposal;
create/attach in the same transaction. Same-target replay is idempotent; reassignment
and joining two canonicals are rejected. Persist decision history.

Rejection survives identical/irrelevant refreshes. Meaningful evidence change can
reopen a clearly labeled reassessment. Rules-only reassessment keeps the prior
rejection visible and does not silently reactivate a rejected suggestion. Sync
updates assessments but never confirms them. Acquisition, assessment and application
remain separate so a future explicitly approved automatic policy can reuse safeguards;
no automatic confirmation behavior exists in this version.

## 6. Canonical lifecycle and totals

Propose primary using documented availability/quality rules and deterministic ties;
allow explicit override. Record per-field provenance and keep unknowns unknown.
Attaching sources freezes existing primary/values. Changes require separate preview
and explicit apply, not an attachment side effect.

Unlink is preview-first and explicit. Non-primary removal preserves canonical values.
Primary removal requires a replacement and preview of resulting values, or deactivation
when no sources remain. Last-source removal from a match-created canonical makes it
inactive, excluded from totals, without deleting evidence/history. Legitimate standalone
canonicals retain their existing counting status. Never delete provider records/files
as a linking side effect.

Count active canonical activities once, with separate run/outdoor/virtual/e-bike/unknown
classes. Report unknown-distance counts, not implied measured zero. Unlinked/unresolved
records remain visible separately; totals describe reconciled, not exhaustive history.

## 7. Safe output

New sync/status/match/evidence/decision/error paths allowlist local IDs, safe aggregates,
residuals, confidence, limitations and versions. Never default to provider prose,
names/descriptions, raw samples/routes, credentials, URLs or private paths. Escape
terminal controls. Preserve intentionally raw query interfaces separately.

## Acceptance criteria and executable test mapping

- L1 Identity/version migration: `test_acquisition_migrates_legacy_evidence`,
  `test_acquisition_migrates_shared_fit_without_inference`.
- L2 Files/crash recovery: `test_source_file_relation_rejects_missing_or_tampered_fit`,
  `test_acquisition_recovers_orphan_bytes`,
  `test_manual_and_queued_fit_share_verified_completion` (stale marker, repeated bytes).
- L3 Discovery: `test_sync_resumes_truncated_window_with_equal_starts`,
  `test_unprovable_discovery_progress_remains_partial`
  (`tests/test_strava_queue_discovery.py`).
- L4 Backlog/fairness: `test_aged_jobs_drain_before_and_after_empty_or_failed_discovery`,
  `test_reserve_and_unused_discovery_budget_go_to_aged_jobs`
  (`tests/test_strava_queue_discovery.py`). Authentication and provider cooldowns
  intentionally stop acquisition; discovery failure does not imply bypassing those stops.
- L5 Components/refresh/budgets: `test_strava_sync_persists_summary_detail_and_nine_streams`,
  `test_independent_failure_nine_keys_and_unchanged_rerun`,
  `test_refresh_preserves_last_good_versions_and_invalidates_changed_anchor`,
  `test_last_quota_response_is_saved_then_cooldown_blocks_resume`,
  `test_acquisition_distinguishes_blocked_unavailable_and_exhausted`,
  `test_remaining_sample_budget_defers_job_until_fresh_run`.
- L6 Alignment: `test_alignment_excludes_pauses_and_mismatched_series_and_preserves_offset`
  (`tests/test_match_suggestions.py`), stream metadata/reset tests in
  `tests/test_normalized_strava_evidence.py`, and
  `test_multiple_sessions_do_not_form_a_single_timeline`
  (`tests/test_normalized_fit_evidence.py`).
- L7 Evidence/eligibility: `test_detailed_evidence_distinguishes_similar_summaries`,
  `test_missing_evidence_is_not_contradiction`,
  `test_multiple_strong_candidates_remain_ambiguous`,
  `test_candidate_cap_reports_unassessed_competitors`,
  `test_outdoor_virtual_and_unknown_subtypes_have_explicit_eligibility`.
- L8 Decisions: `test_identical_or_irrelevant_refresh_keeps_rejection`,
  `test_meaningful_evidence_change_reassesses_rejection`,
  `test_rules_only_reassessment_preserves_visible_rejection`.
- L9 Guarded apply: `test_confirm_apply_rejects_stale_preview`,
  `test_two_writers_cannot_reassign_source`,
  `test_confirm_failure_rolls_back_canonical_creation`,
  `test_cli_preview_does_not_mutate_and_apply_cannot_join_canonicals`,
  `test_linked_to_unlinked_attachment_preserves_primary_and_values`.
- L10 Lifecycle: `test_last_unlink_preserves_history_not_totals`,
  `test_primary_unlink_requires_explicit_replacement`,
  `test_linked_sources_count_once_with_unknown_distance_reported`,
  `test_standalone_canonical_keeps_counting_status`.
- L11 Output: `test_limits_malformed_input_and_match_cli_redacts_private_output`,
  `test_match_cli_escapes_terminal_controls`,
  `test_sync_status_errors_redact_malformed_sensitive_provider_data`,
  existing explicitly raw query compatibility tests.

Use focused evidence tests, temporary legacy/current databases, controlled clocks,
injected provider transports, real synthetic FITs and competing writer processes.
CLI scenarios cover preview/apply and stdout/stderr privacy; component integration
must exercise actual sync entry points and transport, not only mocked job wrappers.

## Delivery and verification

1. Stable storage/versioning and conservative migration.
2. Resumable discovery and detailed acquisition, including explicit refresh.
3. Normalized evidence and explainable assessment.
4. Review decisions, canonical lifecycle and totals.

Each phase has tests and a reviewable commit. Run full offline non-container suite,
Ruff, whitespace and actual staged privacy checks. Independent implementation review
must precede completion; fix or explicitly rebut findings and repeat after critical/high
findings. Update README, metrics and acquisition docs. Container/backup/live acceptance
from the old milestone is not a prerequisite for this slice.

Live validation is supplemental, bounded and read-only; authorization currently ends
2026-12-10 at 04:00 UTC. Request renewal before expiry or work likely to overrun it.
No private identifiers or samples belong in committed tests or documentation.

Before implementation, resolve final plan-review findings and obtain approval of
any substantive scope/product changes. No implementation is authorized by this file.
