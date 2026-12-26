# Deterministic review contract

## Weekly review

Monday boundaries are calculated separately in the configured timezone and converted
 to UTC, so weeks crossing daylight saving transitions may not be 168 hours. A
 workout belongs to the half-open interval containing its start. Active canonicals
 contribute frozen sport and distance; duration fields are current observations from
 the confirmed primary only, and are excluded if its current start cannot be reliably
 assigned to that same week. Elapsed, moving and timer values are never substituted.

Known sums show both contributors and missing workouts. An empty bucket has zero
 exposure; a nonempty bucket with no valid values is unavailable. Deltas compare
 canonical buckets only, and require complete metric coverage on both sides of two
 completed weeks. Single-provider and combined totals describe the saved library;
 nearby or unplaceable potential counterparts can make those totals incomplete.
 The scan is limited to 50,000 canonical and 50,000 source rows, 2,000 selected
 source observations and 64 MiB of selected payloads, 512 dated unlinked sources
 and 512 match pairs. A capped match count does not override the canonical subtotal.

All normalized storage uses metres, seconds, and UTC timestamps. Rendered dates
use the configured display timezone. Raw payloads and FIT bytes are retained
separately from normalized data, with source identity, acquisition time, and
parser version.

A FIT review iterates every decoded record. It reports total records and,
for each field, valid/missing/invalid counts. Heart rate `255` is invalid, not
a physiological observation. Time gaps and pauses are reported; metrics do not
silently interpolate gaps.

### FIT observed-interval summaries

`metrics.observed_intervals` reports time-weighted heart rate (bpm), speed (m/s),
cadence (rpm), and recorded power (W), each with valid duration and a nullable
weighted mean. Only adjacent original records with timezone-aware timestamps and
positive spacing of at most 10 seconds contribute. The valid left sample is held
constant over the eligible interval: no interpolation, last-sample extension,
missing-timestamp bridging, or gap filling. After clock reversal, a pair is excluded
whole if its left timestamp precedes the greatest valid timestamp already seen;
this deliberately discards even a recovery pair's new tail to prevent double counting.
Excluded recovery-pair seconds are full pair lengths, not unique elapsed time.
Valid native enhanced speed takes precedence over valid native legacy speed, then
valid compressed speed components; invalid native values do not suppress valid
compressed fallback. Enhanced-speed field coverage remains separate. Numeric
booleans, non-finite values, reserved sentinels and
out-of-profile-range values are excluded. Profile ranges are encoding bounds,
not claims of physiological plausibility.

Decoded main-timer start, stop, stop-all, stop-disable and stop-disable-all events
clip intervals to known active portions. Equal-time events retain input order.
Before the first known boundary,
or with ambiguous timer state, durations are excluded. An unplaced potential timer
boundary makes timer state unknown conservatively. With no timer events, eligible
intervals are assumed active and provenance explicitly records that assumption;
paused duration is null, not zero. Pauses inside long record gaps are not estimated.

Observed eligible seconds, known paused portions, excluded gaps, clock-reversal
magnitudes, bounded missing-timestamp spans and unknown-timer seconds are reported
separately. These are not whole-workout elapsed, moving or active time. Field means
may have different valid durations. Original lap dictionaries remain unchanged.
Computed `metrics.lap_summaries` use native FIT fields only: same-named developer
fields cannot redefine their units or boundary calculations. Laps retain message
order and a stable one-based ordinal. A valid native start/end defines a half-open
window; only an absent native end permits fallback to start plus valid positive
native elapsed time. Timer time is never a wall-clock boundary substitute. Invalid
or overlapping windows are unavailable, including every participant in an overlap.
Intervals are clipped only after the whole-record gap, timestamp and clock-recovery
checks; a boundary does not change the held sample or timer rules. Per-lap means
include valid duration and nullable values; source distance/elapsed/timer totals
retain explicit SI units. Pace is explicitly not computed in this slice. Raw JSON
laps may still contain developer fields for compatibility; computed summaries do
not interpret those fields as native measurements. Recorded FIT power
has unknown measurement method unless separately established; its presence alone
does not prove a power meter. Cadence retains decoder units without inferring
steps from revolutions.

A Strava-stream review preserves raw payloads and metadata (`type`,
`series_type`, `original_size`, resolution). The time series is usable only if
all values are finite, nonnegative, and strictly increasing. Other series are
paired by index only with compatible metadata and exactly equal lengths in the
stream review. This is a local heuristic, not a Strava alignment guarantee. The
normalized matching path uses a separate, stricter local policy
(`normalized-evidence-v5`). `time.data` represents integer seconds for either
basis and must be strictly increasing and within the activity's elapsed time.
An auxiliary stream is paired with those offsets only when both streams come
from the same verified keyed response, have valid metadata and equal lengths,
explicitly agree on `series_type` (`time` or `distance`), and each reports
`original_size` equal to its returned length. Resolutions must match, or both
must be absent. This excludes pairs with metadata indicating downsampling, but
Strava does not document a shared positional index; matching metadata cannot
prove index correspondence or rule out resampling. Invalid auxiliary samples
remain missing, and a rejected stream does not invalidate other streams that
pass the checks. Neither path fills missing samples or bridges unknown gaps.

The durable Strava queue retains detail and keyed stream evidence separately.
It records missing or empty requested streams and does not promote responses into
current matching inputs. A completed queue job does not certify time alignment,
coverage, or coherence with a particular summary or detail version.

Stream-only analysis is explicitly limited analysis, not original-FIT analysis.
A comparison report accepts only explicit user-confirmed Strava and COROS IDs.
It records acquisition time, coverage, limitations, and parser provenance while
excluding credentials and raw samples; an unavailable FIT is named incomplete.

## Local match assessments

`local-match-v2` can suggest High when both sources have trustworthy UTC bounds
from validated detailed inputs and each of the start and end differences is at
most 20 seconds, with no veto and no competing candidates or incomplete search.
A Strava end derived from start plus elapsed time is part of that one timing
check, not independent supporting evidence. Summary projections are not treated
as trusted bounds. A close start with two available ends that do not pass the
High timing check can suggest Medium; missing bounds or a start difference over
20 seconds leave Low. Search ambiguity or caps reduce High to Medium. These
bands are review heuristics, not probabilities or automatic link decisions.

Known incompatible sports or subtypes, incompatible canonical links, and material
comparable discrepancies veto a match. Known sport or subtype disagreements
between the retained Strava summary and detail also veto a match. Metadata
uses signed candidate-minus-source differences for display, and absolute
differences for vetoes:
more than 90 seconds in start, 120 seconds in end, the larger of 120 seconds or
15% in elapsed time, or the larger of 300 m or 20% in total distance. Percentages
use the larger reading. Like-for-like timer or moving totals use the larger of
120 seconds or 25%; FIT timer and Strava moving time are not like-for-like.
Missing subtype, GPS, or trace evidence is not a contradiction and does not cap
High. GPS is not compared by these rules.

Distance progression (m/s) and heart rate (bpm) are compared in full UTC-aligned
10-second windows within a continuous valid run on each source. Windows cannot
bridge missing samples, gaps over 10 seconds, or recorded state transitions;
paused and unknown edges are excluded. Sample endpoints must be within 2 seconds
of each UTC boundary and within 2 seconds across sources. If a provider's
aggregate timer or moving total conflicts with its retained states, the pair's
trace basis is **unverified recorded state (identity only)**: the conflicted side
uses retained timer-running or moving intervals without changing its normalized
active-training state or review metrics. Otherwise both use verified active state.

Each channel reports its basis, whether a comparison ran, status, compared
seconds, coverage, median and 75th-percentile absolute residuals, and exclusion
counts. Coverage divides compared seconds by the larger elapsed window less that
source's paused intervals on the comparison basis (unknown time stays in the
baseline). A trace veto requires at least 60 compared seconds and 50% coverage:
median at least 1.5 m/s or 18 bpm, or 75th percentile at least 3 m/s or 36 bpm,
respectively. Below that coverage, residuals are descriptive only. No compared
windows means no residual (`null`), not a measured zero. Historical assessments
remain unchanged; reassess to apply the new rules.

## Sport totals

Sport totals count each active canonical once, keeping run, outdoor ride, virtual
ride, e-bike ride, and unknown classes separate. `distance_m` sums known distances
only, and is `null` if the class has no measured distances. `unknown_distance_count`
counts activities excluded from that sum; a measured zero is not unknown. A
match-created canonical stops counting when its last source is removed; standalone
and legacy canonicals retain their counting status. Unresolved source records remain
in the source inventory and are not extra canonical activities: totals describe
reconciled history, not everything recorded by the providers.
