# Deterministic review contract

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
may have different valid durations. Original lap dictionaries remain unchanged;
computed per-lap interval summaries are not yet implemented. Recorded FIT power
has unknown measurement method unless separately established; its presence alone
does not prove a power meter. Cadence retains decoder units without inferring
steps from revolutions.

A Strava-stream review preserves raw payloads and metadata (`type`,
`series_type`, `original_size`, resolution). The time series is usable only if
all values are finite, nonnegative, and strictly increasing. Other series are
aligned by index only with compatible metadata and exactly equal lengths. Null,
non-finite, out-of-range, unequal, duplicate, and non-monotonic samples are
counted and named in limitation codes. No missing samples are inferred.

Stream-only analysis is explicitly limited analysis, not original-FIT analysis.
A comparison report accepts only explicit user-confirmed Strava and COROS IDs.
It records acquisition time, coverage, limitations, and parser provenance while
excluding credentials and raw samples; an unavailable FIT is named incomplete.
Sport totals keep explicit run, outdoor ride, virtual ride, e-bike ride, and
unknown classes separate. Records from different sources are only consolidated
after a user-confirmed link; suggestions never silently merge totals.
