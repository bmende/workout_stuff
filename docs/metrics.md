# Deterministic review contract

All normalized storage uses metres, seconds, and UTC timestamps. Rendered dates
use the configured display timezone. Raw payloads and FIT bytes are retained
separately from normalized data, with source identity, acquisition time, and
parser version.

A FIT review iterates every decoded record. It reports total records and,
for each field, valid/missing/invalid counts. Heart rate `255` is invalid, not
a physiological observation. Time gaps and pauses are reported; metrics do not
silently interpolate gaps.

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
