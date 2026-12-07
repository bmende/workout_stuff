# Acquisition implementation checkpoint

## Available commands

- `coaching strava-activities --start YYYY-MM-DD --end YYYY-MM-DD --limit 20 --pages 1`
- `coaching strava-activity ACTIVITY_ID`
- `coaching strava-streams ACTIVITY_ID --keys time,distance,heartrate,watts`
- `coaching strava-sync --start YYYY-MM-DD --end YYYY-MM-DD --limit 20 --pages 1`
- `coaching coros-activities --start YYYY-MM-DD --end YYYY-MM-DD --limit 20`
- `coaching coros-select LABEL_ID SPORT_TYPE`
- `coaching coros-detail`
- `coaching coros-laps`

Strava queries return private activity data to stdout; redirect only to protected
storage and do not paste output publicly. Explicit sync persists summaries. Dates
are inclusive; Strava date boundaries are UTC. Windows are bounded to 31 days.
Queries can rotate credentials, so they use the same exclusive writer lock as sync.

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

## Remaining work and known limitations

- FIT acquisition is not wired into the CLI and no live FIT has been requested.
  Downloader hardening has offline coverage but its production transport needs
  additional regression testing/review before live use.
- Scheduled provider jobs are not wired. `sync-run-due` remains inert for enabled
  providers without jobs. No scheduler was enabled or installed.
- The scheduler core persists exponential retry/checkpoint state and serializes
  callbacks; injected-job tests do not prove actual provider acquisition.
- Strava quota headers stop further calls on exhaustion, but 429 Retry-After
  handling remains incomplete. Truncated sync windows do not advance checkpoints.
- Source payload provenance and schema compatibility need continued review before
  claiming the complete original implementation milestone.
- Live verification permission is time-limited and must be renewed before expiry
  or a live task likely to overrun it. Saved credentials alone do not renew consent.

Offline checkpoint: 92 tests passed, two skipped; Ruff passed. This is not a claim
that FIT retrieval, automated acquisition or cross-provider fidelity is complete.
