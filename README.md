# Running Coach

A **private, single-user, local-first** command-line foundation for importing
and reviewing activity data. It is deliberately read-only with respect to
Strava and COROS. It stores raw provider responses and original activity files
in a private local data directory, then produces reproducible, deterministic
reviews. This initial milestone does not run a web service, write to providers,
or deploy to BeanLab.

> Personal coaching notes and handoff materials are private. Keep them out of
> fixtures, logs, issues, and commits.

## Local setup

Requires Python 3.11+. Create a virtual environment and install the package:

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
coaching --data-dir ~/.local/share/running-coach init
pytest
```

`COACHING_DATA_DIR` selects the private data directory (default
`~/.local/share/running-coach`); it and subdirectories are owner-only. SQLite,
raw payloads/FIT files, reports, and durable rotating token state live there.
The local CLI is a **single writer**: do not run sync/import commands concurrently.
Back up the entire private data directory—including SQLite, `raw/`, and
`tokens/`—and test restoration. A local disk or Kubernetes local-path volume
is not a backup.

`America/New_York` is the display timezone by default. Stored timestamps are
UTC and values use SI units internally.

## Safety and Git hygiene

Before every commit run:

```bash
python -m coaching.check_private_artifacts
```

The equivalent CLI command is `coaching check-private-artifacts`. It rejects
candidate Git paths for the private handoff, raw activity files,
databases, exports, credentials, and tokens. It checks Git's candidate path
list, including forced-added ignored files. It prints paths only. A non-Git
directory is reported as a failure because no tracking check is possible.

Secrets belong in environment variables or an owner-only file outside the
repository. Refresh-token rotation requires writable durable storage; a
read-only mounted Kubernetes Secret cannot serve as the token database.

## Configuration and provider authorization

Non-secret preferences can be stored in `~/.config/running-coach/config.toml`;
start from [`config.example.toml`](config.example.toml). Put the Strava client
secret only in `~/.config/running-coach/secrets.toml`, set its permission to
`0600`, and keep it outside the repository:

```toml
# ~/.config/running-coach/config.toml
[strava]
client_id = "your Strava application client ID"

# ~/.config/running-coach/secrets.toml (chmod 600)
[strava]
client_secret = "your Strava application client secret"
```

`STRAVA_CLIENT_ID` and `STRAVA_CLIENT_SECRET` environment variables override
those files. `COACHING_CONFIG_PATH` and `COACHING_SECRETS_PATH` select alternate
paths. OAuth access and refresh tokens are application-managed in the private,
writable data directory; never add them to either config file.

Register a localhost or `127.0.0.1` callback domain in the Strava application,
then explicitly start the browser-consent flow. On first use, the setup wizard
can safely prompt for the application credentials (the secret input is hidden):

```bash
coaching strava authorize --configure
# Prints the URL rather than asking the desktop browser to open it:
coaching strava authorize --configure --print-url
```

`--configure` reviews existing credentials before authorization: it shows the
client ID and asks whether to keep it, then confirms whether to keep the saved
secret without displaying it. Enter accepts the default of keeping each value;
answer no to enter a replacement. Missing values are prompted for directly.
The selected values are saved and used for that authorization attempt; later
commands retain normal environment-over-file precedence.
After initial setup, use `coaching strava authorize` without `--configure`.

The command requests only `read` and `activity:read_all`; it validates a
single-use callback state and granted scopes, then atomically stores the returned
tokens. Do not enter a Strava or COROS account password in this application.

COROS uses OAuth through its documented MCP endpoint
(`https://mcp.coros.com/mcp`); authorization and token endpoints must come from
provider metadata, not guessed URL paths. Install the optional SDK with
`python -m pip install -e '.[coros]'`. This integration pins the MIT-licensed
Python `mcp` SDK to **1.30.0**, verified against its
[release metadata](https://pypi.org/project/mcp/1.30.0/) and
[release-tagged OAuth implementation](https://github.com/modelcontextprotocol/python-sdk/blob/v1.30.0/src/mcp/client/auth/oauth2.py).

Authorize and discover schemas explicitly:

```bash
coaching coros authorize             # opens browser consent; does not fetch activities
coaching coros authorize --print-url # prints consent URL instead
coaching coros tools                 # stored authorization only; never opens a browser
```

Tokens, registration information and full tool schemas remain in the private data
directory. Terminal output contains a reduced tool inventory. `coros-connect`
remains offline guidance. The global endpoint may select a documented regional
resource through its OAuth metadata; the app re-discovers metadata at that endpoint.
You can also select a documented region with `--endpoint`. Arbitrary endpoints
and HTTP redirects are not accepted.
The `coros_allowed_hosts` setting does not expand this endpoint allowlist.

**Live authentication checkpoint:** user-run verification succeeded for Strava
with `read` and `activity:read_all`, and for COROS authorization plus a subsequent
`coros tools` connection using stored credentials at the US regional endpoint.
Bounded activity queries, run FIT retrieval and user-confirmed Wahoo-synced ride
FIT retrieval subsequently succeeded. Token refresh after expiry remains unverified live.
COROS browser authorization has a five-minute deadline. Provider requirements may
vary; unsupported metadata fails closed rather than guessing.
The adapter accepts an unambiguous advertised `read`, `mcp:read`, `mcp` or
`mcp.tools` scope and COROS-hosted OAuth metadata. Public COROS metadata advertises
`mcp.tools`; this is an MCP access grant, not a provider-enforced read-only scope.
The application restricts tool invocation to its allowlisted read/acquisition operations.
It does not support arbitrary
third-party identity providers. Automated tests use synthetic credentials and
injected transports; they do not access live accounts. Bounded live history and
detail/stream queries have subsequently succeeded. A private comparison of explicitly
confirmed run and Wahoo-synced ride pairs verified aggregate coverage and timing;
it did not establish per-sample equality, GPS equivalence, or original-device-byte
identity. See [acquisition progress](docs/acquisition-progress.md) for verified
behavior and remaining limitations.

Power provenance matters: treat power without a confirmed meter as estimated,
not measured. For this user's current equipment, outdoor rides have no power
meter; trainer-based virtual rides can have measured trainer power. Missing outdoor
ride power is expected, not an acquisition defect. Preserve source/device metadata
and flag conflicts; do not classify every ride's power as measured or use estimates
as ground truth for power-based metrics. This is an analysis policy, not a claim
that automated equipment-aware classification is implemented.

## Provider status

`coaching status` is offline. Strava reports `application_configured` (both client
ID and secret supplied). Both providers report `stored_authorization` as `present`,
`absent` or `unreadable`. COROS checks its own MCP credential store; registration
without a token does not count. Presence does not establish expiry, refreshability,
scopes or provider acceptance.

```bash
coaching status --verify
coaching status --verify --provider strava
coaching status --verify --provider coros
```

Verification contacts both providers unless you select one. A selected provider gets
an additional `live_connection` object with `status` (`success` or `failure`), a
fixed `reason`, and a UTC `checked_at` timestamp. Exit status is 1 if any selected
check fails, including when it cannot run because credentials are missing or the
writer lock is unavailable. Unselected providers report local inventory only.

- Strava `activity_list_read` means the API returned a valid one-item activity page
  or an empty page. It does not establish access to private activities or streams.
- COROS `authenticated_tools_list` means bearer-authenticated MCP initialization and
  tool listing succeeded. No tool is called; activity access is not verified.

Checks never open a consent browser, import data, cache tool schemas, or change
sync settings. They can refresh expired tokens and save rotated credentials under
the shared writer lock. Results are not persisted and do not include provider
payloads, identifiers, token values, or raw errors. Use `coaching sync status` to
see scheduling state separately.

## Local activity inventory

```bash
coaching activities list --limit 20 --offset 0
coaching sources list --json
coaching files list
```

These bounded local inventories keep canonical activities, provider source records,
and original files separate. Source associations use only explicit confirmed links;
missing metrics stay missing. Local IDs and file SHA-256 hashes identify records
without printing raw payloads, provider identifiers or storage paths. Use a file
hash with `coaching review-fit SHA256 --text` for a readable analysis summary;
omit `--text` for the existing detailed JSON output. Text review reports per-field
valid durations, weighted means, timer assumptions, limitations and lap availability,
not raw samples or routes. It does not label recorded power as measured without
separate evidence. Text timestamps use the configured display
timezone; JSON retains stored UTC timestamps and SI units. Limits are 1–100;
offsets are nonnegative. Pagination reflects the current database, not a fixed
snapshot. These commands perform no provider calls, but normal local initialization
and migrations may write files. Displayed workout metadata is still private.

FIT import and acquisition try strict `fitdecode` first. For the known one-byte
`uint32` Event `data` declaration only, the app can validate a single original
with the pinned Garmin FIT SDK after independently checking its complete structure
and CRCs. The review labels this as compatibility, reports affected message counts,
and excludes the malformed fields, their derived values (including `timer_trigger`),
and developer measurements. Independently verified native timer timestamps and
start/stop actions remain usable. The original bytes are never repaired. Unknown
or ambiguous structures, compressed timestamps on this path, and any SDK decode
error are rejected, even if the SDK returned some messages. The compatibility
path also caps decoded field and developer lookup work before running the SDK.
Relative and invalid timestamps do not become UTC anchors. Local evidence builds
require the recorded acquisition parser and list the parser and limitations
without printing raw samples.

## Local match suggestions

Run `coaching init` to migrate an existing store, then use local source and assessment IDs:

```sh
coaching matches assess SOURCE_ID
coaching matches list --source SOURCE_ID
coaching matches show ASSESSMENT_ID
```

`list` and `show` display readable tables by default; use `--json` for scripts.
`--text` remains an alias for the default and cannot be combined with `--json`.
`assess` continues to return JSON. `list` shows each pair's local source IDs,
providers, start and end times, measurement differences, confidence, and decision.
`show` compares start, end, elapsed time, distance, and sport side by side and
explains agreements, evidence gaps, and hard contradictions. Times use
`America/New_York` by default (change `[display] timezone` or `COACHING_TIMEZONE`)
and include the date and UTC offset, including across daylight-saving transitions.
Both tables show measurements from the assessment's saved evidence. An end marked
`(derived)` comes from recorded start and elapsed time; the tables do not fill in
missing ends. Optional titles come from the current retained, identity-checked Strava
summary, so a title may change even in history. Titles are bounded, omitted when
unsafe, and do not affect matching or confirmation tokens. COROS titles are not shown.
Differences are candidate minus source; an unavailable comparison is not a
contradiction. The current `list` hides pairs whose sources are already linked to the
same canonical activity; use `list --include-resolved` to include them. This uses
current links, even if the saved assessment is stale. `list --history` shows all
immutable assessments instead of current pair assessments, regardless of
`--include-resolved`. Neither view refreshes evidence or creates links.
Summary-only results are provisional. To normalize a retained input offline, see
`coaching evidence buildlocal --help`.

```sh
coaching matches confirm                                  # review pairs oldest first
coaching matches confirm ASSESSMENT_ID                    # preview, then ask in a terminal
coaching matches confirm ASSESSMENT_ID --preview          # preview only, even in a terminal
coaching matches confirm ASSESSMENT_ID --json             # scriptable preview with token
coaching matches confirm ASSESSMENT_ID --apply PREVIEW_TOKEN --json
coaching matches reject ASSESSMENT_ID                     # preview only
coaching matches unlink SOURCE_ID --replacement SOURCE_ID # only when replacing the primary
coaching matches primary ACTIVITY_ID --source SOURCE_ID   # explicitly change the primary
```

Without an assessment ID, `confirm` opens an interactive table queue. It reviews
published pairs oldest first by the earlier available activity start, puts pairs
with no known start last, and breaks ties by the two local source IDs. It excludes
resolved pairs, pairs linked to different canonical activities, and pairs rejected
for the same evidence. Hard conflicts can be rejected but not confirmed.

Choose **Confirm** (`c`) or **Reject** (`r`) to explicitly record that decision for
one pair. **Details** (`d`) expands the same preview. **Skip** (`s`) makes no change;
the pair can return next time. **Quit** (`q`), Enter, end-of-input, or Ctrl+C ends the
session without deciding the pair on screen. Earlier decisions stay saved. If the
pair, proposal, or matching candidate pool changes while you decide, an attempt to
apply a stale preview stops the queue without applying that choice. Reopen the queue
for a fresh review.

At startup and between pairs, the queue finishes pending local matching work before
choosing the oldest remaining pair. Confirming a pair can change other proposals, so
those proposals are rebuilt from current local inputs before review continues. Pairs
already decided or skipped in the session are not shown again, even if rebuilt. This
work does not contact providers or make decisions for you. The automatic refresh is
limited to 80 work steps and a six-second cumulative window for starting steps (a
step in progress can finish; time at the prompt does not count). If work remains,
run `coaching matches drain` until it reports `more: false`, then reopen the queue.

The queue requires terminal input and output and does not accept `--json`. Use an
assessment ID with `--apply`, `--primary`, or `--preview`. The queue scans at most
512 published pair rows (including withdrawn or stale rows) and refuses to start if
it cannot establish the chronological order within that budget. In that case, use
`coaching matches list` and review individual assessment IDs.

### Review a training week

```bash
coaching review-week
coaching review-week --week 2024-12-30 --json
coaching review-activity 42
```

The default is the last completed Monday–Sunday week in your configured timezone.
Choose a Monday explicitly to inspect its prior week or the current partial week;
the latter has no deltas. Canonical totals count each active activity once by its
frozen start, sport and distance. Elapsed, moving and timer seconds are independent
current observations from its primary confirmed source. Missing is not zero.

The report shows a separate single-provider subtotal and combined counted training.
Possible matches and sources without enough timing evidence are excluded from those
totals and make them incomplete. A counterpart missing from the saved library may
still arrive. Only canonical totals receive deltas, and only for metrics with full
coverage in both weeks. Local activity IDs open `review-activity`; unlinked source IDs
do not. The command opens an existing migrated store read-only; SQLite can still
require accessible WAL sidecars. It does not fetch or refresh matching.

Fabricated walkthrough: select `2024-12-30`, find a 5.60 km run under canonical
workouts, and follow its displayed activity ID. A standalone run can show a valid
frozen distance and unavailable duration (`no confirmed primary`). A Strava-only
ride can appear in the separate counted subtotal; a nearby COROS candidate instead
moves it to the unlinked review section. Select the preceding Monday to inspect its
full list and reconcile the canonical comparison. Try the same locally with your
last completed week and one neighboring week; do not share private workout details.
Operator feedback is pending.

### Opt-in automatic linking

```bash
coaching matches auto-link                         # show per-store status
coaching matches auto-link --dry-run --json        # optional, read-only snapshot
coaching matches auto-link --enable                # authorizes linking now and on qualifying syncs
coaching matches auto-link --disable               # stops future automatic links
coaching matches auto-undo 42                      # preview a fabricated decision ID
coaching matches auto-undo 42 --apply PREVIEW_TOKEN
```

Automatic linking starts off. `--enable` processes retained evidence offline and authorizes
future qualifying syncs, including an already configured scheduled caller. It does not start
or configure a caller. Keep any existing caller paused until recovery is verified if you do
not want unattended linking. The optional dry run is a snapshot, not consent to an exact
future set of pairs.

Policy v1 only creates a new canonical for two unlinked sources with a current, unique High
assessment and independently corroborating heart-rate variation or distance progression.
Unknown timing on another local source can block uniqueness. Prior rejection, manual unlink
or automatic undo can veto a link. Holds do not change manual review. Each automatic apply
has a normal confirmation receipt with immutable policy, corroboration and primary-source
metadata. Undo reverses an unchanged automatic create atomically and suppresses that pair
for future automation; it does not prevent manual confirmation. Disabling does not undo links.

An invocation can apply at most 10 links and admit at most 80 reconciliation or matching
steps in a shared six-second admission window; work already started can finish. Repeat
`--enable` to resume offline. Use `coaching matches work` to inspect holds. A qualifying
sync must observe a Strava short page and successful attempted component operations in the
same invocation. A partial result or attempted COROS discovery holds automation; a short
page is not proof of exhaustive provider coverage.

With an assessment ID, the confirmation preview shows whether it would create or
attach to a canonical activity and shows the resulting primary and saved values. With
terminal input and output, `confirm` asks whether to apply the preview. Only `y` or `yes` applies it;
pressing Enter leaves the match unchanged. No manual token is needed, and a preview
that becomes stale while you decide is rejected. `--text` is an alias for the
default table output.

Without terminal input or output, or with `--json` or `--preview`, `confirm`
only shows the preview and its token unless you explicitly pass `--apply`. To apply
from a script, use the preview token with the same ID and options; `--apply` never
prompts and cannot be combined with `--preview`. `confirm` accepts `--primary SOURCE_ID`
only for a new canonical activity; attachments never change existing values.
`reject`, `unlink`, and `primary` still require `--apply PREVIEW_TOKEN` to write.
`unlink` needs no replacement when removing a non-primary or the last source. See the
[decision and lifecycle guide](docs/acquisition-progress.md#schema-11-guarded-match-decisions-and-canonical-lifecycle)
for stale previews, rejection history, and totals.

## Review a canonical activity

```sh
coaching review-activity ACTIVITY_ID
```

Use the local canonical activity ID in an existing, migrated store. Tables are the
default; use `--json` for JSON or `--text` as an explicit table alias. The tables
present the frozen summary, primary source, individual source observations and detailed
metrics. Both views keep
saved values and per-field provenance separate from linked-source observations
and show each source's selected local evidence and any
comparable disagreements without changing the canonical summary. Strava moving time,
COROS FIT timer time, and projected timer values of unverified meaning are not
interchangeable. Missing values are not filled in. Standalone activities can have no
primary or linked sources; inactive activities are not reviewable.

The report can change as selected local evidence changes. It does not merge samples,
fetch data, load provider credentials, normalize evidence, or change any links.

### Detailed metrics by linked source

`detailed_sources` is separate from the saved summary and its conflict reports. Each
entry names a confirmed local source and its exact current FIT acquisition or Strava
snapshot. A missing, blocked, or unverifiable input is reported with a reason code;
the review does not fall back to an older input.

- **COROS FIT:** interval-weighted heart rate, power, cadence, and speed, with valid
  seconds, record coverage, and timer assumptions. Speed prefers valid enhanced speed
  over legacy speed; record coverage reports the two fields separately. FIT laps show
  recorded distance and duration separately from interval metrics within usable lap windows.
- **Strava:** min, mean, and max for valid heart-rate, power, elevation, and cadence
  samples from streams with compatible metadata and a usable time stream. Time coverage
  identifies the sampling basis (`time` or `distance`) and resolution when provided.
  Matching sample counts, basis, and resolution do not prove that individual samples
  align. These are unweighted sample statistics, not time-weighted or moving-time metrics.
  The review excludes readings outside 25–240 bpm, 0–3,000 W, 0–220 rpm, and
  −12,000 to 100,000 m of absolute elevation. These are broad plausibility limits,
  not training zones. Zero power and cadence are valid. Provider-reported elevation
  gain is shown separately if it is between 0 and 100,000 m for the activity; it is not
  calculated from the elevation samples. Strava laps are not reviewed.

The report keeps distinct methods and disagreements visible rather than merging the
sources or filling gaps from another source. It does not print sample arrays, GPS,
provider text, or retained file paths. Review uses the existing read-only SQLite
connection; SQLite may use WAL sidecars, but the command does not write application
records or retained files.

## Current commands

```bash
coaching init
coaching status
coaching import-fit /private/path/activity.fit
coaching review-fit SHA256
coaching totals
coaching strava authorize
coaching strava activities                        # latest 10
coaching strava activities --start 2025-01-01 --limit 5
coaching strava activities --end 2025-03-31 --limit 5
coaching strava activities --start 2025-01-01 --end 2025-03-31
coaching strava activity ACTIVITY_ID
coaching strava streams ACTIVITY_ID --keys time,distance,heartrate
coaching strava sync --start YYYY-MM-DD --end YYYY-MM-DD
coaching strava drain
coaching coros authorize
coaching coros tools
coaching coros activities --start YYYY-MM-DD --end YYYY-MM-DD
coaching coros activity LABEL_ID --sport-type CODE
coaching coros laps LABEL_ID --sport-type CODE
coaching coros fetch-fit LABEL_ID --sport-type CODE
coaching coros sync --start YYYY-MM-DD --end YYYY-MM-DD
coaching coros drain
coaching check-private-artifacts
```

Provider commands use `coaching <provider> <action>`; scheduling controls use
`coaching sync <action>`. The earlier flat spellings remain hidden compatibility aliases (omitted from
help and invalid-command choice lists),
including the selected-activity COROS workflow. New COROS activity/laps/FIT commands
require an exact ID and sport code already returned by history. Selection and
execution hold one writer lock. `coros activities` prints the raw identity pairs and
queues eligible FIT jobs without downloading them. `coros sync` queries history once
and drains oldest-due FIT jobs, including work outside that window. `coros drain`
skips history. Manual sync and drain accept `--max-attempts` (1–10, default 5).
Reports separate history coverage from FIT progress; no response proves that the
window is complete. Scheduling remains disabled unless explicitly enabled.

`coaching coros activity` retains the exact provider response privately and
includes its provenance. When it recognizes a COROS detail report, it also shows
an optional `summary` with average cadence (steps/min), power (W), stride length
(m), and COROS training load and aerobic/anaerobic training effect scores.
Unrecognized or ambiguous fields are omitted. This is supplemental provider data,
not a replacement for history or FIT; the command does not update those records.
Treat the command output as private activity data.

Strava activity queries take either, both, or neither UTC date bound (inclusive).
`--limit` caps the total results (1–50, default 10), even with `--pages` greater
than 1. Queries have no 31-day cutoff. Explicit `strava sync` requires both dates,
allows at most 31 days, and defaults to 20 activities per page and one page.
Repeat the same bounds and page size to resume partial discovery; `strava drain`
processes due detail and stream jobs without discovery. Sync reports observed
coverage and outstanding jobs separately, not exhaustive history.

Use local IDs from `coaching sources list` for component maintenance:

```bash
coaching strava refresh --source-id 1 --component detail --max-requests 4
coaching strava reset --source-id 1 --component streams
coaching strava reconcile --start 2025-01-01 --end 2025-01-07 --pages 2
```

Refresh selects completed jobs only and retains the last good response on failure.
Reset requeues blocked, exhausted, or unavailable jobs locally without contacting
Strava. Both commands accept up to 20 distinct local IDs and one or both components;
every selected source/component pair must be eligible. Use `strava drain` to
process requeued or budget-deferred jobs. Reconciliation deliberately starts a new
traversal at page 1; use `strava sync` with the same bounds and page size to resume
it. Reconciliation preserves prior observations and does not reset component
attempts; use explicit reset for that. Maintenance reports omit provider IDs and
payloads. A successful invocation does not imply all selected work completed.

Strava query output may contain private health/location data; do not share it
publicly. See [acquisition progress](docs/acquisition-progress.md) for bounds and
remaining limitations.

COROS operator commands (use local IDs from `coaching sources list`, not COROS IDs):

```bash
coaching coros refresh SOURCE_ID [SOURCE_ID ...]
coaching coros refresh-status SOURCE_ID [SOURCE_ID ...]
coaching coros reset SOURCE_ID [SOURCE_ID ...]
coaching coros reconcile --start YYYY-MM-DD --end YYYY-MM-DD --limit 20
coaching coros recover-fit --limit 5 --cursor 0
coaching coros reprocess-fit LOCAL_SOURCE_ID [--response LOCAL_RESPONSE_REF]
coaching coros verify-legacy-fit --limit 5 --cursor 0
coaching coros fit-orphans --limit 5
```

Refresh explicitly requests fresh FIT delivery for completed jobs; results are
separate from the job and a failure preserves last-good data. Reset only requeues
selected blocked or exhausted jobs and does not authenticate or fetch. Reconcile
re-observes one history window; it does not reset attempts or certify completeness.

`reprocess-fit` validates the latest saved FIT request for one local source. It
accepts only a retained response with embedded FIT bytes and an original fetch
timestamp. The optional `--response` asserts an exact SHA-256 reference from the
private request provenance; it is not a path or a way to select older responses.
The command does not contact COROS or spend an attempt. It records when the
response was reprocessed separately from when it was fetched. It can complete
an eligible unfinished FIT job but will not replace an existing verified FIT or
supersede a live acquisition intent. If reprocessing was interrupted after its
intent was written, use `recover-fit` to resume it. A job left `requested` before
an intent was written can use `reprocess-fit` only when the saved response matches
its recorded request attempt. Older responses without that binding can still be
reprocessed for eligible non-`requested` jobs; an unbound `requested` job follows
the normal queue retry policy.

Recovery and legacy verification are independent offline actions. Follow each
page's `next_cursor` until it is `null`; retry from zero to recheck unresolved
items. Run recovery before refreshing summary history. `fit-orphans` lists
unregistered FIT-shaped entries without parsing, linking, registering, or deleting
files. It requires a checkpointed database and refuses nonempty SQLite journals.
Resume with its opaque `--cursor`, or restart if the directory changes.
See the [recovery protocol](docs/acquisition-and-matching-plan.md#schema-5-explicit-bounded-coros-fit-crash-recovery)
for storage assumptions.

The service modules implement provider authorization state validation, atomic
rotating-token storage, read-only Strava API access, COROS MCP schema discovery,
safe FIT download policy, local FIT import, deterministic FIT/stream review,
and provenance-only comparison. No command sends data to a model provider.

Before relying on unattended sync, follow the [private local recovery checklist](docs/local-recovery.md)
with `coaching backup-local` and `coaching restore-local`. Rehearse with the working clone offline;
leave the archive untouched and keep scheduling gated until the real restore and Docker checks pass.

Scheduled work is disabled by default. An external scheduler—not this program—
must invoke it, for example:

```cron
15 * * * * /path/to/venv/bin/coaching --data-dir /private/data sync run-due
```

Enable a provider only after its authorization/configuration is complete:

```bash
coaching sync status
coaching sync enable strava
coaching sync disable strava
coaching sync run-due
```

`sync status` always lists both supported providers. An absent scheduling record
is displayed as `enabled: false, configured: false`, with no previous outcome or
due time. Here `configured` means a saved scheduling record exists, not that
provider credentials are present or connectivity was verified. Displaying these
defaults does not create scheduling records or enable acquisition.

Authorized providers now have bounded seven-day summary jobs. An enabled provider
without credentials reports `not_configured`. COROS jobs also attempt at most two
missing FITs per run, using direct delivery only, for known running/cycling sport
codes (100–103 and 200) in that history window. Downloaded activity pairs are
skipped; matching a local file does not imply an activity link. Per-activity retry
reservations survive interruption, back off from five minutes to one hour, and
stop after five scheduled attempts. Exhausted activities require explicit manual
acquisition; manual success is recognized by later jobs. The shared 50-attempt/24h
COROS quota defers further work without consuming per-item attempts. One failed
FIT does not prevent another eligible activity from being attempted. History is
bounded to 20 records; this is not a complete historical backfill or edit tracker.
Jobs share the manual writer lock and persist retry/due state.
No external scheduler is installed by these commands. A periodic local invocation
could use an OS scheduler to run `/absolute/path/to/.venv/bin/coaching sync run-due`;
leave it unconfigured until manual acquisition and backups are verified.

## Provider and deployment boundaries

Strava access uses read-only OAuth scopes (including `activity:read_all` only
when granted). COROS uses its documented MCP endpoint and live tool discovery;
the application never invents endpoints or exposes provider write tools.
Provider data and original FIT availability can differ; COROS-delivered FIT is
labeled as COROS-provided, not presumed to be an original device file.

## Container use

Build and run locally with a mounted owner-controlled data directory:

```bash
docker build -t running-coach:local .
docker run --rm -v "$HOME/.local/share/running-coach:/data" running-coach:local init
docker run --rm -v "$HOME/.local/share/running-coach:/data" running-coach:local status
```

The image runs as UID 10001, not root. The mounted directory must be writable
by that user (or be pre-owned/permissioned accordingly). `test_container_persistence`
automatically builds/runs this flow when the executing user can access Docker;
it skips when Docker is unavailable. Never mount a read-only Secret as token
state because refresh-token rotation requires a writable durable store.

For eventual BeanLab use, run one writer with durable writable private storage
and coordination before adding independent workers. BeanLab manifests are out
of scope now; no cluster is contacted by this project.

## Manual live verification

No real provider request is made by tests. Once you explicitly authorize it,
perform `live_provider_smoke` using a Strava activity, a COROS native run, and
a Wahoo-synced ride with **explicitly confirmed IDs**. Record whether COROS
shows the activity and returns a FIT, plus field/stream/lap timing limitations.
Do not put IDs, tokens, raw payloads, or FIT files in Git or public logs. If
authorization, activity visibility, or FIT access is unavailable, record it as
a named blocker—not a passing verification.

See `docs/metrics.md` for deterministic review contracts and limitations.
