# COROS MCP integration plan

**Status:** staged implementation in progress. User-run COROS authorization and
subsequent tool discovery using stored credentials succeeded at the US regional
endpoint. Activity/FIT access and refresh after expiry remain unverified.
The optional SDK is pinned to `mcp==1.30.0`. Token-file hardening, private SQLite
creation, migration rollback and bounded FIT.GZ review have offline regression
coverage. The initial OAuth/tool-discovery CLI slice has SDK protocol tests and
security review. Live authentication exposed regional resource selection,
`mcp.tools` scope and callback-listener issues, now fixed with regression tests.
The MCP scope is not a provider-enforced read-only grant; application commands
restrict the connection to discovery without invoking tools.
History, FIT acquisition and scheduled COROS sync remain unimplemented. This plan
contains no credentials, activity identifiers, raw provider payloads, or account data.

## Decision summary

Build COROS as a read-only, schema-driven MCP provider adapter. Use a pinned,
released version of the maintained Python `mcp` SDK and its Streamable HTTP
transport. Do not create COROS authorization, token, scope, client-registration,
or download endpoints from guesswork. Let MCP OAuth protected-resource and
authorization-server metadata discovery establish the live contract.

The first live connection must be an explicitly user-authorized discovery run,
not an unattended sync. It must save only redacted protocol metadata and live
`tools/list` schemas to private storage. Provider tokens, client registration
information, and original activity data remain private mutable state outside Git.

## Verified external facts

### Connection and authentication

- The documented COROS MCP endpoint is `https://mcp.coros.com/mcp`. It may
  region-redirect; documented regional endpoints include `mcpcn.coros.com`,
  `mcpeu.coros.com`, and `mcpus.coros.com` for clients that cannot follow the
  redirect. [C1][C3]
- COROS documents OAuth 2.0 through MCP, not public standalone authorization or
  token endpoint paths. [C2]
- MCP OAuth clients must discover protected-resource metadata from the server's
  authentication challenge, then authorization-server metadata; authorization
  and token endpoint paths must come from that metadata. [C6]
- MCP requires authorization-code flow with S256 PKCE and an unguessable state.
  It requires the MCP resource identifier (here the most-specific resource URI
  `https://mcp.coros.com/mcp`) in authorization and token requests. Bearer
  tokens belong only in the Authorization header. [C6]
- A local CLI callback may use loopback localhost/`127.0.0.1`; the authorization
  server must register and exactly match that callback URI. State mismatch,
  missing state, replay, expiry, provider denial, issuer mismatch, and missing
  required grants must fail closed. [C6][C7]
- The current maintained Python SDK documents Streamable HTTP transport and an
  OAuth-capable `OAuthClientProvider` with injectable HTTP client, redirect and
  callback handlers, token storage, and client-registration storage. Pin a
  released SDK version; do not track the repository's `main` branch. [C4][C5]
- The current MCP registration preference is pre-registered credentials, then
  Client ID Metadata Documents when advertised, then Dynamic Client Registration
  only as compatibility fallback. Do not assume which options COROS advertises.
  DCR is deprecated for new implementations. [C8]
- COROS documents access tokens valid for 30 days and refresh tokens valid for
  180 days; a successful refresh returns a new refresh token. [C1][C3]

### Read-only activity and FIT capabilities

- `querySportRecords` searches history by bounded dates, numeric sport type
  codes, distance, duration, pace, location, and limit. Its documented date
  default is the last seven days and its limit is per response, not a history
  cursor. [C9]
- `getActivityDetail`, `queryActivityLapData`, and `queryCustomActivityLapData`
  require the exact paired `labelId` and numeric `sportType` from a returned
  activity record. Custom interval timestamps are Unix seconds. [C9]
- `downloadActivityFitFiles` returns direct file entities, while
  `queryActivityFitFileDownloadUrls` returns names plus links for clients that
  cannot receive file entities. Both support an explicit activity pair or
  bounded date range. [C9]
- Direct FIT and URL retrieval share a 50-file fixed 24-hour quota per connected
  platform user. A call defaults to five and cannot request more than ten files.
  Completed status is required; the documented in-progress response says FIT is
  available after the activity ends. [C9][C3]
- COROS supports Wahoo two-way sync for new activities, but does not promise
  historical backfill or MCP source/provenance fields. Treat Wahoo visibility and
  FIT availability as live validation questions, never assumptions. [C10]

## Known unknowns and hard gates

Do not proceed past the relevant gate without recording the result privately.

1. **MCP OAuth discovery:** capture the redacted 401 authentication challenge,
   protected-resource metadata, selected authorization-server metadata,
   advertised registration capabilities, and redirect requirements. The public
   endpoint is protected, but public documentation does not establish COROS's
   registration mode, client ID policy, scopes, or endpoint URLs.
2. **SDK compatibility:** pin a release, inspect its installed OAuth APIs, and
   prove metadata discovery/PKCE/client registration with a mock server before
   pointing it at COROS.
3. **Live schemas:** initialize MCP and obtain `tools/list`. Preserve raw schemas
   privately with acquisition time and server/version metadata. Do not trust
   prose documentation as a machine-readable JSON schema contract.
4. **Account behavior:** an explicitly authorized user must confirm native-run
   history/detail/laps/FIT behavior, then separately verify a *new* Wahoo-synced
   ride. Never infer source linking from time/distance alone.
5. **FIT delivery:** identify actual MCP content-block/file-entity or URL result
   shapes. If URLs are supplied, discover the exact approved host list from
   provider data and validate it before download. Fail closed if a legitimate
   CDN cannot be verified.

## Implementation stages

### Stage 0 — harden common local primitives

Do these before adding a networked COROS command.

- Replace nominal schema setup with ordered, versioned SQLite migrations and a
  migration test from the prior schema.
- Strengthen token persistence: validate mode before reads, handle corrupt JSON,
  fsync the containing directory after atomic replacement where supported, and
  serialize refreshes/writes through the existing single-writer lock.
- Fix FIT review so stored `.fit.gz` originals are decompressed only to a bounded
  temporary file for review; preserve/hash the original archive, clean temporary
  files on every failure path, and never send a compressed archive directly to
  the FIT decoder.
- Improve remote file retrieval to use a resolver/connection policy that detects
  DNS rebinding at connection time, validates every redirect, caps total/connect/
  read timeout and bytes, and removes partial files on all errors.
- Make private raw/provenance writes atomic and owner-only. Never log token,
  callback, raw MCP, raw FIT, or GPS content.

### Stage 1 — SDK/provider boundary and private state

Files: `pyproject.toml`, `src/coaching/coros.py`, `src/coaching/oauth.py`,
`src/coaching/config.py`, `src/coaching/storage.py`.

- Add a pinned released `mcp` dependency, keeping the SDK optional until COROS
  support is installed. Record version and license in docs.
- Define a narrow async COROS adapter interface for: connection/discovery,
  `querySportRecords`, activity detail, lap data, direct FIT delivery, and FIT
  URL delivery. No application method may call a write tool.
- Implement an SDK `TokenStorage` adapter backed by private provider state.
  Persist both OAuth token state and OAuth client-registration information,
  keyed by MCP resource and validated authorization-server issuer. Do not reuse
  credentials across issuers or resources.
- Add a separate in-flight authorization-state store for state/PKCE verifier,
  expiry, callback redirect URI, and expected issuer. Delete it on completion or
  timeout. Never persist the PKCE verifier longer than that transaction.
- Read endpoint/region overrides only from explicit non-secret config. Default
  to `https://mcp.coros.com/mcp`; reject arbitrary user-provided URLs unless they
  match a documented, explicitly approved endpoint allowlist.

### Stage 2 — explicit interactive connection and discovery

Files: `src/coaching/cli.py`, `src/coaching/coros.py`, `README.md`.

- Add `coaching coros-authorize` only after SDK mock tests prove its release API.
  It performs MCP OAuth discovery, starts a loopback callback, uses S256 PKCE,
  validates state/issuer/callback, completes the provider-supported registration
  method, and atomically stores private state.
- Add `coaching coros-tools` to connect with stored credentials and output a
  sanitized schema inventory for the terminal while preserving the full raw
  discovery payload privately. It must clearly distinguish unavailable,
  unauthorized, and schema-change failures.
- The first live run requires user authorization. It must not sync history or
  download FITs automatically.

### Stage 3 — bounded read-only activity acquisition

Files: `src/coaching/coros.py`, `src/coaching/storage.py`, `src/coaching/cli.py`.

- Add a bounded `coaching coros-activities --start YYYYMMDD --end YYYYMMDD
  --limit N` command. Require documented maximums and reject unbounded history.
- Store each raw result privately, with provider name, `labelId`, `sportType`,
  response hash, tool/schema identity, acquisition timestamp, and normalization
  version. Upsert source records by stable COROS ID without silently linking them
  to Strava records.
- Add explicit selected-activity detail/lap commands. Pass only the exact paired
  `labelId` and `sportType` returned by discovery. Preserve partial/in-progress
  status and raw responses.
- Add conservative duplicate suggestions based on time/sport/distance; merge only
  after an explicit user-confirmed source link.

### Stage 4 — original FIT acquisition

Files: `src/coaching/coros.py`, `src/coaching/downloads.py`, `src/coaching/fit.py`,
`src/coaching/storage.py`, `src/coaching/cli.py`.

- Add an explicit single-activity `coaching coros-fetch-fit LABEL_ID SPORT_TYPE`.
  Prefer direct MCP file entities; use the URL tool only if needed.
- Enforce quota state durably: total files, fixed-window start, maximum ten per
  request, provider partial results, in-progress unavailable outcome, and retry
  state. Do not issue a request that would knowingly exceed 50/24h.
- Validate returned bytes with the FIT parser, hash exact returned bytes, store
  atomically and owner-only, and record as **COROS-provided FIT**—not presumed
  original Wahoo/BOLT file.
- Map every per-file outcome to source provenance and retry state. Exact duplicate
  hash imports are idempotent; do not download an already stored COROS file again.

### Stage 5 — scheduled sync only after manual proof

Files: `src/coaching/sync.py`, `src/coaching/cli.py`, `README.md`.

- Register a real COROS due job only when authorization, schema discovery, and
  manual history/FIT validation have completed.
- Use durable checkpoint, overlap, quota state, retry/backoff, and the shared
  process lock. Ensure manual import/fetch and scheduled runs cannot overlap.
- Providers fail independently; an unavailable COROS provider must not stop
  Strava work. The command remains inert unless explicitly enabled and invoked by
  an external scheduler.

## Test strategy

### Automated, offline

- Mock MCP Streamable HTTP sequence: unauthenticated challenge, protected-resource
  metadata, authorization-server metadata, registration branch, PKCE/state,
  callback, token exchange/rotation, issuer/resource validation, and refresh.
- Implement fake SDK token/client-registration storage and assert no bearer token
  appears in URLs, logs, or exception messages.
- Mock `tools/list` and tool result envelopes for text, JSON, direct file entities,
  download URLs, partial/error/in-progress results, unknown tool/schema changes,
  numeric sport codes, and missing optional fields.
- Exercise URL policy with approved and unapproved hosts, HTTPS downgrade,
  redirect limits, private/rebound addresses, malformed/truncated/oversized body,
  and atomic cleanup.
- Test migrations, raw result provenance, source upserts, no automatic linking,
  explicit linking, FIT deduplication, quota accounting, retry persistence,
  due/not-due/locked scheduler behavior, and restart recovery using controlled
  clocks.

### User-authorized manual verification

1. Authorize and record redacted OAuth discovery metadata and tool inventory.
2. Query a small date window and compare summary count/date/distance to COROS app.
3. Select one completed native run; check detail and laps.
4. Fetch exactly one completed native-run FIT and compare high-level duration,
   distance, timestamps, laps, and available fields.
5. Select one new Wahoo-synced ride visible in COROS; repeat the bounded workflow.
   If unavailable, record a named blocker and do not claim Wahoo FIT support.
6. Run the stream-vs-FIT comparison only after explicit user-confirmed Strava and
   COROS identifiers; report unavailable/non-comparable fields honestly.

## Acceptance criteria for this work stream

- COROS OAuth uses metadata discovery, S256 PKCE, state/issuer validation,
  loopback callback controls, redacted errors, and private durable rotating token
  + client-registration state.
- No write MCP tool is callable through application commands.
- Live tool schemas are discovered and persisted privately before tool-specific
  commands assume their inputs/outputs.
- Activity query/detail/laps are bounded and provenance-preserving.
- FIT acquisition respects documented request and rolling/fixed-window quota,
  validates exact bytes, and cannot bypass URL/download safety policy.
- Native-run and Wahoo-synced-ride capability claims require explicit manual
  verification; unavailable access or FIT is reported as a blocker.
- Offline tests cover protocol, state, parsing, quota, retry, persistence, and
  safety behavior; live tests are isolated and opt-in.

## Sources

All sources below are Tier 1 official sources or an official primary endpoint.
Accessed 2026-12-05; public APIs and documentation may change.

- **C1:** [COROS MCP README](https://github.com/coroslab/COROS-MCP/blob/main/README.md) — OAuth token lifetimes and service overview.
- **C2:** [Build on COROS MCP](https://support.coros.com/hc/en-us/articles/53181619102996-Build-on-COROS-MCP) — MCP OAuth and endpoint overview.
- **C3:** [COROS MCP FAQ](https://github.com/coroslab/COROS-MCP/blob/main/docs/en/faq.md) — regional routing, stateless flow, FIT quota/troubleshooting.
- **C4:** [MCP Python SDK client/transports](https://py.sdk.modelcontextprotocol.io/client/) and [OAuth API](https://py.sdk.modelcontextprotocol.io/api/mcp/client/auth/) — released-client usage surface.
- **C5:** [MCP Python SDK OAuth implementation](https://github.com/modelcontextprotocol/python-sdk/blob/main/src/mcp/client/auth/oauth2.py) — storage, discovery, PKCE/state, resource and refresh behavior.
- **C6:** [MCP authorization specification](https://modelcontextprotocol.io/specification/latest/basic/authorization) — discovery, PKCE, resource, state, issuer, callback, bearer-token rules.
- **C7:** [MCP Python SDK auth example/tests](https://github.com/modelcontextprotocol/python-sdk/tree/main/examples/clients/simple-auth-client) and [auth tests](https://github.com/modelcontextprotocol/python-sdk/blob/main/tests/client/test_auth.py) — local callback and test seams.
- **C8:** [MCP client registration specification](https://modelcontextprotocol.io/specification/latest/basic/authorization/client-registration) — registration preference and DCR status.
- **C9:** [COROS MCP tools](https://github.com/coroslab/COROS-MCP/blob/main/docs/en/tools.md) — activity/detail/lap/FIT tools, parameters, quotas, in-progress behavior.
- **C10:** [Connecting Wahoo with COROS](https://support.coros.com/hc/en-us/articles/48217288496404-Connecting-Wahoo-with-COROS) — two-way sync and historical limitation.
