# Test organization

Keep test modules focused on one area of behavior. For matching sync, use
`test_matching_sync_reconciliation.py` for provider arrivals, refreshes, and
work reconciliation, and `test_matching_sync_operations.py` for scheduler,
CLI locking, and migration behavior. Both import the same synthetic provider
fixture from `_matching_support.py`; support modules should not expose tests.
Keep the root `conftest.py` privacy fixture in effect for the whole suite.

For a move-only change, capture full collection before and after with
`.venv/bin/python -m pytest -o addopts='' --collect-only -q`. Both collections
must succeed. Compare sorted node IDs after dropping only the file prefix up
to the first `::`, retaining parameters and duplicates. Then run the moved
tests and any modules that share their fixtures or helpers.

Normalized evidence tests are split by responsibility:

- `test_normalized_strava_evidence.py`: stream alignment, coverage, and moving time.
- `test_normalized_fit_evidence.py`: native FIT fields, clocks, timer state, and normalization budgets.
- `test_evidence_build.py`: evidence identity, retained FIT verification, and Strava snapshot bindings.

`_evidence_support.py` supplies synthetic data and the `store` and `retained_fit`
fixtures. Import fixtures explicitly in the test modules that use them.

Strava queue tests are split by responsibility:

- `test_strava_queue_discovery.py`: discovery windows, pagination, and backlog draining.
- `test_strava_queue.py`: quotas, retries, and scheduled runs.
- `test_strava_queue_maintenance.py`: refresh, reset, reconciliation, and coherent snapshots.
- `test_strava_queue_cli_schema.py`: CLI validation and reporting, migrations, and database guards.

These modules import synthetic builders and the `local` fixture from
`_strava_queue_support.py` where needed.

`coros/` contains standalone COROS tests for callbacks, CLI authorization,
connection, activity details, read boundaries, regions, and text responses.
Run these on their own with `.venv/bin/python -m pytest tests/coros`.
They inherit the root privacy fixture without changing pytest's import mode.

COROS transport tests stay at the root alongside the provider and FIT helpers
that they import:

- `test_coros_transport.py`: transport budgets, quotas, and queue behavior.
- `test_coros_transport_streams.py`: schema references, SSE framing, and stream cleanup.

Both explicitly import the `queue` fixture from `test_provider_jobs.py` and use
synthetic transport classes from `_coros_transport_support.py`.
Keep filenames unique across the suite. Before moving another group, verify
standalone imports and compare effective fixture definitions as well as collected
node IDs.
