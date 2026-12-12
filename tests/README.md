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

Next, split oversized evidence and provider modules one at a time, keeping
small cohesive modules intact. Use unique filenames and keep the current flat
layout until a separate change can verify how shared imports will resolve in
subdirectories.
