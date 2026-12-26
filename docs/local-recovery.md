# Private local recovery checklist

Do not enable an external caller or deploy until you have rehearsed a real local
backup and restore and passed the non-root container restart check. Do not put
archives, manifests, or workout reports in Git or chat.

1. Pause external callers and wait for all application and provider writers to exit,
   including OAuth authorization and token refresh processes. Keep them paused for the
   snapshot. Backup also takes the application's actual writer lock. A lock failure
   means retry after the writer exits, not remove the lock file.
2. Choose a private, owner-controlled parent (mode 0700), separate from the live data.
   Both destination names must be new. Back up with:
   ```bash
   coaching --data-dir "$LIVE" backup-local "$PRIVATE/archive"
   ```
   Add `--include-reports` only if you want the private `reports/` subtree. Only a
   successful command with a final manifest is a complete archive. SQLite's online
   backup API captures committed WAL state. The archive verifies private relative
   paths, SHA-256, SQLite integrity, originals and COROS response references,
   including unresolved FIT intents. A missing retained response or original file
   is a backup failure. An intent interrupted before FIT promotion can legitimately
   have only its retained response, which must still verify.
3. Block network access for the rehearsal (for example, use an offline machine or a
   network-disabled execution environment). Use a clean shell environment for all
   commands against the working clone. Do not configure a scheduler for the clone:
   ```bash
   env -i PATH="$PATH" HOME="$PRIVATE" coaching restore-local \
     "$PRIVATE/archive" "$PRIVATE/clone"
   env -i PATH="$PATH" HOME="$PRIVATE" \
     COACHING_CONFIG_PATH="$PRIVATE/clone/offline-config.toml" \
     COACHING_SECRETS_PATH="$PRIVATE/clone/no-secrets.toml" \
     coaching --data-dir "$PRIVATE/clone" sync status
   ```
   Use the same clean environment and explicit `--data-dir` for subsequent checks.
   If the original uses a custom timezone, put only that non-secret setting into the
   clone's offline config before comparing weeks. Confirm persisted automatic linking
   is off with `matches auto-link`; scheduled rows must also be off. These controls
   change only the restored working copy, never the archive. The offline config file
   also marks that working copy so the CLI refuses provider commands and automatic-link
   activation; keep it in place and keep network access blocked during the rehearsal.
4. Compare `review-activity ACTIVITY_ID`, `review-week --week YYYY-MM-DD`, and local
   decision history to the expected values. Independently check an original FIT's
   SHA-256 in the working clone. Keep output private. Preserve the archive unchanged.
5. Config and credentials are a separate concern. This archive never copies config,
   environment secrets, external COROS credentials, or Strava/COROS token state.
   Protect any independently backed up secrets or token files separately with
   owner-only access. Rotating refresh tokens in an old backup may be invalid;
   reauthorize separately after validation rather than introducing old tokens into
   the rehearsal or relying on them for data recovery.

The synthetic rehearsal uses no real tokens or network and verifies that the original
scheduler and automatic-link preferences stay unchanged. Docker persistence remains
unverified where the daemon is unavailable; the remaining check is to run
`tests/test_container_persistence.py` with access to Docker and verify the non-root
UID 10001 sees the same imported activity and weekly review on a second container.
