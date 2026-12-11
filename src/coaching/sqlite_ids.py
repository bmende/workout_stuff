"""Positive row IDs for inserts into legacy SQLite rowid tables."""

from typing import Literal

_MAX_ROWID = (1 << 63) - 1


def next_positive_rowid_sql(
    table: Literal[
        "source_records", "original_files", "component_acquisitions",
        "strava_fetches", "strava_coherent_snapshots",
    ],
) -> str:
    """Return an expression for use inside INSERT, with a fixed schema table name."""
    # A legacy negative high-water mark can make SQLite implicitly assign -1.
    # Normally use MAX + 1; only look for a gap if MAX is already at the ceiling.
    return f"""(
        SELECT CASE
            WHEN highest < {_MAX_ROWID} THEN highest + 1
            WHEN NOT EXISTS (SELECT 1 FROM {table} WHERE rowid=1) THEN 1
            ELSE (
                SELECT p.rowid + 1 FROM {table} AS p
                WHERE p.rowid BETWEEN 1 AND {_MAX_ROWID - 1}
                  AND NOT EXISTS (SELECT 1 FROM {table} AS n WHERE n.rowid=p.rowid + 1)
                ORDER BY p.rowid LIMIT 1
            )
        END
        FROM (SELECT MAX(0, COALESCE(MAX(rowid), 0)) AS highest FROM {table})
    )"""
