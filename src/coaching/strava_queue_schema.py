"""Additive schema for fixed Strava discovery runs and independent component jobs."""

from .match_work_schema import _dirty_trigger

MIGRATION_6 = """
CREATE TABLE strava_discovery (
    id INTEGER PRIMARY KEY,
    lane TEXT NOT NULL CHECK (lane IN ('manual', 'scheduled')),
    after_epoch INTEGER NOT NULL,
    before_epoch INTEGER NOT NULL CHECK (before_epoch > after_epoch),
    per_page INTEGER NOT NULL CHECK (per_page BETWEEN 1 AND 50),
    next_page INTEGER NOT NULL DEFAULT 1 CHECK (next_page >= 1),
    last_start_epoch REAL,
    state TEXT NOT NULL DEFAULT 'partial' CHECK (state IN ('partial', 'ended', 'blocked')),
    reason TEXT
);
CREATE INDEX strava_discovery_resume
    ON strava_discovery(lane, after_epoch, before_epoch, per_page, id DESC);
CREATE INDEX strava_discovery_latest ON strava_discovery(lane, id DESC);
CREATE TABLE strava_discovery_seen (
    window_id INTEGER NOT NULL REFERENCES strava_discovery(id),
    source_id INTEGER NOT NULL REFERENCES source_records(id),
    PRIMARY KEY (window_id, source_id)
);
CREATE TABLE strava_component_jobs (
    source_id INTEGER NOT NULL REFERENCES source_records(id),
    component TEXT NOT NULL CHECK (component IN ('detail', 'streams')),
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'retry', 'blocked', 'exhausted', 'unavailable', 'completed')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    due_at REAL NOT NULL,
    reason TEXT,
    acquisition_id INTEGER REFERENCES component_acquisitions(id),
    PRIMARY KEY (source_id, component)
);
CREATE INDEX strava_jobs_due ON strava_component_jobs(due_at, source_id, component)
    WHERE state IN ('pending', 'retry');
"""

MIGRATION_7 = """
ALTER TABLE strava_discovery ADD COLUMN reconciles_window_id INTEGER
    REFERENCES strava_discovery(id);
ALTER TABLE strava_discovery ADD COLUMN is_reconciliation INTEGER NOT NULL DEFAULT 0
    CHECK (is_reconciliation IN (0, 1));
ALTER TABLE strava_component_jobs ADD COLUMN maintenance_action TEXT
    CHECK (maintenance_action IN ('refresh', 'reset'));
CREATE TABLE strava_fetches (
    id INTEGER PRIMARY KEY,
    source_id INTEGER NOT NULL REFERENCES source_records(id),
    component TEXT NOT NULL CHECK (component IN ('summary', 'detail', 'streams')),
    acquisition_id INTEGER NOT NULL,
    fetched_at TEXT NOT NULL,
    external_id TEXT NOT NULL,
    anchor_json TEXT,
    anchor_generation INTEGER CHECK (anchor_generation > 0),
    evidence_sha256 TEXT NOT NULL,
    summary_fetch_id INTEGER,
    summary_role TEXT NOT NULL DEFAULT 'summary' CHECK (summary_role = 'summary'),
    detail_fetch_id INTEGER,
    detail_role TEXT NOT NULL DEFAULT 'detail' CHECK (detail_role = 'detail'),
    time_end_seconds INTEGER,
    window_id INTEGER REFERENCES strava_discovery(id),
    maintenance_action TEXT CHECK (maintenance_action IN ('refresh', 'reset')),
    UNIQUE (source_id, component, id),
    FOREIGN KEY (source_id, component, acquisition_id)
        REFERENCES component_acquisitions(source_record_id, component, id),
    CHECK (component = 'streams' OR (summary_fetch_id IS NULL AND detail_fetch_id IS NULL)),
    FOREIGN KEY (source_id, summary_role, summary_fetch_id)
        REFERENCES strava_fetches(source_id, component, id),
    FOREIGN KEY (source_id, detail_role, detail_fetch_id)
        REFERENCES strava_fetches(source_id, component, id)
);
-- Before insertion SQLite reports -1 when the rowid is omitted. Reserve explicit -1
-- after insertion so neither that ambiguity nor implicit REPLACE deletes can rewrite history.
CREATE TRIGGER strava_fetches_no_insert_minus_one AFTER INSERT ON strava_fetches
WHEN NEW.id=-1
BEGIN
    SELECT RAISE(ABORT, 'Strava fetch ID -1 is reserved');
END;
CREATE TRIGGER strava_fetches_no_replace BEFORE INSERT ON strava_fetches
WHEN NEW.id<>-1 AND EXISTS (SELECT 1 FROM strava_fetches WHERE id=NEW.id)
BEGIN
    SELECT RAISE(ABORT, 'Strava fetch observation is immutable');
END;
CREATE TRIGGER strava_fetches_no_update BEFORE UPDATE ON strava_fetches
BEGIN
    SELECT RAISE(ABORT, 'Strava fetch observation is immutable');
END;
CREATE TRIGGER strava_fetches_no_delete BEFORE DELETE ON strava_fetches
BEGIN
    SELECT RAISE(ABORT, 'Strava fetch observation is immutable');
END;
CREATE TABLE strava_last_good_fetches (
    source_id INTEGER NOT NULL,
    component TEXT NOT NULL,
    fetch_id INTEGER NOT NULL,
    PRIMARY KEY (source_id, component),
    FOREIGN KEY (source_id, component, fetch_id) REFERENCES strava_fetches(source_id, component, id)
);
CREATE TABLE strava_coherent_snapshots (
    id INTEGER PRIMARY KEY,
    source_id INTEGER NOT NULL REFERENCES source_records(id),
    summary_fetch_id INTEGER NOT NULL,
    summary_role TEXT NOT NULL DEFAULT 'summary' CHECK (summary_role = 'summary'),
    detail_fetch_id INTEGER NOT NULL,
    detail_role TEXT NOT NULL DEFAULT 'detail' CHECK (detail_role = 'detail'),
    streams_fetch_id INTEGER NOT NULL,
    streams_role TEXT NOT NULL DEFAULT 'streams' CHECK (streams_role = 'streams'),
    input_fingerprint TEXT NOT NULL,
    UNIQUE (source_id, summary_fetch_id, detail_fetch_id, streams_fetch_id),
    FOREIGN KEY (source_id, summary_role, summary_fetch_id)
        REFERENCES strava_fetches(source_id, component, id),
    FOREIGN KEY (source_id, detail_role, detail_fetch_id)
        REFERENCES strava_fetches(source_id, component, id),
    FOREIGN KEY (source_id, streams_role, streams_fetch_id)
        REFERENCES strava_fetches(source_id, component, id)
);
CREATE TRIGGER strava_coherent_snapshots_no_insert_minus_one
AFTER INSERT ON strava_coherent_snapshots
WHEN NEW.id=-1
BEGIN
    SELECT RAISE(ABORT, 'Strava snapshot ID -1 is reserved');
END;
CREATE TRIGGER strava_coherent_snapshots_no_replace BEFORE INSERT ON strava_coherent_snapshots
WHEN (NEW.id<>-1 AND EXISTS (SELECT 1 FROM strava_coherent_snapshots WHERE id=NEW.id))
    OR EXISTS (
        SELECT 1 FROM strava_coherent_snapshots x WHERE x.source_id=NEW.source_id
            AND x.summary_fetch_id=NEW.summary_fetch_id AND x.detail_fetch_id=NEW.detail_fetch_id
            AND x.streams_fetch_id=NEW.streams_fetch_id
    )
BEGIN
    SELECT RAISE(ABORT, 'Strava snapshot is immutable');
END;
CREATE TRIGGER strava_coherent_snapshots_no_update BEFORE UPDATE ON strava_coherent_snapshots
BEGIN
    SELECT RAISE(ABORT, 'Strava snapshot is immutable');
END;
CREATE TRIGGER strava_coherent_snapshots_no_delete BEFORE DELETE ON strava_coherent_snapshots
BEGIN
    SELECT RAISE(ABORT, 'Strava snapshot is immutable');
END;
CREATE VIEW strava_current_coherent_snapshots AS
SELECT x.* FROM strava_coherent_snapshots x
JOIN strava_last_good_fetches s ON s.source_id=x.source_id AND s.component='summary'
    AND s.fetch_id=x.summary_fetch_id
JOIN strava_last_good_fetches d ON d.source_id=x.source_id AND d.component='detail'
    AND d.fetch_id=x.detail_fetch_id
JOIN strava_last_good_fetches t ON t.source_id=x.source_id AND t.component='streams'
    AND t.fetch_id=x.streams_fetch_id
JOIN strava_fetches sf ON sf.id=s.fetch_id
JOIN current_components c ON c.source_record_id=x.source_id AND c.component='summary'
    AND c.acquisition_id=sf.acquisition_id;
"""

MIGRATION_14 = """
-- A replay derives a snapshot, not a fetch. The unchanged fetch foreign keys
-- retain the exact acquisitions, original observation times and stream bindings.
ALTER TABLE strava_coherent_snapshots ADD COLUMN derivation_version TEXT
    CHECK (derivation_version IS NULL OR derivation_version = 'strava-retained-time-v1');
ALTER TABLE strava_coherent_snapshots ADD COLUMN derived_time_end_seconds INTEGER
    CHECK ((derivation_version IS NULL AND derived_time_end_seconds IS NULL)
        OR (derivation_version IS NOT NULL AND derived_time_end_seconds IS NOT NULL
            AND typeof(derived_time_end_seconds) = 'integer' AND derived_time_end_seconds >= 0));
CREATE INDEX strava_snapshot_derivation_by_fetch
    ON strava_coherent_snapshots(source_id, streams_fetch_id, derivation_version, id DESC)
    WHERE derivation_version IS NOT NULL;
""" + _dirty_trigger(
    "strava_retained_snapshot", "INSERT", "strava_coherent_snapshots", "NEW.source_id",
    "NEW.derivation_version IS NOT NULL",
)
