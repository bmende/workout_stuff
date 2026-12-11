"""Additive schema for fixed Strava discovery runs and independent component jobs."""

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
