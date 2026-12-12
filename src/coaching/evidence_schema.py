"""Append-only normalized inputs; acquisition tables retain the raw provenance."""

MIGRATION_9 = """
CREATE TABLE normalized_evidence_versions (
    id INTEGER PRIMARY KEY CHECK (id>0),
    source_id INTEGER NOT NULL REFERENCES source_records(id),
    strava_snapshot_id INTEGER REFERENCES strava_coherent_snapshots(id),
    coros_fit_acquisition_id INTEGER REFERENCES live_fit_acquisitions(id),
    parser_version TEXT NOT NULL,
    rules_version TEXT NOT NULL,
    matching_fingerprint TEXT NOT NULL CHECK (length(matching_fingerprint)=64),
    evidence_json TEXT NOT NULL,
    context_json TEXT NOT NULL,
    CHECK ((strava_snapshot_id IS NULL) != (coros_fit_acquisition_id IS NULL)),
    UNIQUE (strava_snapshot_id, parser_version, rules_version),
    UNIQUE (coros_fit_acquisition_id, parser_version, rules_version)
);
CREATE INDEX normalized_evidence_source ON normalized_evidence_versions(source_id, id);
CREATE TRIGGER normalized_evidence_insert_guard BEFORE INSERT ON normalized_evidence_versions
WHEN (NEW.strava_snapshot_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM strava_coherent_snapshots x JOIN source_records s ON s.id=x.source_id
    WHERE x.id=NEW.strava_snapshot_id AND x.source_id=NEW.source_id AND s.provider='strava'
)) OR (NEW.coros_fit_acquisition_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM live_fit_source_file_relations r
    WHERE r.acquisition_id=NEW.coros_fit_acquisition_id AND r.source_record_id=NEW.source_id
)) OR EXISTS (
    SELECT 1 FROM normalized_evidence_versions v
    WHERE (NEW.id<>-1 AND v.id=NEW.id) OR (
        v.parser_version=NEW.parser_version AND v.rules_version=NEW.rules_version
        AND (v.strava_snapshot_id=NEW.strava_snapshot_id
             OR v.coros_fit_acquisition_id=NEW.coros_fit_acquisition_id)
    )
)
BEGIN
    SELECT RAISE(ABORT, 'invalid or duplicate normalized evidence input');
END;
CREATE TRIGGER normalized_evidence_no_update BEFORE UPDATE ON normalized_evidence_versions
BEGIN
    SELECT RAISE(ABORT, 'normalized evidence is immutable');
END;
CREATE TRIGGER normalized_evidence_no_delete BEFORE DELETE ON normalized_evidence_versions
BEGIN
    SELECT RAISE(ABORT, 'normalized evidence is immutable');
END;
CREATE TRIGGER normalized_evidence_source_no_rekey BEFORE UPDATE ON source_records
WHEN (NEW.id IS NOT OLD.id OR NEW.provider IS NOT OLD.provider
      OR NEW.external_id IS NOT OLD.external_id)
 AND EXISTS (SELECT 1 FROM normalized_evidence_versions WHERE source_id=OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'normalized evidence source identity is immutable');
END;
CREATE TRIGGER normalized_evidence_source_no_replace BEFORE INSERT ON source_records
WHEN EXISTS (
    SELECT 1 FROM source_records s JOIN normalized_evidence_versions v ON v.source_id=s.id
    WHERE (NEW.id<>-1 AND NEW.id=s.id)
       OR (NEW.provider=s.provider AND NEW.external_id=s.external_id)
)
BEGIN
    SELECT RAISE(ABORT, 'normalized evidence source identity is immutable');
END;
"""
