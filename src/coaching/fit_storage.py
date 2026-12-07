"""Schema for byte-backed FIT acquisitions, separate from JSON matching components."""

MIGRATION_3 = """
CREATE TABLE fit_acquisitions (
    id INTEGER PRIMARY KEY,
    source_record_id INTEGER NOT NULL REFERENCES source_records(id),
    sha256 TEXT NOT NULL REFERENCES original_files(sha256),
    origin TEXT NOT NULL CHECK (origin = 'legacy_coros_fit_verification_v1'),
    verified_at TEXT NOT NULL,
    provenance_json TEXT NOT NULL,
    UNIQUE (source_record_id, sha256),
    UNIQUE (source_record_id, sha256, id)
);
CREATE TRIGGER fit_acquisitions_no_insert_minus_one AFTER INSERT ON fit_acquisitions
WHEN NEW.id=-1
BEGIN
    SELECT RAISE(ABORT, 'FIT acquisition ID -1 is reserved');
END;
CREATE TRIGGER fit_acquisitions_no_replace BEFORE INSERT ON fit_acquisitions
WHEN EXISTS (SELECT 1 FROM fit_acquisitions WHERE (NEW.id<>-1 AND id=NEW.id)
             OR (source_record_id=NEW.source_record_id AND sha256=NEW.sha256))
BEGIN
    SELECT RAISE(ABORT, 'FIT acquisition is immutable');
END;
CREATE TRIGGER fit_acquisitions_no_update BEFORE UPDATE ON fit_acquisitions
BEGIN
    SELECT RAISE(ABORT, 'FIT acquisition is immutable');
END;
CREATE TRIGGER fit_acquisitions_no_delete BEFORE DELETE ON fit_acquisitions
BEGIN
    SELECT RAISE(ABORT, 'FIT acquisition is immutable');
END;
CREATE TABLE source_file_relations (
    source_record_id INTEGER NOT NULL REFERENCES source_records(id),
    sha256 TEXT NOT NULL REFERENCES original_files(sha256),
    acquisition_id INTEGER NOT NULL,
    PRIMARY KEY (source_record_id, sha256),
    FOREIGN KEY (source_record_id, sha256, acquisition_id)
        REFERENCES fit_acquisitions(source_record_id, sha256, id)
);
-- BEFORE INSERT cannot distinguish an omitted rowid from an explicit -1.
-- Check the assigned rowid AFTER INSERT so explicit -1 rolls back even with REPLACE.
CREATE TRIGGER component_acquisitions_no_insert_minus_one AFTER INSERT ON component_acquisitions
WHEN NEW.id=-1
BEGIN
    SELECT RAISE(ABORT, 'component acquisition ID -1 is reserved');
END;
CREATE TRIGGER component_acquisitions_no_replace BEFORE INSERT ON component_acquisitions
WHEN EXISTS (
    SELECT 1 FROM component_acquisitions a WHERE (NEW.id<>-1 AND a.id=NEW.id)
      OR (a.source_record_id=NEW.source_record_id AND a.component=NEW.component
          AND a.status=NEW.status AND a.parser_version=NEW.parser_version
          AND a.normalizer_version=NEW.normalizer_version AND a.raw_sha256=NEW.raw_sha256
          AND a.matching_fingerprint=NEW.matching_fingerprint AND a.identity_json=NEW.identity_json)
)
BEGIN
    SELECT RAISE(ABORT, 'component acquisition is immutable');
END;
CREATE TRIGGER source_records_no_insert_minus_one AFTER INSERT ON source_records
WHEN NEW.id=-1
BEGIN
    SELECT RAISE(ABORT, 'source ID -1 is reserved');
END;
CREATE TRIGGER source_records_referenced_no_replace BEFORE INSERT ON source_records
WHEN EXISTS (
    SELECT 1 FROM source_records s
    WHERE ((NEW.id<>-1 AND s.id=NEW.id)
           OR (s.provider=NEW.provider AND s.external_id=NEW.external_id))
      AND (EXISTS (SELECT 1 FROM component_acquisitions WHERE source_record_id=s.id)
           OR EXISTS (SELECT 1 FROM fit_acquisitions WHERE source_record_id=s.id))
)
BEGIN
    SELECT RAISE(ABORT, 'referenced source identity is immutable');
END;
CREATE TRIGGER source_records_referenced_no_rekey
BEFORE UPDATE ON source_records
WHEN (OLD.id IS NOT NEW.id OR OLD.provider IS NOT NEW.provider
      OR OLD.external_id IS NOT NEW.external_id)
 AND EXISTS (
    SELECT 1 FROM source_records s
    WHERE (s.id IN (OLD.id, NEW.id) OR (s.provider=NEW.provider AND s.external_id=NEW.external_id))
      AND (EXISTS (SELECT 1 FROM component_acquisitions WHERE source_record_id=s.id)
           OR EXISTS (SELECT 1 FROM fit_acquisitions WHERE source_record_id=s.id))
)
BEGIN
    SELECT RAISE(ABORT, 'referenced source identity is immutable');
END;
CREATE TRIGGER source_records_referenced_no_delete BEFORE DELETE ON source_records
WHEN EXISTS (SELECT 1 FROM component_acquisitions WHERE source_record_id=OLD.id)
  OR EXISTS (SELECT 1 FROM fit_acquisitions WHERE source_record_id=OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'referenced source identity is immutable');
END;
CREATE INDEX fit_acquisitions_sha256 ON fit_acquisitions(sha256);
CREATE TRIGGER original_files_no_insert_minus_one AFTER INSERT ON original_files
WHEN NEW.rowid=-1
BEGIN
    SELECT RAISE(ABORT, 'original rowid -1 is reserved');
END;
CREATE TRIGGER original_files_verified_no_replace BEFORE INSERT ON original_files
WHEN EXISTS (
    SELECT 1 FROM original_files f JOIN fit_acquisitions a ON a.sha256=f.sha256
    WHERE f.sha256=NEW.sha256 OR f.relative_path=NEW.relative_path
          OR (NEW.rowid<>-1 AND f.rowid=NEW.rowid)
)
BEGIN
    SELECT RAISE(ABORT, 'verified original metadata is immutable');
END;
CREATE TRIGGER original_files_verified_no_rekey
BEFORE UPDATE ON original_files
WHEN (OLD.sha256 IS NOT NEW.sha256 OR OLD.source IS NOT NEW.source
      OR OLD.relative_path IS NOT NEW.relative_path OR OLD.bytes IS NOT NEW.bytes
      OR OLD.rowid IS NOT NEW.rowid)
 AND EXISTS (
    SELECT 1 FROM original_files f JOIN fit_acquisitions a ON a.sha256=f.sha256
    WHERE f.sha256 IN (OLD.sha256, NEW.sha256) OR f.relative_path=NEW.relative_path
          OR f.rowid=NEW.rowid
)
BEGIN
    SELECT RAISE(ABORT, 'verified original metadata is immutable');
END;
CREATE TRIGGER original_files_verified_no_delete BEFORE DELETE ON original_files
WHEN EXISTS (SELECT 1 FROM fit_acquisitions WHERE sha256=OLD.sha256)
BEGIN
    SELECT RAISE(ABORT, 'verified original metadata is immutable');
END;
CREATE INDEX coros_identity_observations_label_sport
    ON coros_identity_observations(label_id, sport_type);
CREATE INDEX component_acquisitions_raw_coros_label ON component_acquisitions(
    CASE WHEN json_valid(raw_json) THEN json_extract(raw_json, '$.labelId') END
);
CREATE INDEX legacy_fit_state_page ON state(substr(key, 1, 10))
    WHERE substr(key, 1, 10) = 'coros:fit:';
"""
