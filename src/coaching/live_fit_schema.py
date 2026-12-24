"""Additive storage for live COROS FIT evidence; schema-3 evidence stays intact."""

MIGRATION_4 = """
CREATE TABLE live_fit_acquisitions (
    id INTEGER PRIMARY KEY,
    source_record_id INTEGER NOT NULL REFERENCES source_records(id),
    sha256 TEXT NOT NULL REFERENCES original_files(sha256),
    label_id TEXT NOT NULL,
    sport_type TEXT NOT NULL,
    verified_at TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    tool TEXT NOT NULL CHECK (
        tool IN ('downloadActivityFitFiles', 'queryActivityFitFileDownloadUrls')
    ),
    delivery TEXT NOT NULL CHECK (delivery IN ('blob', 'url')),
    response_sha256 TEXT NOT NULL,
    response_path TEXT NOT NULL,
    UNIQUE (source_record_id, sha256),
    UNIQUE (source_record_id, sha256, id)
);
CREATE INDEX live_fit_acquisitions_sha256 ON live_fit_acquisitions(sha256);
CREATE TABLE live_fit_source_file_relations (
    source_record_id INTEGER NOT NULL REFERENCES source_records(id),
    sha256 TEXT NOT NULL REFERENCES original_files(sha256),
    acquisition_id INTEGER NOT NULL,
    PRIMARY KEY (source_record_id, sha256),
    FOREIGN KEY (source_record_id, sha256, acquisition_id)
        REFERENCES live_fit_acquisitions(source_record_id, sha256, id)
);
CREATE TRIGGER live_fit_acquisition_insert_guard BEFORE INSERT ON live_fit_acquisitions
WHEN EXISTS (
    SELECT 1 FROM live_fit_acquisitions
    WHERE (NEW.id<>-1 AND id=NEW.id)
       OR (source_record_id=NEW.source_record_id AND sha256=NEW.sha256)
) OR NOT EXISTS (
    SELECT 1 FROM source_records WHERE id=NEW.source_record_id AND provider='coros'
       AND external_id=NEW.label_id AND sport=NEW.sport_type
)
BEGIN
    SELECT RAISE(ABORT, 'invalid or duplicate live FIT acquisition');
END;
CREATE TRIGGER live_fit_acquisition_id_guard AFTER INSERT ON live_fit_acquisitions
WHEN NEW.id<=0
BEGIN
    SELECT RAISE(ABORT, 'invalid live FIT acquisition ID');
END;
CREATE TRIGGER live_fit_acquisition_no_update BEFORE UPDATE ON live_fit_acquisitions
BEGIN
    SELECT RAISE(ABORT, 'live FIT acquisition is immutable');
END;
CREATE TRIGGER live_fit_acquisition_no_delete BEFORE DELETE ON live_fit_acquisitions
BEGIN
    SELECT RAISE(ABORT, 'live FIT acquisition is immutable');
END;
CREATE TRIGGER live_fit_relation_no_replace BEFORE INSERT ON live_fit_source_file_relations
WHEN EXISTS (
    SELECT 1 FROM live_fit_source_file_relations
    WHERE source_record_id=NEW.source_record_id AND sha256=NEW.sha256
)
BEGIN
    SELECT RAISE(ABORT, 'live FIT relation is immutable');
END;
CREATE TRIGGER live_fit_relation_no_update BEFORE UPDATE ON live_fit_source_file_relations
BEGIN
    SELECT RAISE(ABORT, 'live FIT relation is immutable');
END;
CREATE TRIGGER live_fit_relation_no_delete BEFORE DELETE ON live_fit_source_file_relations
BEGIN
    SELECT RAISE(ABORT, 'live FIT relation is immutable');
END;
CREATE TRIGGER source_records_live_fit_no_replace BEFORE INSERT ON source_records
WHEN EXISTS (
    SELECT 1 FROM source_records s JOIN live_fit_acquisitions a ON a.source_record_id=s.id
    WHERE (NEW.id<>-1 AND s.id=NEW.id)
       OR (s.provider=NEW.provider AND s.external_id=NEW.external_id)
)
BEGIN
    SELECT RAISE(ABORT, 'live FIT source identity is immutable');
END;
CREATE TRIGGER source_records_live_fit_no_rekey BEFORE UPDATE ON source_records
WHEN (OLD.id IS NOT NEW.id OR OLD.provider IS NOT NEW.provider
       OR OLD.external_id IS NOT NEW.external_id)
 AND EXISTS (
    SELECT 1 FROM source_records s JOIN live_fit_acquisitions a ON a.source_record_id=s.id
    WHERE s.id IN (OLD.id, NEW.id) OR (s.provider=NEW.provider AND s.external_id=NEW.external_id)
 )
BEGIN
    SELECT RAISE(ABORT, 'live FIT source identity is immutable');
END;
CREATE TRIGGER source_records_live_fit_no_delete BEFORE DELETE ON source_records
WHEN EXISTS (SELECT 1 FROM live_fit_acquisitions WHERE source_record_id=OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'live FIT source identity is immutable');
END;
CREATE TRIGGER original_files_live_fit_no_replace BEFORE INSERT ON original_files
WHEN EXISTS (
    SELECT 1 FROM original_files f JOIN live_fit_acquisitions a ON a.sha256=f.sha256
    WHERE f.sha256=NEW.sha256 OR f.relative_path=NEW.relative_path
       OR (NEW.rowid<>-1 AND f.rowid=NEW.rowid)
)
BEGIN
    SELECT RAISE(ABORT, 'live FIT original metadata is immutable');
END;
CREATE TRIGGER original_files_live_fit_no_rekey BEFORE UPDATE ON original_files
WHEN (OLD.sha256 IS NOT NEW.sha256 OR OLD.source IS NOT NEW.source
       OR OLD.relative_path IS NOT NEW.relative_path OR OLD.bytes IS NOT NEW.bytes
       OR OLD.rowid IS NOT NEW.rowid)
 AND EXISTS (
    SELECT 1 FROM original_files f JOIN live_fit_acquisitions a ON a.sha256=f.sha256
    WHERE f.sha256 IN (OLD.sha256, NEW.sha256) OR f.relative_path=NEW.relative_path
       OR f.rowid=NEW.rowid
 )
BEGIN
    SELECT RAISE(ABORT, 'live FIT original metadata is immutable');
END;
CREATE TRIGGER original_files_live_fit_no_delete BEFORE DELETE ON original_files
WHEN EXISTS (SELECT 1 FROM live_fit_acquisitions WHERE sha256=OLD.sha256)
BEGIN
    SELECT RAISE(ABORT, 'live FIT original metadata is immutable');
END;
"""

MIGRATION_5 = """
CREATE TABLE live_fit_intents (
    id INTEGER PRIMARY KEY CHECK (id>0),
    source_record_id INTEGER NOT NULL REFERENCES source_records(id),
    provider TEXT NOT NULL CHECK (provider='coros'),
    label_id TEXT NOT NULL,
    sport_type TEXT NOT NULL,
    source_snapshot TEXT NOT NULL CHECK (length(source_snapshot)=64),
    sha256 TEXT NOT NULL CHECK (length(sha256)=64),
    bytes INTEGER NOT NULL CHECK (typeof(bytes)='integer' AND bytes BETWEEN 1 AND 50000000),
    parser_version TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    tool TEXT NOT NULL CHECK (
        tool IN ('downloadActivityFitFiles', 'queryActivityFitFileDownloadUrls')
    ),
    delivery_proof TEXT NOT NULL CHECK (delivery_proof IN ('base64-v1', 'approved-https-v1')),
    response_sha256 TEXT NOT NULL CHECK (length(response_sha256)=64),
    response_path TEXT NOT NULL,
    request_sha256 TEXT NOT NULL CHECK (length(request_sha256)=64),
    url_sha256 TEXT CHECK (length(url_sha256)=64),
    final_url_sha256 TEXT CHECK (length(final_url_sha256)=64),
    CHECK ((delivery_proof='base64-v1' AND url_sha256 IS NULL AND final_url_sha256 IS NULL)
        OR (delivery_proof='approved-https-v1' AND url_sha256 IS NOT NULL
            AND final_url_sha256 IS NOT NULL)),
    UNIQUE (source_record_id, sha256, id)
);
CREATE INDEX live_fit_intents_source ON live_fit_intents(source_record_id);
CREATE TABLE live_fit_intent_completions (
    intent_id INTEGER PRIMARY KEY,
    source_record_id INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    FOREIGN KEY (source_record_id, sha256, intent_id)
        REFERENCES live_fit_intents(source_record_id, sha256, id),
    FOREIGN KEY (source_record_id, sha256)
        REFERENCES live_fit_source_file_relations(source_record_id, sha256)
);
CREATE TRIGGER live_fit_intent_insert_guard BEFORE INSERT ON live_fit_intents
WHEN EXISTS (SELECT 1 FROM live_fit_intents WHERE id=NEW.id) OR NOT EXISTS (
    SELECT 1 FROM source_records WHERE id=NEW.source_record_id AND provider=NEW.provider
        AND external_id=NEW.label_id AND sport=NEW.sport_type
)
BEGIN
    SELECT RAISE(ABORT, 'invalid or duplicate FIT intent');
END;
CREATE TRIGGER live_fit_intent_no_update BEFORE UPDATE ON live_fit_intents
BEGIN
    SELECT RAISE(ABORT, 'FIT intent is immutable');
END;
CREATE TRIGGER live_fit_intent_no_delete BEFORE DELETE ON live_fit_intents
BEGIN
    SELECT RAISE(ABORT, 'FIT intent is immutable');
END;
CREATE TRIGGER live_fit_intent_completion_no_replace BEFORE INSERT ON live_fit_intent_completions
WHEN EXISTS (SELECT 1 FROM live_fit_intent_completions WHERE intent_id=NEW.intent_id)
BEGIN
    SELECT RAISE(ABORT, 'FIT intent completion is immutable');
END;
CREATE TRIGGER live_fit_intent_completion_no_update BEFORE UPDATE ON live_fit_intent_completions
BEGIN
    SELECT RAISE(ABORT, 'FIT intent completion is immutable');
END;
CREATE TRIGGER live_fit_intent_completion_no_delete BEFORE DELETE ON live_fit_intent_completions
BEGIN
    SELECT RAISE(ABORT, 'FIT intent completion is immutable');
END;
CREATE TRIGGER source_records_fit_intent_no_replace BEFORE INSERT ON source_records
WHEN EXISTS (
    SELECT 1 FROM source_records s JOIN live_fit_intents i ON i.source_record_id=s.id
    WHERE (NEW.id<>-1 AND s.id=NEW.id)
       OR (s.provider=NEW.provider AND s.external_id=NEW.external_id)
)
BEGIN
    SELECT RAISE(ABORT, 'FIT intent source key is immutable');
END;
CREATE TRIGGER source_records_fit_intent_no_rekey BEFORE UPDATE ON source_records
WHEN (OLD.id IS NOT NEW.id OR OLD.provider IS NOT NEW.provider
       OR OLD.external_id IS NOT NEW.external_id)
  AND EXISTS (
    SELECT 1 FROM source_records s JOIN live_fit_intents i ON i.source_record_id=s.id
    WHERE s.id IN (OLD.id, NEW.id) OR (s.provider=NEW.provider AND s.external_id=NEW.external_id)
  )
BEGIN
    SELECT RAISE(ABORT, 'FIT intent source key is immutable');
END;
CREATE TRIGGER source_records_fit_intent_no_delete BEFORE DELETE ON source_records
WHEN EXISTS (SELECT 1 FROM live_fit_intents WHERE source_record_id=OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'FIT intent source key is immutable');
END;
"""

# Existing intent immutability triggers also cover this provenance.
_UTC_SECONDS = '[0-9]' * 4 + '-' + '[0-9]' * 2 + '-' + '[0-9]' * 2 + 'T' + ':'.join(
    ['[0-9]' * 2] * 3,
)
MIGRATION_15 = f"""
ALTER TABLE coros_fit_jobs ADD COLUMN request_observation_id TEXT CHECK (
    request_observation_id IS NULL OR (
        length(request_observation_id)=32 AND request_observation_id NOT GLOB '*[^0-9a-f]*'
    )
);
ALTER TABLE live_fit_intents ADD COLUMN reprocess_provenance_json TEXT;
CREATE TRIGGER live_fit_reprocess_validate BEFORE INSERT ON live_fit_intents
WHEN NEW.reprocess_provenance_json IS NOT NULL
BEGIN
    SELECT CASE
        WHEN typeof(NEW.reprocess_provenance_json)!='text'
          OR length(CAST(NEW.reprocess_provenance_json AS BLOB))>512
          OR NOT json_valid(NEW.reprocess_provenance_json)
        THEN RAISE(ABORT, 'invalid FIT replay provenance')
    END;
    SELECT CASE WHEN NOT EXISTS (
        SELECT 1 FROM (
            SELECT json_extract(NEW.reprocess_provenance_json,'$.kind') AS kind,
                   json_extract(NEW.reprocess_provenance_json,'$.fetched_at_epoch_seconds')
                       AS fetched,
                   json_extract(NEW.reprocess_provenance_json,'$.processed_at') AS processed,
                   json_extract(NEW.reprocess_provenance_json,'$.observation_ref') AS observation
        ) WHERE NEW.delivery_proof='base64-v1' AND NEW.refresh_id IS NULL
          AND json_type(NEW.reprocess_provenance_json)='object'
          AND (SELECT count(*) FROM json_each(NEW.reprocess_provenance_json))=4
          AND (SELECT count(DISTINCT key) FROM json_each(NEW.reprocess_provenance_json))=4
          AND kind='retained_response'
          AND json_type(NEW.reprocess_provenance_json,'$.fetched_at_epoch_seconds')='integer'
          AND typeof(fetched)='integer' AND fetched BETWEEN 0 AND 253402300799
          AND NEW.acquired_at=strftime('%Y-%m-%dT%H:%M:%S+00:00',fetched,'unixepoch')
          AND typeof(processed)='text' AND length(CAST(processed AS BLOB))=32
          AND processed GLOB '{_UTC_SECONDS}.{'[0-9]' * 6}+00:00'
          AND substr(processed,1,4)!='0000'
          AND substr(processed,1,19)=strftime(
              '%Y-%m-%dT%H:%M:%S',substr(processed,1,19),'+0 seconds'
          )
          AND typeof(observation)='text' AND (
              (observation='legacy:' || NEW.response_sha256
               AND substr(NEW.response_path,-22)='-' || substr(NEW.response_sha256,1,16) || '.json')
              OR (length(CAST(observation AS BLOB))=32 AND observation NOT GLOB '*[^0-9a-f]*'
               AND substr(NEW.response_path,-55)='-' || substr(NEW.response_sha256,1,16)
                   || '-' || observation || '.json')
          )
    ) THEN RAISE(ABORT, 'invalid FIT replay provenance') END;
END;
"""
