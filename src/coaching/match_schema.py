"""Additive storage for review-only, immutable match assessments."""

def _julian(field):
    # Reject SQLite's special dynamic dates (e.g. 'now') in deterministic indexes.
    return f"julianday(CASE WHEN {field} GLOB '[0-9][0-9][0-9][0-9]-*' THEN {field} END)"


SUMMARY_START = _julian(
    "(CASE WHEN evidence_schema_version=1 AND json_valid(evidence_json) "
    "THEN json_extract(evidence_json, '$.started_at_utc') END)"
)
SUMMARY_ROLE = """((component='summary' AND status='success')
                  OR (component='legacy_summary' AND status='evidence_only'))"""
NORMALIZED_START = _julian(
    "(CASE WHEN json_valid(evidence_json) THEN json_extract(evidence_json, "
    "'$.matching.start_utc') END)"
)

MIGRATION_10 = f"""
CREATE INDEX match_summary_start ON component_acquisitions({SUMMARY_START}, source_record_id)
    WHERE {SUMMARY_ROLE};
CREATE INDEX match_link_activity ON source_links(activity_id, source_record_id);
CREATE INDEX match_strava_input ON normalized_evidence_versions(source_id, strava_snapshot_id, id);
CREATE INDEX match_coro_input
    ON normalized_evidence_versions(source_id, coros_fit_acquisition_id, id);
CREATE INDEX match_coro_acquisition ON live_fit_acquisitions(source_record_id, id);
CREATE INDEX match_summary_input ON component_acquisitions(source_record_id, component, id)
    WHERE status='evidence_only';
CREATE INDEX match_strava_start ON normalized_evidence_versions(
    {NORMALIZED_START}, source_id
) WHERE strava_snapshot_id IS NOT NULL;
CREATE INDEX match_coro_start ON normalized_evidence_versions(
    {NORMALIZED_START}, source_id
) WHERE coros_fit_acquisition_id IS NOT NULL;
CREATE TABLE match_assessments (
    id INTEGER PRIMARY KEY CHECK (id>0),
    source_id INTEGER NOT NULL REFERENCES source_records(id),
    candidate_id INTEGER NOT NULL REFERENCES source_records(id),
    source_normalized_id INTEGER REFERENCES normalized_evidence_versions(id),
    candidate_normalized_id INTEGER REFERENCES normalized_evidence_versions(id),
    source_summary_id INTEGER REFERENCES component_acquisitions(id),
    candidate_summary_id INTEGER REFERENCES component_acquisitions(id),
    source_fingerprint TEXT NOT NULL CHECK (length(source_fingerprint)=64),
    candidate_fingerprint TEXT NOT NULL CHECK (length(candidate_fingerprint)=64),
    rules_version TEXT NOT NULL,
    assessment_key TEXT NOT NULL UNIQUE CHECK (length(assessment_key)=64),
    result_json TEXT NOT NULL,
    CHECK (source_id<>candidate_id)
);
CREATE INDEX match_assessment_source ON match_assessments(source_id, id);
CREATE INDEX match_assessment_candidate ON match_assessments(candidate_id, id);
CREATE TRIGGER match_assessment_insert_guard BEFORE INSERT ON match_assessments
WHEN EXISTS (SELECT 1 FROM match_assessments WHERE id=NEW.id OR assessment_key=NEW.assessment_key)
 OR NOT EXISTS (SELECT 1 FROM source_records a, source_records b
                WHERE a.id=NEW.source_id AND b.id=NEW.candidate_id
                  AND ((a.provider='strava' AND b.provider='coros')
                    OR (a.provider='coros' AND b.provider='strava')))
 OR (NEW.source_normalized_id IS NOT NULL AND NOT EXISTS (
     SELECT 1 FROM normalized_evidence_versions
     WHERE id=NEW.source_normalized_id AND source_id=NEW.source_id))
 OR (NEW.candidate_normalized_id IS NOT NULL AND NOT EXISTS (
     SELECT 1 FROM normalized_evidence_versions
     WHERE id=NEW.candidate_normalized_id AND source_id=NEW.candidate_id))
 OR (NEW.source_summary_id IS NOT NULL AND NOT EXISTS (
     SELECT 1 FROM component_acquisitions WHERE id=NEW.source_summary_id
     AND source_record_id=NEW.source_id AND {SUMMARY_ROLE}))
 OR (NEW.candidate_summary_id IS NOT NULL AND NOT EXISTS (
     SELECT 1 FROM component_acquisitions WHERE id=NEW.candidate_summary_id
     AND source_record_id=NEW.candidate_id AND {SUMMARY_ROLE}))
BEGIN
    SELECT RAISE(ABORT, 'invalid or duplicate match assessment');
END;
CREATE TRIGGER match_assessment_no_update BEFORE UPDATE ON match_assessments
BEGIN
    SELECT RAISE(ABORT, 'match assessment is immutable');
END;
CREATE TRIGGER match_assessment_no_delete BEFORE DELETE ON match_assessments
BEGIN
    SELECT RAISE(ABORT, 'match assessment is immutable');
END;
CREATE TRIGGER match_source_no_rekey BEFORE UPDATE ON source_records
WHEN (NEW.id IS NOT OLD.id OR NEW.provider IS NOT OLD.provider
      OR NEW.external_id IS NOT OLD.external_id)
 AND (EXISTS (SELECT 1 FROM match_assessments WHERE source_id=OLD.id)
   OR EXISTS (SELECT 1 FROM match_assessments WHERE candidate_id=OLD.id))
BEGIN
    SELECT RAISE(ABORT, 'assessed source identity is immutable');
END;
CREATE TRIGGER match_source_no_replace BEFORE INSERT ON source_records
WHEN EXISTS (
    SELECT 1 FROM source_records s WHERE ((NEW.id<>-1 AND NEW.id=s.id)
        OR (NEW.provider=s.provider AND NEW.external_id=s.external_id))
    AND (EXISTS (SELECT 1 FROM match_assessments WHERE source_id=s.id)
      OR EXISTS (SELECT 1 FROM match_assessments WHERE candidate_id=s.id))
)
BEGIN
    SELECT RAISE(ABORT, 'assessed source identity is immutable');
END;
"""
