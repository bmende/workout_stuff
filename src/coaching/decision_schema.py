"""Additive lifecycle state and append-only local review history."""

MIGRATION_11 = """
CREATE TABLE match_review_identity (
    id INTEGER PRIMARY KEY CHECK (id=1),
    nonce TEXT NOT NULL CHECK (length(nonce)=64)
);
INSERT INTO match_review_identity VALUES (1, lower(hex(randomblob(32))));
CREATE UNIQUE INDEX match_link_membership ON source_links(source_record_id, activity_id);
CREATE TABLE canonical_lifecycle (
    activity_id INTEGER PRIMARY KEY CHECK (activity_id>0) REFERENCES activities(id),
    origin TEXT NOT NULL CHECK (origin IN ('standalone', 'match')),
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    primary_source_id INTEGER CHECK (typeof(primary_source_id)='integer' AND primary_source_id>0
                                     OR primary_source_id IS NULL),
    provenance_json TEXT NOT NULL,
    CHECK (active=1 OR (origin='match' AND primary_source_id IS NULL)),
    CHECK (origin<>'match' OR active=0 OR primary_source_id IS NOT NULL),
    FOREIGN KEY (primary_source_id, activity_id)
        REFERENCES source_links(source_record_id, activity_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE match_decisions (
    id INTEGER PRIMARY KEY CHECK (id>0),
    action TEXT NOT NULL CHECK (action IN ('confirm', 'reject', 'unlink', 'primary')),
    assessment_id INTEGER REFERENCES match_assessments(id),
    pair_low INTEGER REFERENCES source_records(id),
    pair_high INTEGER REFERENCES source_records(id),
    evidence_key TEXT,
    subject_id INTEGER NOT NULL CHECK (typeof(subject_id)='integer' AND subject_id>0),
    activity_id INTEGER REFERENCES activities(id),
    option_source_id INTEGER REFERENCES source_records(id),
    preview_token TEXT NOT NULL UNIQUE CHECK (length(preview_token)=64
        AND preview_token NOT GLOB '*[^0-9a-f]*'),
    reviewed_json TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    CHECK (activity_id IS NULL OR (typeof(activity_id)='integer' AND activity_id>0)),
    CHECK (option_source_id IS NULL OR (typeof(option_source_id)='integer' AND option_source_id>0)),
    CHECK ((action='reject') = (activity_id IS NULL)),
    CHECK (
        (action IN ('confirm', 'reject') AND assessment_id IS subject_id
            AND typeof(pair_low)='integer' AND typeof(pair_high)='integer'
            AND pair_low>0 AND pair_high>pair_low
            AND typeof(evidence_key)='text' AND length(evidence_key)=128
            AND evidence_key NOT GLOB '*[^0-9a-f]*')
        OR (action IN ('unlink', 'primary') AND assessment_id IS NULL
            AND pair_low IS NULL AND pair_high IS NULL AND evidence_key IS NULL)
    ),
    CHECK (action<>'reject' OR option_source_id IS NULL),
    CHECK (action<>'confirm' OR option_source_id IS NULL
            OR option_source_id IN (pair_low, pair_high)),
    CHECK (action<>'unlink' OR option_source_id IS NOT subject_id),
    CHECK (action<>'primary' OR (subject_id=activity_id AND option_source_id IS NOT NULL))
);
CREATE INDEX match_decision_rejections ON match_decisions(pair_low, pair_high, id)
    WHERE action='reject';
CREATE INDEX match_decision_unlinks ON match_decisions(subject_id, id) WHERE action='unlink';
CREATE INDEX match_decision_canonical ON match_decisions(activity_id, id);
CREATE TRIGGER match_assessment_positive_pair BEFORE INSERT ON match_assessments
WHEN typeof(NEW.source_id)<>'integer' OR NEW.source_id<=0
  OR typeof(NEW.candidate_id)<>'integer' OR NEW.candidate_id<=0
BEGIN
    SELECT RAISE(ABORT, 'invalid match assessment source IDs');
END;
CREATE TRIGGER match_decision_insert_guard BEFORE INSERT ON match_decisions
WHEN EXISTS (SELECT 1 FROM match_decisions WHERE id=NEW.id OR preview_token=NEW.preview_token)
BEGIN
    SELECT RAISE(ABORT, 'match decision is immutable');
END;
-- For unlink, this trigger checks the state after deletion, not prior membership.
-- The guarded service verifies the exact prior link and writes its receipt atomically.
-- These SQL checks do not authenticate tokens or reviewed values.
CREATE TRIGGER match_decision_validate_roles BEFORE INSERT ON match_decisions
WHEN (NEW.action IN ('confirm', 'reject') AND NOT EXISTS (
    SELECT 1 FROM match_assessments a WHERE a.id=NEW.assessment_id
      AND min(a.source_id, a.candidate_id)=NEW.pair_low
      AND max(a.source_id, a.candidate_id)=NEW.pair_high
      AND NEW.evidence_key=CASE WHEN a.source_id<a.candidate_id
           THEN a.source_fingerprint || a.candidate_fingerprint
           ELSE a.candidate_fingerprint || a.source_fingerprint END
)) OR (NEW.action='confirm' AND (
    NOT EXISTS (SELECT 1 FROM source_links WHERE source_record_id=NEW.pair_low
                AND activity_id=NEW.activity_id)
    OR NOT EXISTS (SELECT 1 FROM source_links WHERE source_record_id=NEW.pair_high
                   AND activity_id=NEW.activity_id)
)) OR (NEW.action='unlink' AND (
    NOT EXISTS (SELECT 1 FROM source_records WHERE id=NEW.subject_id)
    OR EXISTS (SELECT 1 FROM source_links WHERE source_record_id=NEW.subject_id)
)) OR (NEW.option_source_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM canonical_lifecycle WHERE activity_id=NEW.activity_id
      AND active=1 AND primary_source_id=NEW.option_source_id
))
BEGIN
    SELECT RAISE(ABORT, 'invalid match decision roles');
END;
CREATE TRIGGER match_decision_no_update BEFORE UPDATE ON match_decisions
BEGIN
    SELECT RAISE(ABORT, 'match decision is immutable');
END;
CREATE TRIGGER match_decision_no_delete BEFORE DELETE ON match_decisions
BEGIN
    SELECT RAISE(ABORT, 'match decision is immutable');
END;
CREATE TRIGGER match_link_no_reassign BEFORE UPDATE ON source_links
WHEN NEW.source_record_id IS NOT OLD.source_record_id OR NEW.activity_id IS NOT OLD.activity_id
BEGIN
    SELECT RAISE(ABORT, 'source link cannot be reassigned');
END;
CREATE TRIGGER match_link_insert_guard BEFORE INSERT ON source_links
WHEN EXISTS (SELECT 1 FROM source_links WHERE source_record_id=NEW.source_record_id)
  OR NEW.source_record_id<=0 OR typeof(NEW.activity_id)<>'integer' OR NEW.activity_id<=0
  OR EXISTS (SELECT 1 FROM canonical_lifecycle WHERE activity_id=NEW.activity_id AND active=0)
BEGIN
    SELECT RAISE(ABORT, 'invalid or duplicate source link');
END;
CREATE TRIGGER canonical_lifecycle_insert_guard BEFORE INSERT ON canonical_lifecycle
WHEN EXISTS (SELECT 1 FROM canonical_lifecycle WHERE activity_id=NEW.activity_id)
  OR (NEW.active=0 AND EXISTS (SELECT 1 FROM source_links WHERE activity_id=NEW.activity_id))
BEGIN
    SELECT RAISE(ABORT, 'invalid or duplicate canonical lifecycle');
END;
CREATE TRIGGER canonical_lifecycle_update_guard BEFORE UPDATE ON canonical_lifecycle
WHEN NEW.activity_id IS NOT OLD.activity_id OR NEW.origin IS NOT OLD.origin
  OR (OLD.active=0 AND NEW.active IS NOT OLD.active)
  OR (NEW.active=0 AND EXISTS (SELECT 1 FROM source_links WHERE activity_id=NEW.activity_id))
BEGIN
    SELECT RAISE(ABORT, 'invalid canonical lifecycle transition');
END;
CREATE TRIGGER canonical_lifecycle_no_delete BEFORE DELETE ON canonical_lifecycle
BEGIN
    SELECT RAISE(ABORT, 'canonical lifecycle must be retained');
END;
"""
