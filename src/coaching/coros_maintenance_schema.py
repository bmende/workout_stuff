"""Schema 13: explicit FIT refreshes and current verified FIT selection."""

from .match_work_schema import _dirty_trigger

MIGRATION_13 = """
CREATE UNIQUE INDEX live_fit_intents_source_id ON live_fit_intents(source_record_id,id);
CREATE INDEX live_fit_intents_sha256 ON live_fit_intents(sha256);
CREATE UNIQUE INDEX live_fit_completions_source
    ON live_fit_intent_completions(source_record_id,intent_id,sha256);
CREATE TABLE coros_fit_refreshes (
    id INTEGER PRIMARY KEY CHECK (id > 0),
    source_id INTEGER NOT NULL REFERENCES coros_fit_jobs(source_id),
    started_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','requested','deferred','failed','completed')),
    reason TEXT,
    intent_id INTEGER UNIQUE,
    FOREIGN KEY (source_id,intent_id) REFERENCES live_fit_intents(source_record_id,id)
);
CREATE INDEX coros_fit_refreshes_source ON coros_fit_refreshes(source_id, id DESC);
ALTER TABLE live_fit_intents ADD COLUMN refresh_id INTEGER REFERENCES coros_fit_refreshes(id);
CREATE UNIQUE INDEX live_fit_intents_refresh ON live_fit_intents(refresh_id);
CREATE TRIGGER coros_fit_refresh_no_replace BEFORE INSERT ON coros_fit_refreshes
WHEN NEW.intent_id IS NOT NULL OR EXISTS (SELECT 1 FROM coros_fit_refreshes WHERE id=NEW.id)
BEGIN
    SELECT RAISE(ABORT, 'invalid or duplicate FIT refresh');
END;
CREATE TRIGGER coros_fit_refresh_no_rebind BEFORE UPDATE ON coros_fit_refreshes
WHEN NEW.id IS NOT OLD.id OR NEW.source_id IS NOT OLD.source_id OR (
    NEW.intent_id IS NOT OLD.intent_id AND (OLD.intent_id IS NOT NULL OR NOT EXISTS (
        SELECT 1 FROM live_fit_intents WHERE id=NEW.intent_id AND refresh_id=OLD.id
            AND source_record_id=OLD.source_id
    ))
)
BEGIN
    SELECT RAISE(ABORT, 'FIT refresh binding is immutable');
END;
CREATE TRIGGER coros_fit_refresh_no_delete BEFORE DELETE ON coros_fit_refreshes
BEGIN
    SELECT RAISE(ABORT, 'FIT refresh history is retained');
END;
CREATE TRIGGER live_fit_intent_check_refresh BEFORE INSERT ON live_fit_intents
WHEN NEW.refresh_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM coros_fit_refreshes WHERE id=NEW.refresh_id AND source_id=NEW.source_record_id
        AND state='requested' AND intent_id IS NULL
)
BEGIN
    SELECT RAISE(ABORT, 'invalid FIT refresh intent');
END;
CREATE TRIGGER live_fit_intent_bind_refresh AFTER INSERT ON live_fit_intents
WHEN NEW.refresh_id IS NOT NULL
BEGIN
    UPDATE coros_fit_refreshes SET intent_id=NEW.id WHERE id=NEW.refresh_id;
END;
CREATE TABLE live_fit_current (
    source_id INTEGER PRIMARY KEY,
    sha256 TEXT NOT NULL,
    intent_id INTEGER,
    FOREIGN KEY (source_id,intent_id,sha256)
        REFERENCES live_fit_intent_completions(source_record_id,intent_id,sha256),
    FOREIGN KEY (source_id,sha256)
        REFERENCES live_fit_source_file_relations(source_record_id,sha256)
);
INSERT INTO live_fit_current
SELECT c.source_record_id,c.sha256,c.intent_id FROM live_fit_intent_completions c
WHERE c.intent_id=(SELECT max(x.intent_id) FROM live_fit_intent_completions x
                   WHERE x.source_record_id=c.source_record_id);
-- Carry forward acquisitions that predate intent tracking.
INSERT INTO live_fit_current
SELECT r.source_record_id,r.sha256,NULL FROM live_fit_source_file_relations r
WHERE NOT EXISTS (SELECT 1 FROM live_fit_current h WHERE h.source_id=r.source_record_id)
  AND r.acquisition_id=(SELECT max(x.id) FROM live_fit_acquisitions x
                        WHERE x.source_record_id=r.source_record_id);
CREATE TRIGGER live_fit_select_completion AFTER INSERT ON live_fit_intent_completions
BEGIN
    INSERT INTO live_fit_current VALUES (NEW.source_record_id,NEW.sha256,NEW.intent_id)
    ON CONFLICT(source_id) DO UPDATE SET sha256=excluded.sha256,intent_id=excluded.intent_id
    WHERE live_fit_current.intent_id IS NULL OR excluded.intent_id>live_fit_current.intent_id;
END;
DROP TRIGGER match_dirty_fit;
-- Revisit already-processed sources if migration selected a different acquisition.
UPDATE match_work SET state='pending', attempts=0, pair_cursor=0, pair_through=NULL,
    reason=NULL, evidence_state='pending', input_id=NULL, recheck=0
WHERE source_id IN (
    SELECT h.source_id FROM live_fit_current h JOIN live_fit_source_file_relations r
      ON r.source_record_id=h.source_id AND r.sha256=h.sha256
    WHERE r.acquisition_id<>(SELECT max(a.id) FROM live_fit_acquisitions a
                             WHERE a.source_record_id=h.source_id)
);
UPDATE match_pool SET generation=generation+1 WHERE EXISTS (
    SELECT 1 FROM live_fit_current h JOIN live_fit_source_file_relations r
      ON r.source_record_id=h.source_id AND r.sha256=h.sha256
    WHERE r.acquisition_id<>(SELECT max(a.id) FROM live_fit_acquisitions a
                             WHERE a.source_record_id=h.source_id)
);
""" + _dirty_trigger('fit_current_insert', 'INSERT', 'live_fit_current', 'NEW.source_id') + (
    _dirty_trigger('fit_current_update', 'UPDATE OF sha256', 'live_fit_current', 'NEW.source_id',
                   'NEW.sha256 IS NOT OLD.sha256')
)


def has_current_fit(db):
    return db.execute('SELECT 1 FROM schema_migrations WHERE version=13').fetchone() is not None
