"""Additive local matching work; acquisition triggers run in the writer's transaction."""

DIRTY = """INSERT INTO match_work(source_id,served)
VALUES ({source},(SELECT coalesce(max(served),0)+1 FROM match_work))
ON CONFLICT(source_id) DO UPDATE SET
    state='pending', attempts=0, pair_cursor=0, pair_through=NULL, reason=NULL,
    evidence_state='pending', input_id=NULL, recheck=0;"""


def _dirty_trigger(name, event, table, source, when=None):
    return (f"CREATE TRIGGER match_dirty_{name} AFTER {event} ON {table} "
            + (f"WHEN {when} " if when else "")
            + f"BEGIN\n{DIRTY.format(source=source)}\n{ADVANCE}\nEND;\n")


ADVANCE = 'UPDATE match_pool SET generation=generation+1 WHERE singleton=1;'


def _pool_trigger(name, event, table, when='1'):
    return (f'CREATE TRIGGER match_pool_{name} AFTER {event} ON {table} '
            f'WHEN {when}\nBEGIN\n{ADVANCE}\nEND;\n')


def generation(db):
    return db.execute('SELECT generation FROM match_pool WHERE singleton=1').fetchone()[0]


MIGRATION_12 = """
CREATE TABLE match_pool (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    generation INTEGER NOT NULL,
    rules_version TEXT,
    refresh_turn INTEGER NOT NULL DEFAULT 0 CHECK(refresh_turn IN (0,1)),
    continue_turn INTEGER NOT NULL DEFAULT 0 CHECK(continue_turn IN (0,1)),
    marker_revision INTEGER NOT NULL DEFAULT 0
);
INSERT INTO match_pool(singleton,generation) VALUES (1,1);
CREATE TABLE match_work (
    source_id INTEGER PRIMARY KEY REFERENCES source_records(id) ON DELETE CASCADE,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN (
        'pending','processing','partial','complete','exhausted')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 3),
    served INTEGER NOT NULL DEFAULT 0,
    generation INTEGER NOT NULL DEFAULT 0,
    recheck INTEGER NOT NULL DEFAULT 0 CHECK(recheck IN (0,1)),
    marker_revision INTEGER,
    pair_cursor INTEGER NOT NULL DEFAULT 0,
    pair_through INTEGER,
    input_id INTEGER,
    evidence_state TEXT NOT NULL DEFAULT 'pending' CHECK (evidence_state IN (
        'pending','detailed','no_current_input','unsupported_fit_timestamp',
        'invalid_evidence','evidence_budget','unverified_fit')),
    reason TEXT CHECK (reason IN (
        'interrupted','pair_page','candidate_cap','attempt_limit','processing_error'))
);
CREATE INDEX match_work_rotation ON match_work(served);
CREATE INDEX match_work_unbuilt ON match_work(source_id)
    WHERE evidence_state='pending' AND state<>'exhausted';
CREATE INDEX match_work_pending ON match_work(served, source_id)
    WHERE state IN ('pending','processing') AND pair_through IS NULL;
CREATE INDEX match_work_continuation ON match_work(served, source_id)
    WHERE state IN ('partial','processing') AND pair_through IS NOT NULL;
CREATE INDEX match_work_refresh ON match_work(generation,served,source_id)
    WHERE state='complete';
CREATE TABLE match_reconcile (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    cursor INTEGER NOT NULL, through_id INTEGER
);
INSERT INTO match_reconcile VALUES (1,0,NULL);
CREATE TABLE match_current_pairs (
    pair_low INTEGER NOT NULL REFERENCES source_records(id),
    pair_high INTEGER NOT NULL REFERENCES source_records(id),
    assessment_id INTEGER NOT NULL REFERENCES match_assessments(id),
    generation INTEGER NOT NULL,
    active INTEGER NOT NULL CHECK(active IN (0,1)),
    PRIMARY KEY (pair_low,pair_high), CHECK (pair_low<pair_high)
);
CREATE INDEX match_current_pairs_page ON match_current_pairs(assessment_id);
CREATE INDEX match_current_pairs_high ON match_current_pairs(pair_high,pair_low);
CREATE INDEX match_history_forward ON match_assessments(source_id,candidate_id);
CREATE INDEX match_history_reverse ON match_assessments(candidate_id,source_id);
CREATE TABLE match_strava_invalidations (
    source_id INTEGER NOT NULL REFERENCES source_records(id) ON DELETE CASCADE,
    component TEXT NOT NULL CHECK(component IN ('detail','streams')),
    through_fetch_id INTEGER NOT NULL,
    PRIMARY KEY(source_id,component)
);
INSERT INTO match_strava_invalidations
SELECT source_id,component,(SELECT coalesce(max(id),0) FROM strava_fetches)
FROM strava_component_jobs WHERE state IN ('blocked','unavailable');
CREATE TRIGGER match_strava_terminal AFTER UPDATE OF state ON strava_component_jobs
WHEN NEW.state IN ('blocked','unavailable') AND NEW.state IS NOT OLD.state
BEGIN
    INSERT INTO match_strava_invalidations
    VALUES (NEW.source_id,NEW.component,(SELECT coalesce(max(id),0) FROM strava_fetches))
    ON CONFLICT(source_id,component) DO UPDATE SET through_fetch_id=excluded.through_fetch_id;
END;
CREATE TRIGGER match_strava_terminal_insert AFTER INSERT ON strava_component_jobs
WHEN NEW.state IN ('blocked','unavailable')
BEGIN
    INSERT INTO match_strava_invalidations
    VALUES (NEW.source_id,NEW.component,(SELECT coalesce(max(id),0) FROM strava_fetches))
    ON CONFLICT(source_id,component) DO UPDATE SET through_fetch_id=excluded.through_fetch_id;
END;
CREATE TRIGGER match_strava_recovered AFTER UPDATE OF fetch_id ON strava_last_good_fetches
BEGIN
    DELETE FROM match_strava_invalidations WHERE source_id=NEW.source_id
        AND component=NEW.component AND through_fetch_id<NEW.fetch_id;
END;
CREATE TRIGGER match_strava_first_good AFTER INSERT ON strava_last_good_fetches
BEGIN
    DELETE FROM match_strava_invalidations WHERE source_id=NEW.source_id
        AND component=NEW.component AND through_fetch_id<NEW.fetch_id;
END;
CREATE VIEW match_strava_head AS
SELECT x.* FROM strava_current_coherent_snapshots x
WHERE NOT EXISTS (SELECT 1 FROM match_strava_invalidations WHERE source_id=x.source_id)
  AND NOT EXISTS (SELECT 1 FROM strava_component_jobs WHERE source_id=x.source_id
                  AND state IN ('blocked','unavailable'));
""" + "".join(_dirty_trigger(*args) for args in (
    ("source_new", "INSERT", "source_records", "NEW.id", "NEW.provider IN ('strava','coros')"),
    ("coros_identity", "UPDATE OF sport, raw_json, external_id", "source_records", "NEW.id",
     "NEW.provider='coros' AND (NEW.sport IS NOT OLD.sport OR "
     "NEW.external_id IS NOT OLD.external_id OR NEW.raw_json IS NOT OLD.raw_json)"),
    ("summary_new", "INSERT", "current_components", "NEW.source_record_id",
     "NEW.component='summary'"),
    ("summary_update", "UPDATE OF acquisition_id", "current_components", "NEW.source_record_id",
     "NEW.component='summary' AND NEW.acquisition_id IS NOT OLD.acquisition_id"),
    ("summary_delete", "DELETE", "current_components", "OLD.source_record_id",
     "OLD.component='summary'"),
    ("strava_new", "INSERT", "strava_last_good_fetches", "NEW.source_id", None),
    ("strava_update", "UPDATE OF fetch_id", "strava_last_good_fetches", "NEW.source_id",
     "NEW.fetch_id IS NOT OLD.fetch_id"),
    ("strava_delete", "DELETE", "strava_last_good_fetches", "OLD.source_id", None),
    ("strava_terminal", "UPDATE OF state", "strava_component_jobs", "NEW.source_id",
     "NEW.state IN ('blocked','unavailable') AND NEW.state IS NOT OLD.state"),
    ("strava_terminal_insert", "INSERT", "strava_component_jobs", "NEW.source_id",
     "NEW.state IN ('blocked','unavailable')"),
    ("fit", "INSERT", "live_fit_source_file_relations", "NEW.source_record_id", None),
    ("identity_owner", "INSERT", "coros_identity_observations",
     "(SELECT source_record_id FROM component_acquisitions WHERE id=NEW.acquisition_id)", None),
    ("identity_claim", "INSERT", "coros_identity_observations",
     "(SELECT id FROM source_records WHERE provider='coros' AND external_id=NEW.label_id)",
     "EXISTS (SELECT 1 FROM source_records WHERE provider='coros' AND external_id=NEW.label_id)"),
    ("fit_terminal", "UPDATE OF state", "coros_fit_jobs", "NEW.source_id",
     "NEW.state IS NOT OLD.state AND (NEW.state='blocked' OR OLD.state='blocked')"),
)) + ''.join(_pool_trigger(*args) for args in (
    ('link_insert', 'INSERT', 'source_links'),
    ('link_delete', 'DELETE', 'source_links'),
    ('link_update', 'UPDATE OF activity_id,source_record_id', 'source_links',
     'NEW.activity_id IS NOT OLD.activity_id OR NEW.source_record_id IS NOT OLD.source_record_id'),
    ('normalize', 'INSERT', 'normalized_evidence_versions'),
    ('legacy_summary', 'INSERT', 'component_acquisitions', "NEW.component='legacy_summary'"),
)) + ''.join(
    f'''CREATE TRIGGER match_marker_{name} AFTER {event} ON state
    WHEN {predicate}
    BEGIN
        UPDATE match_pool SET generation=generation+1, marker_revision=marker_revision+1
        WHERE singleton=1;
    END;
''' for name, event, predicate in (
        ('insert', 'INSERT', "NEW.key GLOB 'coros:fit:*'"),
        ('update', 'UPDATE OF key,value_json',
         "(NEW.key GLOB 'coros:fit:*' OR OLD.key GLOB 'coros:fit:*') "
         'AND (NEW.key IS NOT OLD.key OR NEW.value_json IS NOT OLD.value_json)'),
        ('delete', 'DELETE', "OLD.key GLOB 'coros:fit:*'"),
    )
)
