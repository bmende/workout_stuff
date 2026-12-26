"""Default-off settings and immutable provenance for automatic decisions."""

MIGRATION_16 = """
CREATE TABLE auto_link_settings (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    enabled INTEGER NOT NULL DEFAULT 0 CHECK(enabled IN (0,1)),
    reconcile_after INTEGER NOT NULL DEFAULT 0,
    reconcile_complete_through INTEGER NOT NULL DEFAULT 0,
    reconcile_through INTEGER
);
INSERT INTO auto_link_settings(singleton) VALUES (1);
CREATE TABLE auto_link_audit (
    decision_id INTEGER PRIMARY KEY REFERENCES match_decisions(id),
    assessment_id INTEGER NOT NULL REFERENCES match_assessments(id),
    activity_id INTEGER NOT NULL REFERENCES activities(id),
    primary_source_id INTEGER NOT NULL REFERENCES source_records(id),
    policy_version TEXT NOT NULL,
    corroboration_json TEXT NOT NULL,
    canonical_json TEXT NOT NULL
);
CREATE TABLE auto_link_undos (
    decision_id INTEGER PRIMARY KEY REFERENCES auto_link_audit(decision_id),
    unlink_nonprimary_id INTEGER NOT NULL UNIQUE REFERENCES match_decisions(id),
    unlink_primary_id INTEGER NOT NULL UNIQUE REFERENCES match_decisions(id),
    source_low INTEGER NOT NULL REFERENCES source_records(id),
    source_high INTEGER NOT NULL REFERENCES source_records(id),
    preview_token TEXT NOT NULL UNIQUE,
    CHECK(source_low < source_high),
    UNIQUE(source_low,source_high)
);
CREATE INDEX auto_link_unlink_history ON match_decisions(subject_id,id) WHERE action='unlink';
""" + ''.join(
    f'''CREATE TRIGGER {table}_no_update BEFORE UPDATE ON {table} BEGIN
    SELECT RAISE(ABORT, 'automatic decision provenance is immutable');
END;
CREATE TRIGGER {table}_no_delete BEFORE DELETE ON {table} BEGIN
    SELECT RAISE(ABORT, 'automatic decision provenance is immutable');
END;
CREATE TRIGGER {table}_no_replace BEFORE INSERT ON {table}
WHEN EXISTS (SELECT 1 FROM {table} WHERE decision_id=NEW.decision_id {extra}) BEGIN
    SELECT RAISE(ABORT, 'automatic decision provenance is immutable');
END;
''' for table, extra in (
        ('auto_link_audit', ''),
        ('auto_link_undos', '''OR unlink_nonprimary_id=NEW.unlink_nonprimary_id
            OR unlink_primary_id=NEW.unlink_primary_id OR preview_token=NEW.preview_token
            OR (source_low=NEW.source_low AND source_high=NEW.source_high)'''),
    )
)
