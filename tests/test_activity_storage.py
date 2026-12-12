from coaching.storage import Store


def test_standalone_sport_totals(tmp_path):
    store = Store(tmp_path / "data.sqlite3")
    store.migrate()
    store.create_activity("run", None, 5_000)
    store.create_activity("outdoor_ride", None, 20_000)
    store.create_activity("virtual_ride", None, 10_000)
    store.create_activity("ebike_ride", None, 15_000)
    store.upsert_source("strava", "run-1", {"id": "run-1"})

    assert store.sport_totals() == {
        "ebike_ride": {"count": 1, "distance_m": 15_000.0, "unknown_distance_count": 0},
        "outdoor_ride": {"count": 1, "distance_m": 20_000.0, "unknown_distance_count": 0},
        "run": {"count": 1, "distance_m": 5_000.0, "unknown_distance_count": 0},
        "virtual_ride": {"count": 1, "distance_m": 10_000.0, "unknown_distance_count": 0},
    }


def test_original_file_provenance_is_idempotent(tmp_path):
    store = Store(tmp_path / "data.sqlite3")
    store.migrate()
    assert store.store_original_file("a" * 64, "raw/a.fit", "local_fit", 123, "fitdecode")
    assert not store.store_original_file("a" * 64, "raw/a.fit", "local_fit", 123, "fitdecode")
