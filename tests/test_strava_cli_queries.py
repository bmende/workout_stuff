from coaching.cli import main


def test_strava_cli_bounded_dates(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("STRAVA_CLIENT_ID", "synthetic-id")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "synthetic-secret")
    captured = {}

    def listing(client, **kwargs):
        captured.update(kwargs)
        return {"activities": [], "provenance": {"provider": "strava"}}

    monkeypatch.setattr("coaching.strava_commands.list_strava_activities", listing)
    assert (
        main(
            [
                "--data-dir",
                str(tmp_path / "data"),
                "strava-activities",
                "--start",
                "2026-12-01",
                "--end",
                "2026-12-06",
                "--limit",
                "10",
            ]
        )
        == 0
    )
    assert captured["after"].isoformat() == "2026-12-01T00:00:00+00:00"
    assert captured["before"].isoformat() == "2026-12-07T00:00:00+00:00"
    assert captured["per_page"] == 10
    assert "synthetic-secret" not in capsys.readouterr().out
