import json

import pytest

from coaching.cli import main, parser
from coaching.strava import StravaClient


@pytest.fixture
def strava_cli(tmp_path, monkeypatch):
    monkeypatch.setenv("STRAVA_CLIENT_ID", "synthetic-id")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "synthetic-secret")
    return ["--data-dir", str(tmp_path / "data")]


@pytest.mark.parametrize("command", [["strava", "activities"], ["strava-activities"]])
@pytest.mark.parametrize(
    ("options", "bounds", "limit"),
    [
        ([], {}, 10),
        (["--start", "2025-01-01", "--limit", "3"], {"after": 1_735_689_600}, 3),
        (["--end", "2025-01-01", "--limit", "4"], {"before": 1_735_776_000}, 4),
        (
            ["--start", "2025-01-01", "--end", "2025-03-01"],
            {"after": 1_735_689_600, "before": 1_740_873_600},
            10,
        ),
        (
            ["--start", "2025-01-01", "--end", "2025-01-01", "--pages", "2"],
            {"after": 1_735_689_600, "before": 1_735_776_000},
            10,
        ),
    ],
)
def test_strava_cli_query_dispatch(
    strava_cli, monkeypatch, capsys, command, options, bounds, limit
):
    calls = []

    def get(self, endpoint, params):
        assert endpoint == "/athlete/activities"
        calls.append(params.copy())
        return [{"id": n} for n in range(100, 100 - params["per_page"], -1)]

    monkeypatch.setattr(StravaClient, "_get", get)
    assert main([*strava_cli, *command, *options]) == 0
    assert calls == [{**bounds, "page": 1, "per_page": limit}]
    stdout = capsys.readouterr().out
    assert "synthetic-secret" not in stdout
    result = json.loads(stdout)
    assert [activity["id"] for activity in result["activities"]] == list(
        range(100, 100 - limit, -1)
    )
    assert result["provenance"]["date_window"] == {
        "after": bounds.get("after"),
        "before": bounds.get("before"),
    }
    assert result["provenance"]["item_limit"] == limit
    assert result["provenance"]["truncated"] is True


@pytest.mark.parametrize(
    "options",
    [
        ["--start", "2025-02-30"],
        ["--end", "not-a-date"],
        ["--end", "9999-12-31"],
        ["--start", "1969-12-31"],
        ["--end", "1969-12-30"],
        ["--start", "2025-01-02", "--end", "2025-01-01"],
        ["--start", "2025-01-03", "--end", "2025-01-01"],
        ["--limit", "0"],
        ["--limit", "51"],
        ["--pages", "6"],
    ],
)
def test_strava_cli_rejects_invalid_queries_before_request(
    strava_cli, monkeypatch, capsys, options
):
    def unexpected(*args, **kwargs):
        pytest.fail("invalid query must not reach Strava")

    monkeypatch.setattr(StravaClient, "_get", unexpected)
    assert main([*strava_cli, "strava", "activities", *options]) == 1
    assert "Strava query failed:" in capsys.readouterr().err


@pytest.mark.parametrize("command", [["strava", "sync"], ["strava-sync"]])
def test_strava_sync_parser_requires_both_dates_and_keeps_defaults(command):
    cli = parser()
    start = ["--start", "2025-01-01"]
    end = ["--end", "2025-01-31"]
    for options in ([], start, end):
        with pytest.raises(SystemExit) as exc:
            cli.parse_args([*command, *options])
        assert exc.value.code == 2
    args = cli.parse_args([*command, *start, *end])
    assert (args.limit, args.pages) == (20, 1)


def test_strava_sync_keeps_inclusive_31_day_window(strava_cli, monkeypatch, capsys):
    calls = []

    def get(self, endpoint, params):
        calls.append(params.copy())
        return []

    monkeypatch.setattr(StravaClient, "_get", get)
    command = [*strava_cli, "strava", "sync", "--start", "2025-01-01", "--end"]
    assert main([*command, "2025-02-01"]) == 1
    assert calls == []
    assert "date window must not exceed 31 days" in capsys.readouterr().err
    assert main([*command, "2025-01-31"]) == 0
    assert calls == [{"after": 1_735_689_600, "before": 1_738_368_000, "page": 1, "per_page": 20}]
    assert json.loads(capsys.readouterr().out)["checkpoint_advanced"] is False
