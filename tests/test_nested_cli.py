"""Nested command routing and compatibility, entirely offline."""

import json
from datetime import date

import pytest

from coaching.cli import main, parser
from coaching.coros_commands import CorosCommandError


@pytest.mark.parametrize(
    ("nested", "legacy"),
    [
        (["strava", "authorize", "--configure"], ["strava-authorize", "--configure"]),
        (["strava", "activities"], ["strava-activities"]),
        (["strava", "sync"], ["strava-sync"]),
        (["strava", "activity", "123"], ["strava-activity", "123"]),
        (["strava", "streams", "123"], ["strava-streams", "123"]),
        (["coros", "authorize"], ["coros-authorize"]),
        (["coros", "tools"], ["coros-tools"]),
        (["coros", "activities"], ["coros-activities"]),
        (["coros", "sync"], ["coros-sync"]),
        (["sync", "enable", "strava"], ["sync-enable", "strava"]),
        (["sync", "disable", "coros"], ["sync-disable", "coros"]),
        (["sync", "run-due"], ["sync-run-due"]),
    ],
)
def test_nested_and_legacy_routing(nested, legacy):
    if nested[-1] in {"activities", "sync"}:
        dates = ["--start", "2025-01-01", "--end", "2025-01-02"]
        nested += dates
        legacy += dates
    cli = parser()
    expected = vars(cli.parse_args(legacy))
    actual = vars(cli.parse_args(nested))
    actual.pop("provider_action", None)
    actual.pop("sync_action", None)
    assert actual == expected
    # Reusing a parser must not leak child defaults into a compatibility command.
    assert vars(cli.parse_args(legacy)) == expected


@pytest.mark.parametrize(
    "action,command",
    [("activity", "coros-detail"), ("laps", "coros-laps"), ("fetch-fit", "coros-fetch-fit")],
)
def test_coros_explicit_pair_required_and_legacy_unchanged(action, command):
    cli = parser()
    for suffix in ([], ["known"], ["--sport-type", "0"]):
        with pytest.raises(SystemExit):
            cli.parse_args(["coros", action, *suffix])
    args = cli.parse_args(["coros", action, "known", "--sport-type", "0"])
    assert (args.command, args.label_id, args.sport_type) == (command, "known", 0)
    assert args.explicit_coros_pair
    assert not getattr(cli.parse_args([command]), "explicit_coros_pair", False)


def test_nested_sync_status_is_disabled_offline(tmp_path, capsys):
    assert main(["--data-dir", str(tmp_path / "data"), "sync", "status"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert set(status) == {'strava', 'coros'}
    assert all(not entry['enabled'] and not entry['configured'] for entry in status.values())
    assert main(["--data-dir", str(tmp_path / "data"), "sync", "disable", "strava"]) == 0
    capsys.readouterr()
    assert main(["--data-dir", str(tmp_path / "data"), "sync", "status"]) == 0
    assert json.loads(capsys.readouterr().out)["strava"]["enabled"] is False
    assert main(["--data-dir", str(tmp_path / "data"), "sync", "run-due"]) == 0
    assert json.loads(capsys.readouterr().out) == {}


@pytest.mark.parametrize("action", ["activity", "laps", "fetch-fit"])
def test_coros_nested_pair_execution(commands, monkeypatch, action):  # noqa: F811
    from coaching.cli import _coros_pair_command
    from coaching.locks import ProcessLocked, exclusive_lock

    service, invoker, _ = commands
    service.history(date(2025, 1, 1), date(2025, 1, 2))
    original = service.invoke

    def invoke(operation):
        assert service.writer_locked
        with pytest.raises(ProcessLocked):
            with exclusive_lock(service.data_dir / ".writer.lock"):
                pass
        return original(operation)

    monkeypatch.setattr(service, "invoke", invoke)
    if action == "fetch-fit":

        def fetch(commands, **kwargs):
            assert commands.writer_locked
            assert kwargs == {"allowed_hosts": [], "direct": True}
            return commands.detail()

        monkeypatch.setattr("coaching.coros_fit.fetch_selected_fit", fetch)
    args = parser().parse_args(["coros", action, "known", "--sport-type", "0"])
    assert _coros_pair_command(service, args)["source"] == {"labelId": "known", "sportType": 0}
    assert not service.writer_locked
    args.label_id = "unknown"
    before = len(invoker.calls)
    with pytest.raises(CorosCommandError):
        _coros_pair_command(service, args)
    assert len(invoker.calls) == before
    assert not service.writer_locked


@pytest.mark.parametrize("action", ["activity", "laps", "fetch-fit"])
def test_nested_coros_main_dispatch(commands, monkeypatch, capsys, action):  # noqa: F811
    service, invoker, _ = commands
    service.history(date(2025, 1, 1), date(2025, 1, 2))
    monkeypatch.setattr("coaching.coros_commands.CorosCommands.connected", lambda *a, **kw: service)
    options = []
    if action == "fetch-fit":
        options = ["--url-delivery", "--approved-host", "verified.example"]

        def fetch(selected, **kwargs):
            assert selected is service
            assert selected.writer_locked
            assert kwargs == {"direct": False, "allowed_hosts": ["verified.example"]}
            return selected.detail()

        monkeypatch.setattr("coaching.coros_fit.fetch_selected_fit", fetch)
    assert (
        main(
            [
                "--data-dir",
                str(service.data_dir),
                "coros",
                action,
                "known",
                "--sport-type",
                "0",
                *options,
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["source"] == {"labelId": "known", "sportType": 0}
    expected = "queryActivityLapData" if action == "laps" else "getActivityDetail"
    assert invoker.calls[-1].tool_name == expected
    assert not service.writer_locked


# Reuse only synthetic schemas/provider responses from the existing command tests.
from test_coros_commands import commands  # noqa: E402, F401
