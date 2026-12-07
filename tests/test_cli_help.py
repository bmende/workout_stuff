"""Advertise nested commands without breaking compatibility spellings."""

import pytest

from coaching.cli import parser


@pytest.mark.parametrize("args", [["--help"], ["not-a-command"]])
def test_help_and_invalid_choices_hide_legacy_names(args, capsys):
    with pytest.raises(SystemExit):
        parser().parse_args(args)
    output = capsys.readouterr()
    text = output.out + output.err
    for old in ("strava-activities", "coros-authorize", "sync-run-due", "coros-select"):
        assert old not in text
    for name in ("strava", "coros", "sync", "activities", "sources", "files"):
        assert name in text


@pytest.mark.parametrize(
    "args,command",
    [
        (["strava-activities"], "strava-activities"),
        (["coros-tools"], "coros-tools"),
        (["sync-disable", "coros"], "sync-disable"),
        (["coros-select", "synthetic", "100"], "coros-select"),
    ],
)
def test_hidden_legacy_commands_still_dispatch(args, command):
    assert parser().parse_args(args).command == command


def test_nested_help_uses_current_command_path(capsys):
    with pytest.raises(SystemExit):
        parser().parse_args(["strava", "activities", "--help"])
    text = capsys.readouterr().out
    assert "coaching strava activities" in text
    assert "strava-activities" not in text
    assert "--limit" in text and "--start" in text
