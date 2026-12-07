"""Offline CLI review of a synthetic FIT import."""

import gzip
import hashlib
import json
import os
import socket
import stat

import pytest
from test_fit_decoder_coverage import workout_fit

from coaching.cli import _print_fit_review, main
from coaching.fit import review_records
from coaching.locks import exclusive_lock


@pytest.fixture
def run(tmp_path, monkeypatch, capsys):
    def no_network(*args, **kwargs):
        pytest.fail("review must not access the network")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(tmp_path / "config.toml"))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(tmp_path / "secrets.toml"))
    data = tmp_path / "data"

    def invoke(*args):
        result = main(["--data-dir", str(data), *args])
        captured = capsys.readouterr()
        return result, captured.out, captured.err

    return invoke


@pytest.mark.parametrize("compressed", [False, True])
def test_import_review_json_and_text(run, tmp_path, compressed):
    source = tmp_path / ("synthetic.fit.gz" if compressed else "synthetic.fit")
    content = gzip.compress(workout_fit()) if compressed else workout_fit()
    source.write_bytes(content)
    code, out, err = run("import-fit", str(source))
    assert code == 0 and not err
    sha = json.loads(out)["sha256"]
    assert sha == hashlib.sha256(content).hexdigest()
    code, out, err = run("review-fit", sha)
    assert code == 0 and not err
    report = json.loads(out)
    assert set(report) == {"kind", "metrics", "coverage", "limitations", "provenance"}
    assert report["metrics"]["record_count"] == 3
    assert report["metrics"]["laps"]
    code, out, err = run("review-fit", sha.upper(), "--text")
    assert code == 0 and not err
    for expected in (
        "Records: 3; laps: 1",
        "Observed eligible seconds:",
        "Heart rate: valid",
        "weighted mean",
        "bpm",
        "m/s",
        "rpm",
        " W",
        "measurement method unknown",
        "Timer provenance:",
        "Limitations:",
        "Lap 1:",
        "Boundaries:",
        "Distance: 6.0 m",
        "end source start_time_plus_total_elapsed_time",
    ):
        assert expected in out
    assert str(tmp_path) not in out
    assert "position_lat" not in out and "position_long" not in out and "'laps':" not in out


@pytest.mark.parametrize("sha", ["../outside", "a" * 63, "g" * 64, "a" * 65])
def test_bad_sha_rejected(run, sha):
    code, out, err = run("review-fit", sha, "--text")
    assert code == 2 and not out and "64 hexadecimal" in err
    assert "Traceback" not in err


def test_missing_and_invalid_fit_are_clean(run, tmp_path):
    sha = "a" * 64
    code, out, err = run("review-fit", sha)
    assert code == 1 and not out and "FIT review failed" in err and "Traceback" not in err
    raw = tmp_path / "data" / "raw"
    raw.mkdir(mode=0o700, parents=True)
    raw.parent.chmod(0o700)
    content = b"not a fit"
    sha = hashlib.sha256(content).hexdigest()
    (raw / f"{sha}.fit").write_bytes(content)
    code, out, err = run("review-fit", sha, "--text")
    assert code == 1 and not out and "FIT review failed" in err and "Traceback" not in err
    assert str(tmp_path) not in err


def _private_raw(tmp_path):
    data = tmp_path / "data"
    data.mkdir(mode=0o700)
    raw = data / "raw"
    raw.mkdir(mode=0o700)
    return raw


def _assert_clean_error(result, tmp_path, message="FIT review failed"):
    code, out, err = result
    assert code == 1 and not out and message in err
    assert "Traceback" not in err and str(tmp_path) not in err


def test_review_ignores_unusable_database(run, tmp_path):
    raw = _private_raw(tmp_path)
    data = raw.parent
    database = data / "coaching.sqlite3"
    database.mkdir()
    content = workout_fit()
    sha = hashlib.sha256(content).hexdigest()
    (raw / f"{sha}.fit").write_bytes(content)
    code, out, err = run("review-fit", sha)
    assert code == 0 and not err and json.loads(out)["metrics"]["record_count"] == 3
    assert set(data.iterdir()) == {raw, database, data / ".writer.lock"}
    assert list(raw.iterdir()) == [raw / f"{sha}.fit"]


def test_busy_review_does_not_initialize_storage(run, tmp_path):
    data = tmp_path / "data"
    data.mkdir(mode=0o700)
    lock = data / ".writer.lock"
    with exclusive_lock(lock):
        _assert_clean_error(run("review-fit", "a" * 64), tmp_path, "storage busy")
        assert list(data.iterdir()) == [lock]


@pytest.mark.parametrize("entry", ["public", "file", "symlink", "raw-symlink", "lock-symlink"])
def test_review_rejects_unsafe_storage_without_repair(run, tmp_path, entry):
    data = tmp_path / "data"
    target = tmp_path / "target"
    if entry == "public":
        data.mkdir()
        data.chmod(0o755)
    elif entry == "file":
        data.touch()
    elif entry == "symlink":
        target.mkdir(mode=0o700)
        data.symlink_to(target, target_is_directory=True)
    else:
        data.mkdir(mode=0o700)
        if entry == "raw-symlink":
            target.mkdir(mode=0o700)
            (data / "raw").symlink_to(target, target_is_directory=True)
        else:
            (data / ".writer.lock").symlink_to(target)
    _assert_clean_error(run("review-fit", "a" * 64), tmp_path)
    if entry == "public":
        assert stat.S_IMODE(data.stat().st_mode) == 0o755
        assert not list(data.iterdir())
    if target.is_dir():
        assert not list(target.iterdir())
    else:
        assert not target.exists()


def test_review_sanitizes_settings_failure(run, tmp_path):
    (tmp_path / "config.toml").mkdir()
    _assert_clean_error(run("review-fit", "a" * 64), tmp_path, "settings")
    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize("entry", ["mismatch", "symlink", "fifo", "directory"])
def test_review_rejects_unverified_original(run, tmp_path, monkeypatch, entry):
    raw = _private_raw(tmp_path)
    content = workout_fit()
    sha = hashlib.sha256(content).hexdigest()
    path = raw / f"{sha}.fit"
    if entry == "mismatch":
        path.write_bytes(gzip.compress(content))
    elif entry == "symlink":
        target = tmp_path / "synthetic.fit"
        target.write_bytes(content)
        path.symlink_to(target)
    elif entry == "fifo":
        os.mkfifo(path)
    else:
        path.mkdir()

    def unexpected_decode(*args):
        pytest.fail("unverified bytes must not reach the decoder")

    monkeypatch.setattr("coaching.cli.review_fit", unexpected_decode)
    _assert_clean_error(run("review-fit", sha), tmp_path)
    assert list(raw.iterdir()) == [path]


def test_renderer_escapes_control_characters_and_omits_raw_laps(capsys):
    report = review_records([], [{"secret": "PRIVATE-GPS", "start_time": None}], "synthetic")
    report.provenance["timer_state"] = "bad\x1b[2J\ntext"
    _print_fit_review(report)
    out = capsys.readouterr().out
    assert "bad\\u001b[2J\\u000atext" in out
    assert "PRIVATE-GPS" not in out
    assert "missing_or_invalid_lap_start_time" in out
    assert "Observed intervals: unavailable" in out
