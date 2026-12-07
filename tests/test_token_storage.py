import os
import stat

import pytest

from coaching.oauth import TokenStore


def test_token_store_round_trip_and_private_modes(tmp_path):
    path = tmp_path / "nested" / "tokens.json"
    store = TokenStore(path)

    store.save("strava", {"access_token": "secret"})

    assert store.get("strava") == {"access_token": "secret"}
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert store.load_all() == {"strava": {"access_token": "secret"}}


def test_token_store_missing_file_is_empty(tmp_path):
    assert TokenStore(tmp_path / "tokens.json").load_all() == {}


@pytest.mark.parametrize("mode", [0o640, 0o604, 0o666])
def test_token_store_rejects_insecure_permissions_before_read(tmp_path, mode):
    path = tmp_path / "tokens.json"
    path.write_text('{"strava": {"access_token": "secret"}}')
    path.chmod(mode)

    with pytest.raises(PermissionError):
        TokenStore(path).load_all()


def test_token_store_rejects_symlink_before_read(tmp_path):
    target = tmp_path / "real.json"
    target.write_text('{"strava": {"access_token": "secret"}}')
    target.chmod(0o600)
    path = tmp_path / "tokens.json"
    path.symlink_to(target)

    with pytest.raises(PermissionError):
        TokenStore(path).load_all()


def test_token_store_corrupt_json_does_not_expose_content(tmp_path):
    path = tmp_path / "tokens.json"
    secret = "do-not-leak-this-token"
    path.write_text("{" + secret)
    path.chmod(0o600)

    with pytest.raises(ValueError) as exc_info:
        TokenStore(path).load_all()
    assert secret not in str(exc_info.value)


def test_token_store_failed_write_cleans_up_private_temporary_file(tmp_path, monkeypatch):
    path = tmp_path / "tokens.json"
    store = TokenStore(path)
    real_replace = os.replace

    def fail_replace(source, destination):
        assert stat.S_IMODE(os.stat(source).st_mode) == 0o600
        raise OSError("simulated replace failure")

    monkeypatch.setattr(os, "replace", fail_replace)
    with pytest.raises(OSError):
        store.save("strava", {"access_token": "secret"})

    assert not list(tmp_path.glob(".tokens.json.*"))
    assert not path.exists()
    monkeypatch.setattr(os, "replace", real_replace)


def test_token_store_rejects_non_regular_file_before_read(tmp_path):
    path = tmp_path / "tokens.json"
    path.mkdir()

    with pytest.raises(PermissionError):
        TokenStore(path).load_all()
