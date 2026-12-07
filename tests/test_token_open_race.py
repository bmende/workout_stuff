"""Token descriptor validation rejects replacement special files without blocking."""

import os

import pytest

from coaching.oauth import TokenStore


def test_token_replaced_by_fifo_before_open(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    path = tmp_path / "tokens.json"
    path.write_text("{}")
    path.chmod(0o600)
    original_open = os.open
    replaced = False

    def replace_then_open(name, flags, *args, **kwargs):
        nonlocal replaced
        if name == path and not replaced:
            assert flags & os.O_NONBLOCK
            path.unlink()
            os.mkfifo(path, 0o600)
            replaced = True
        return original_open(name, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", replace_then_open)
    with pytest.raises(PermissionError):
        TokenStore(path).load_all()
    assert replaced
