"""Local credential inventory, never a live authentication or scope check."""

import os
import stat

from .oauth import TokenStore


def _stored_authorization(path, key, *, nested=False):
    try:
        # Reject special files before TokenStore opens them (notably FIFOs).
        try:
            info = path.lstat()
        except FileNotFoundError:
            return "absent"
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            return "unreadable"
        entries = TokenStore(path).load_all()
        if key not in entries:
            return "absent"
        entry = entries[key]
        if not isinstance(entry, dict):
            return "unreadable"
        if nested:
            if "token" not in entry:
                return "absent"
            entry = entry["token"]
        if not isinstance(entry, dict):
            return "unreadable"
        token = entry.get("access_token")
        return "present" if isinstance(token, str) and token.strip() else "unreadable"
    except (OSError, ValueError):
        return "unreadable"


def provider_status(settings):
    """Report stored state only; expired tokens can still be refreshable."""
    return {
        "strava": {
            "application_configured": bool(
                settings.strava_client_id and settings.strava_client_secret
            ),
            "stored_authorization": _stored_authorization(settings.token_path, "strava"),
            "live_connection": "not_checked",
        },
        "coros": {
            "stored_authorization": _stored_authorization(
                settings.data_dir / "tokens" / "coros-mcp.json",
                "coros_mcp_connection",
                nested=True,
            ),
            "live_connection": "not_checked",
        },
    }
