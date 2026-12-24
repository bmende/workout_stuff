"""Local credential inventory with optional, nonpersisted provider checks."""

import os
import stat
import time
from datetime import UTC, datetime

from .locks import ProcessLocked, exclusive_lock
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


def _verify_strava(settings):
    import httpx

    from .strava import RequestBudget, StravaClient, StravaError

    try:
        with httpx.Client(trust_env=False) as http:
            client = StravaClient(
                settings.strava_client_id, settings.strava_client_secret,
                TokenStore(settings.token_path), http=http,
            )
            # One short activity page, with room for an OAuth refresh. No storage
            # is attached, so neither activity data nor cooldown state is written.
            budget = RequestBudget(limit=2)
            budget.deadline = time.monotonic() + 15
            with client.managed(None, budget):
                page = client.activity_page(after=0, before=int(time.time()), per_page=1, page=1)
            if not isinstance(page, list) or len(page) > 1 or any(
                not isinstance(item, dict) or type(item.get("id")) is not int for item in page
            ):
                return False, "invalid_response"
    except StravaError as exc:
        if exc.reason == "authentication":
            return False, "authorization_rejected"
        if exc.reason == "provider_cooldown":
            return False, "rate_limited"
        return False, "check_failed"
    return True, "activity_list_read"


def _verify_coros(settings):
    from .coros_connection import CorosAuthError, discover_coros
    from .coros_transport import CorosCooldown, CorosTransportBudget

    try:
        discover_coros(
            settings.data_dir, interactive=False, verify_only=True, timeout_seconds=15,
            budget=CorosTransportBudget(
                max_requests=20, seconds=15, response_bytes=1 << 20, total_bytes=4 << 20,
            ),
        )
    except CorosAuthError:
        return False, "authorization_rejected"
    except CorosCooldown:
        return False, "rate_limited"
    return True, "authenticated_tools_list"


def _verification(settings, name, entry, credential_path, check):
    authorization = entry["stored_authorization"]
    if not entry.get("application_configured", True):
        success, reason = False, "application_not_configured"
    elif authorization != "present":
        success, reason = False, (
            "authorization_absent" if authorization == "absent" else "authorization_unreadable"
        )
    else:
        try:
            with exclusive_lock(settings.data_dir / ".writer.lock"):
                # Use the latest credentials after acquiring the same lock as refresh writers.
                key = "strava" if name == "strava" else "coros_mcp_connection"
                authorization = _stored_authorization(credential_path, key, nested=name == "coros")
                entry["stored_authorization"] = authorization
                if authorization == "absent":
                    success, reason = False, "authorization_absent"
                elif authorization == "unreadable":
                    success, reason = False, "authorization_unreadable"
                elif not os.access(credential_path.parent, os.W_OK | os.X_OK):
                    success, reason = False, "credential_storage_unavailable"
                else:
                    success, reason = check(settings)
        except ProcessLocked:
            success, reason = False, "writer_lock_unavailable"
        except OSError:
            success, reason = False, "credential_storage_unavailable"
        except Exception:
            # Provider exceptions can contain URLs, payloads or credentials.
            success, reason = False, "check_failed"
    return {
        "status": "success" if success else "failure",
        "reason": reason,
        "checked_at": datetime.now(UTC).isoformat(),
    }


def provider_status(settings, *, verify=False, provider=None):
    """Keep local inventory separate from evidence from a live request."""
    coros_path = settings.data_dir / "tokens" / "coros-mcp.json"
    entries = {
        "strava": {
            "application_configured": bool(
                settings.strava_client_id and settings.strava_client_secret
            ),
            "stored_authorization": _stored_authorization(settings.token_path, "strava"),
        },
        "coros": {
            "stored_authorization": _stored_authorization(
                coros_path, "coros_mcp_connection", nested=True,
            ),
        },
    }
    if verify:
        for name, path, check in (
            ("strava", settings.token_path, _verify_strava),
            ("coros", coros_path, _verify_coros),
        ):
            if provider is None or name == provider:
                entry = entries[name]
                entry["live_connection"] = _verification(settings, name, entry, path, check)
    return entries
