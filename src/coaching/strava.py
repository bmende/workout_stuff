"""Read-only Strava client with injectable HTTP transport."""

from __future__ import annotations

import json
import math
import time
from contextlib import contextmanager
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Any, Protocol

import httpx

from .oauth import TokenStore

BASE_URL = "https://www.strava.com/api/v3"
READ_SCOPES = ("read", "activity:read_all")
COOLDOWN_KEY = "strava:provider_cooldown"
DEFAULT_ATTEMPTS = 60
MAX_ATTEMPTS = 120
MAX_RETRY_AFTER_SECONDS = 30
MAX_SAMPLES = 2_000_000
TRANSIENT_STATUSES = (500, 502, 503, 504)
RETRYABLE_STATUSES = (429, *TRANSIENT_STATUSES)


class StravaError(RuntimeError):
    def __init__(self, message: str, *, reason: str = "provider_error"):
        super().__init__(message)
        self.reason = reason
        self.observed_failure: str | None = None
        self.during_token_refresh = False


class StravaRateLimitError(StravaError):
    def __init__(self, message: str, *, retry_after_seconds: float | None = None):
        super().__init__(message, reason="provider_cooldown")
        self.retry_after_seconds = retry_after_seconds


@dataclass
class RequestBudget:
    limit: int = DEFAULT_ATTEMPTS
    attempts: int = 0
    bytes_read: int = 0
    samples: int = 0
    deadline: float = 0

    def __post_init__(self):
        if type(self.limit) is not int or not 1 <= self.limit <= MAX_ATTEMPTS:
            raise ValueError(f"request budget must be between 1 and {MAX_ATTEMPTS}")
        self.deadline = time.monotonic() + 120

    def remaining_time(self) -> float:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise StravaError("Strava elapsed budget reached", reason="elapsed_budget")
        return remaining

    def add_bytes(self, count: int) -> None:
        self.bytes_read += count
        if self.bytes_read > 64 * 1024**2:
            raise StravaError("Strava response byte budget reached", reason="byte_budget")

    def add_samples(self, count: int) -> None:
        if count > MAX_SAMPLES:
            raise StravaError("Strava stream response has too many samples", reason="sample_size")
        if self.samples + count > MAX_SAMPLES:
            raise StravaError("Strava sample budget reached", reason="sample_budget")
        self.samples += count


def _retry_after_seconds(value: str | None, *, now: float) -> float | None:
    if not value:
        return None
    try:
        delay = float(value)
    except ValueError:
        try:
            delay = parsedate_to_datetime(value).timestamp() - now
        except (TypeError, ValueError, OverflowError):
            return None
    return delay if math.isfinite(delay) and delay >= 0 else None


def _next_reset(now: float, interval: int) -> float:
    return (now // interval + 1) * interval


def _quota_reset(headers: httpx.Headers, now: float) -> float:
    until = 0.0
    for prefix in ("X-RateLimit", "X-ReadRateLimit"):
        try:
            usage = [int(value) for value in headers.get(f"{prefix}-Usage", "").split(",")]
            limits = [int(value) for value in headers.get(f"{prefix}-Limit", "").split(",")]
        except ValueError:
            continue
        if len(usage) != 2 or len(limits) != 2 or min(usage) < 0 or min(limits) <= 0:
            continue
        for used, limit, interval in zip(usage, limits, (900, 86400), strict=True):
            if used >= limit:
                until = max(until, _next_reset(now, interval))
    return until


class Http(Protocol):
    def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response: ...


class StravaClient:
    def __init__(
        self, client_id: str, client_secret: str, tokens: TokenStore, http: Http | None = None
    ):
        self.client_id, self.client_secret, self.tokens = client_id, client_secret, tokens
        self.http = http or httpx.Client(timeout=20)
        self.budget: RequestBudget | None = None
        self.store = None
        self.attempt_ceiling: int | None = None
        self.before_get = None
        self.observed_retryable_failure = False
        self._cooldown = 0.0

    @contextmanager
    def managed(self, store, budget: RequestBudget):
        """Use under the shared writer lock. Persist cooldown even for raw reads."""
        if self.budget is not None:
            raise RuntimeError("Strava transport already managed")
        self.store, self.budget = store, budget
        try:
            yield
        finally:
            self.store = self.budget = self.attempt_ceiling = self.before_get = None

    def cooldown_until(self) -> float:
        if self.store is None:
            return self._cooldown
        state = self.store.get_state(COOLDOWN_KEY) or {}
        return max(self._cooldown, state.get("until", 0))

    def _check_cooldown(self) -> None:
        delay = self.cooldown_until() - time.time()
        if delay > 0:
            raise StravaRateLimitError("Strava rate quota is exhausted", retry_after_seconds=delay)

    def _observe(self, response: httpx.Response) -> None:
        now = time.time()
        until = _quota_reset(response.headers, now)
        retry = _retry_after_seconds(response.headers.get("Retry-After"), now=now)
        if self.budget is not None:
            if response.status_code == 429 and not until and retry is None:
                until = _next_reset(now, 900)
            if response.status_code in RETRYABLE_STATUSES and retry is not None:
                until = max(until, now + max(1, retry))
        if until > now:
            self._cooldown = max(self._cooldown, until)
            if self.store is not None:
                self.store.set_state(COOLDOWN_KEY, {"until": self._cooldown})

    def _body(self, response: httpx.Response) -> bytes:
        # Status and headers are sufficient for all error and retry decisions.
        if not response.is_success:
            return b""
        budget = self.budget
        if budget is None:
            return response.content
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise StravaError("Strava transfer encoding unsupported", reason="response_encoding")
        body = bytearray()
        chunks = (response.content,) if response.is_stream_consumed else response.iter_raw()
        for chunk in chunks:
            budget.add_bytes(len(chunk))
            budget.remaining_time()
            if len(body) + len(chunk) > 12 * 1024**2:
                raise StravaError("Strava response too large", reason="response_size")
            body.extend(chunk)
        return bytes(body)

    def _request(self, method: str, url: str, **kwargs: Any) -> tuple[httpx.Response, bytes]:
        self._check_cooldown()
        budget = self.budget
        try:
            if budget is not None:
                ceiling = budget.limit if self.attempt_ceiling is None else self.attempt_ceiling
                if budget.attempts >= ceiling:
                    reason = "request_reserve" if ceiling < budget.limit else "request_budget"
                    raise StravaError("Strava request budget reached", reason=reason)
                timeout = min(10, budget.remaining_time())
                if method == "GET" and self.before_get is not None:
                    self.before_get()
                budget.attempts += 1
                headers = {**kwargs.pop("headers", {}), "Accept-Encoding": "identity"}
                if isinstance(self.http, httpx.Client):
                    with self.http.stream(method, url, headers=headers, timeout=timeout,
                                          **kwargs) as response:
                        self._observe(response)
                        return response, self._body(response)
                kwargs.update(headers=headers, timeout=timeout)
            response = self.http.request(method, url, **kwargs)
            self._observe(response)
            return response, self._body(response)
        except httpx.HTTPError:
            raise StravaError("Strava transport failed", reason="transport_error") from None

    @staticmethod
    def _json(body: bytes) -> Any:
        def invalid_constant(_):
            raise ValueError

        def finite_float(text):
            number = float(text)
            if not math.isfinite(number):
                raise ValueError
            return number

        def unique_object(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError
                result[key] = value
            return result

        try:
            return json.loads(
                body, parse_constant=invalid_constant, parse_float=finite_float,
                object_pairs_hook=unique_object,
            )
        except (ValueError, RecursionError):
            raise StravaError("Invalid Strava JSON", reason="invalid_response") from None

    def _token(self) -> str:
        token = self.tokens.get("strava")
        try:
            expiry = float(token["expires_at"]) if token else 0
        except (KeyError, TypeError, ValueError, OverflowError):
            expiry = 0
        if not token or not isinstance(token.get("access_token"), str):
            raise StravaError("Strava requires initial authorization", reason="authentication")
        if not math.isfinite(expiry) or expiry <= time.time() + 60:
            if not token.get("refresh_token"):
                raise StravaError("Strava requires re-authorization", reason="authentication")
            token = self._refresh_token(token["refresh_token"])
        return token["access_token"]

    def _refresh_token(self, refresh_token: str) -> dict:
        try:
            response, body = self._request(
                "POST",
                "https://www.strava.com/oauth/token",
                data={
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                    "grant_type": "refresh_token",
                    "refresh_token": refresh_token,
                },
            )
            self._check_error(response, refresh=True)
            token = self._json(body)
            if (
                not isinstance(token, dict)
                or any(not isinstance(token.get(key), str) or not token[key]
                       for key in ("access_token", "refresh_token"))
                or type(token.get("expires_at")) not in (int, float)
            ):
                raise StravaError("Invalid Strava token refresh", reason="authentication")
        except StravaError as exc:
            exc.during_token_refresh = True
            raise
        self.tokens.save("strava", token)
        return token

    def _check_error(self, response: httpx.Response, *, refresh: bool = False) -> None:
        status = response.status_code
        if 200 <= status < 300:
            return
        if status in (401, 403) or (refresh and status == 400):
            reason = "authentication"
        else:
            self._check_cooldown()
            reason = "http_rejected"
        if status in TRANSIENT_STATUSES:
            reason = "provider_error"
        raise StravaError(f"Strava API returned {status}", reason=reason)

    def _get(self, path: str, params: dict | None = None) -> Any:
        observed_failure = None
        self.observed_retryable_failure = False
        for attempt in range(3):
            try:
                self._check_cooldown()
                response, body = self._request(
                    "GET", BASE_URL + path, params=params,
                    headers={"Authorization": f"Bearer {self._token()}"},
                )
            except StravaError as exc:
                exc.observed_failure = observed_failure
                raise
            status = response.status_code
            if status not in RETRYABLE_STATUSES:
                self._check_error(response)
                return self._json(body)
            if self.budget is not None:
                self.observed_retryable_failure = True
                if status in TRANSIENT_STATUSES:
                    observed_failure = "provider_error"
                try:
                    self._check_cooldown()
                except StravaRateLimitError as exc:
                    exc.observed_failure = observed_failure
                    raise
                if attempt == 2:
                    self._check_error(response)
                continue
            # Standalone low-level clients retain the legacy retry behavior. Application
            # entry points use managed requests and never sleep under the writer lock.
            delay = _retry_after_seconds(response.headers.get("Retry-After"), now=time.time())
            if (delay is not None and delay > MAX_RETRY_AFTER_SECONDS) or (
                status == 429 and attempt == 2
            ):
                raise StravaRateLimitError("Strava API retry deferred", retry_after_seconds=delay)
            if attempt == 2:
                self._check_error(response)
            time.sleep(delay if delay is not None else min(2**attempt, 2))
        raise AssertionError

    def activity_page(self, *, after, before, per_page, page) -> Any:
        return self._get("/athlete/activities", {
            "after": after, "before": before, "per_page": per_page, "page": page,
        })

    def list_activities(
        self, *, after: int | None = None, before: int | None = None,
        per_page: int = 100, max_pages: int = 5,
    ) -> list[dict]:
        """Return a deliberately finite, non-persisting activity listing."""
        if not 1 <= max_pages <= 5:
            raise ValueError("max_pages must be between 1 and 5")
        params = {"per_page": min(max(per_page, 1), 200), "page": 1}
        if after is not None:
            params["after"] = after
        if before is not None:
            params["before"] = before
        output = []
        for _ in range(max_pages):
            page = self._get("/athlete/activities", params)
            if not isinstance(page, list):
                raise StravaError("Strava activities response is not a list")
            output.extend(page)
            if len(page) < params["per_page"]:
                break
            params["page"] += 1
        return output

    def activity(self, activity_id: str) -> dict:
        return self._get(f"/activities/{activity_id}")

    def streams(self, activity_id: str, keys: list[str]) -> Any:
        return self._get(
            f"/activities/{activity_id}/streams", {"keys": ",".join(keys), "key_by_type": "true"}
        )

    def incremental_sync(self, store, *, after: int | None = None) -> int:
        """Retired: the old timestamp checkpoint cannot describe partial coverage."""
        raise StravaError("Use sync_strava for durable Strava acquisition")
