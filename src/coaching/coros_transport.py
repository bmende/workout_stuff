"""Shared limits for COROS HTTP exchanges, independent of the rolling FIT quota."""

import math
import time
import zlib

import anyio
import httpx


class CorosConnectionError(RuntimeError):
    """A non-sensitive error suitable for terminal output."""


class CorosBudgetStop(CorosConnectionError):
    def __init__(self, reason):
        super().__init__(f"COROS transport budget reached ({reason})")
        self.reason = reason


class CorosCooldown(CorosConnectionError):
    def __init__(self, *, seconds=900, retry_at=None):
        super().__init__('COROS provider cooldown is active')
        self.seconds, self.retry_at = seconds, retry_at


def check_rate_response(status, headers):
    if status == 429:
        from .strava import _retry_after_seconds

        delay = _retry_after_seconds(headers.get('Retry-After'), now=time.time())
        raise CorosCooldown(seconds=900 if delay is None else max(1, delay))


def call_with_cooldown(store, clock, call, *, budget=None):
    key = 'coros:cooldown_until'
    previous = store.get_state(key)
    if previous is not None and clock() < previous:
        raise CorosCooldown(retry_at=previous)

    def persist(exc):
        until = exc.retry_at if exc.retry_at is not None else clock() + exc.seconds
        store.set_state(key, until)
        if budget is not None:
            budget.cooldown = CorosCooldown(retry_at=until)
        return until

    try:
        result = call()
    except CorosCooldown as exc:
        raise CorosCooldown(retry_at=persist(exc)) from None
    if budget is not None and budget.cooldown is not None:
        # A best-effort GET/DELETE can receive 429 after the result arrived.
        persist(budget.cooldown)
    return result


class CorosTransportBudget:
    """One invocation; response-independent admission plus separate body counters."""

    def __init__(self, *, max_requests=120, seconds=180, response_bytes=72 << 20,
                 total_bytes=384 << 20, clock=time.monotonic):
        if (type(max_requests) is not int or not 1 <= max_requests <= 240
                or not math.isfinite(seconds) or not 0 < seconds <= 300
                or type(response_bytes) is not int or not 1 <= response_bytes <= 72 << 20
                or type(total_bytes) is not int or not 1 <= total_bytes <= 384 << 20):
            raise ValueError('Invalid COROS transport limits')
        self.max_requests = max_requests
        self.response_bytes, self.total_bytes = response_bytes, total_bytes
        self.clock, self.deadline = clock, clock() + seconds
        self.requests = self.raw_bytes = self.decoded_bytes = 0
        self.cooldown = None

    def check_time(self):
        if self.clock() >= self.deadline:
            raise CorosBudgetStop('time')

    def check_admission(self):
        if self.cooldown is not None:
            raise self.cooldown
        self.check_time()
        if self.requests >= self.max_requests:
            raise CorosBudgetStop('requests')
        if max(self.raw_bytes, self.decoded_bytes) >= self.total_bytes:
            raise CorosBudgetStop('total_bytes')

    def admit(self, before_send=None):
        self.check_admission()
        if before_send is not None:
            before_send()
        self.requests += 1

    def check_status(self, status, headers):
        try:
            check_rate_response(status, headers)
        except CorosCooldown as exc:
            self.cooldown = exc
            raise

    def body(self):
        return _BodyBudget(self)


class _BodyBudget:
    def __init__(self, budget):
        self.budget = budget
        self.raw_bytes = self.decoded_bytes = 0

    def remaining(self, kind):
        return min(self.budget.response_bytes - getattr(self, kind),
                   self.budget.total_bytes - getattr(self.budget, kind))

    def charge(self, kind, size):
        self.budget.check_time()
        # Saturate counters on an oversized chunk; it was received but not forwarded.
        local = getattr(self, kind) + size
        total = getattr(self.budget, kind) + size
        setattr(self, kind, local)
        setattr(self.budget, kind, min(total, self.budget.total_bytes))
        if local > self.budget.response_bytes:
            raise CorosBudgetStop('response_bytes')
        if total > self.budget.total_bytes:
            raise CorosBudgetStop('total_bytes')

    def check_length(self, length):
        if length is not None:
            if length > self.budget.response_bytes:
                raise CorosBudgetStop('response_bytes')
            if length > self.budget.total_bytes - self.budget.raw_bytes:
                raise CorosBudgetStop('total_bytes')


def response_length(headers):
    value = headers.get('content-length')
    if value is None:
        return None
    try:
        length = int(value)
        if length >= 0:
            return length
    except ValueError:
        pass
    raise CorosConnectionError('COROS response has an invalid content length')


class BoundedResponseStream(httpx.AsyncByteStream):
    """Bound decoded chunks before HTTPX consumes them.

    A finished SSE RPC can close this stream without reading to EOF. In that
    case only framing observable in the consumed prefix can be checked.
    """

    def __init__(self, stream, body, encoding, length, on_error):
        self.stream, self.body, self.length = stream, body, length
        self.on_error = on_error
        self.decoder = zlib.decompressobj(16 + zlib.MAX_WBITS) if encoding == 'gzip' else None

    async def __aiter__(self):
        try:
            async for chunk in self.stream:
                self.body.charge('raw_bytes', len(chunk))
                if self.length is not None and self.body.raw_bytes > self.length:
                    raise CorosConnectionError('COROS response body length did not match')
                if self.decoder is None:
                    self.body.charge('decoded_bytes', len(chunk))
                    yield chunk
                    continue
                while chunk:
                    output = self.decoder.decompress(
                        chunk, min(65536, self.body.remaining('decoded_bytes') + 1)
                    )
                    self.body.charge('decoded_bytes', len(output))
                    if self.decoder.unused_data:
                        raise CorosConnectionError('COROS response has invalid gzip data')
                    chunk = self.decoder.unconsumed_tail
                    if (not chunk and not self.decoder.eof
                            and self.length == self.body.raw_bytes):
                        raise CorosConnectionError('COROS response gzip data was incomplete')
                    if output:
                        yield output
            self.body.budget.check_time()
            if self.length is not None and self.body.raw_bytes != self.length:
                raise CorosConnectionError('COROS response body length did not match')
            if self.decoder is not None and not self.decoder.eof:
                raise CorosConnectionError('COROS response gzip data was incomplete')
        except CorosConnectionError as exc:
            self.on_error(exc)
            raise
        except (httpx.HTTPError, OSError, zlib.error):
            exc = CorosConnectionError('COROS response could not be read')
            self.on_error(exc)
            raise exc from None

    async def aclose(self):
        # The SDK cancels its stream task group on exit. Let a cooperative
        # close finish at a checkpoint without spawning a detached task.
        with anyio.move_on_after(0.1, shield=True):
            await self.stream.aclose()


def bound_response(response, budget, on_error):
    body = budget.body()
    encoding = response.headers.get('content-encoding', 'identity').strip().lower()
    if encoding not in ('identity', 'gzip'):
        raise CorosConnectionError('COROS response encoding is unsupported')
    length = response_length(response.headers)
    body.check_length(length)
    if response.is_stream_consumed:  # MockTransport can supply an already-buffered response.
        if encoding == 'identity':
            body.charge('raw_bytes', len(response.content))
        body.charge('decoded_bytes', len(response.content))
        if encoding == 'identity' and length is not None and body.raw_bytes != length:
            raise CorosConnectionError('COROS response body length did not match')
    else:
        response.stream = BoundedResponseStream(response.stream, body, encoding, length, on_error)
        # HTTPX must not decode a second time, nor interpret the wire length as decoded size.
        response.headers.pop('content-encoding', None)
        if encoding != 'identity':
            response.headers.pop('content-length', None)
