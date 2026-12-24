"""Bounded, schema-checked COROS MCP history and activity-read operations.

This module never selects arbitrary MCP tools, follows resource URIs, downloads
returned URLs, or prints provider responses.  The caller owns any approved FIT
URL retrieval; this adapter only preserves the provider response privately.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import threading
import time
from collections.abc import Callable
from contextlib import ExitStack
from datetime import date
from pathlib import Path
from typing import Any

from .coros_connection import APPROVED_OPERATION_TOOLS, McpOperation, invoke_coros_operation
from .coros_detail import detail_summary
from .coros_history import persist_history
from .coros_quota import CorosCommandError as CorosCommandError
from .coros_quota import CorosFitQuotaExceeded as CorosFitQuotaExceeded
from .coros_quota import reserve_fit
from .coros_transport import CorosTransportBudget, call_with_cooldown
from .legacy_fit import _DIR_FLAGS, _open_data_directory, _private_directory, _Unresolved
from .locks import exclusive_lock
from .storage import Store

_HISTORY = "querySportRecords"
_DETAIL = "getActivityDetail"
_LAPS = "queryActivityLapData"
_FIT_TOOLS = frozenset({"downloadActivityFitFiles", "queryActivityFitFileDownloadUrls"})
_MAX_HISTORY_DAYS = 31
_MAX_HISTORY_LIMIT = 20
_LOCK = threading.RLock()


class CorosToolError(CorosCommandError):
    """An opaque provider tool failure, not evidence of absence."""


def _schema_path(data_dir: Path) -> Path:
    return data_dir / "raw" / "coros-mcp-tools.json"


def _load_schemas(data_dir: Path) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    try:
        saved = json.loads(_schema_path(data_dir).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CorosCommandError("COROS tool schemas have not been safely discovered") from exc
    tools = saved.get("tools") if isinstance(saved, dict) else None
    if not isinstance(tools, list):
        raise CorosCommandError("saved COROS tool schemas are invalid")
    schemas: dict[str, dict[str, Any]] = {}
    for item in tools:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            raise CorosCommandError("saved COROS tool schemas are invalid")
        schema = item.get("inputSchema", item.get("input_schema"))
        if item["name"] in APPROVED_OPERATION_TOOLS:
            if not isinstance(schema, dict):
                raise CorosCommandError("saved COROS input schema is invalid")
            schemas[item["name"]] = schema
    return schemas, saved


def _validate_arguments(schema: dict[str, Any], arguments: dict[str, Any]) -> None:
    """Validate the small JSON Schema vocabulary advertised by the saved MCP tools."""
    if schema.get("type") != "object" or not isinstance(schema.get("properties"), dict):
        raise CorosCommandError("COROS input schema requires review")
    properties = schema["properties"]
    required = schema.get("required", [])
    if not isinstance(required, list) or not all(isinstance(key, str) for key in required):
        raise CorosCommandError("COROS input schema requires review")
    if schema.get("additionalProperties") is False and set(arguments) - set(properties):
        raise CorosCommandError("arguments are not accepted by the discovered COROS schema")
    if any(key not in arguments for key in required):
        raise CorosCommandError("required COROS arguments are missing")
    for key, value in arguments.items():
        prop = properties.get(key)
        if not isinstance(prop, dict):
            raise CorosCommandError("arguments are not accepted by the discovered COROS schema")
        kind = prop.get("type")
        valid = (
            (kind == "string" and isinstance(value, str))
            or (kind == "integer" and type(value) is int)
            or (kind == "number" and type(value) in {int, float})
            or (
                kind == "array"
                and isinstance(value, list)
                and isinstance(prop.get("items"), dict)
                and all(
                    (prop["items"].get("type") == "integer" and type(item) is int)
                    or (prop["items"].get("type") == "string" and isinstance(item, str))
                    for item in value
                )
            )
        )
        if not valid:
            raise CorosCommandError("COROS arguments do not match the discovered schema")


def _date_string(value: date) -> str:
    return value.strftime("%Y%m%d")


def _history_arguments(
    start: date, end: date, limit: int, sport_type_codes: list[int] | None
) -> dict[str, Any]:
    if not isinstance(start, date) or not isinstance(end, date) or start > end:
        raise CorosCommandError("history dates are invalid")
    if (end - start).days > _MAX_HISTORY_DAYS:
        raise CorosCommandError("history range must not exceed 31 days")
    if type(limit) is not int or not 1 <= limit <= _MAX_HISTORY_LIMIT:
        raise CorosCommandError("history limit must be between 1 and 20")
    arguments: dict[str, Any] = {
        "startDate": _date_string(start),
        "endDate": _date_string(end),
        "limit": limit,
    }
    if sport_type_codes is not None:
        if not isinstance(sport_type_codes, list) or not all(
            type(code) is int for code in sport_type_codes
        ):
            raise CorosCommandError("sport type codes must be integer values")
        arguments["sportTypeCodes"] = sport_type_codes
    return arguments


def _activity_pair(label_id: str, sport_type: int) -> dict[str, Any]:
    if not isinstance(label_id, str) or not label_id or type(sport_type) is not int:
        raise CorosCommandError("COROS activity requires a labelId and integer sportType")
    try:
        label_id.encode('utf-8', errors='strict')
    except UnicodeEncodeError:
        raise CorosCommandError('COROS activity identity is not valid UTF-8') from None
    if not -(1 << 63) <= sport_type < (1 << 63):
        raise CorosCommandError('COROS activity sportType is outside the supported integer range')
    return {"labelId": label_id, "sportType": sport_type}


def _private_response(
    data_dir: Path, tool: str, schema: dict[str, Any], arguments: dict[str, Any], response: Any,
    *, observation_id: str | None = None,
) -> dict[str, Any]:
    payload = {
        "tool": tool,
        "schema": schema,
        "arguments": arguments,
        "acquired_at": int(time.time()),
        "response": response,
    }
    fit = tool in _FIT_TOOLS
    if fit:
        if observation_id is None:
            observation_id = secrets.token_hex(16)
        if not isinstance(observation_id, str) or not re.fullmatch('[0-9a-f]{32}', observation_id):
            raise CorosCommandError('invalid FIT observation ID')
        payload['observation_id'] = observation_id
    # Preserve normal UTF-8 and escape lone surrogates in provider JSON strings.
    try:
        encoded = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=not fit,
        ).encode("utf-8", errors="backslashreplace")
    except (TypeError, ValueError, RecursionError):
        raise CorosCommandError('COROS response is not a supported JSON envelope') from None
    if len(encoded) > (68_000_000 if tool in _FIT_TOOLS else 2_000_000):
        raise CorosCommandError('COROS response exceeds the private envelope byte limit')
    digest = hashlib.sha256(encoded).hexdigest()
    observation_suffix = f'-{observation_id}' if fit else ''
    filename = f"{int(time.time())}-{tool}-{digest[:16]}{observation_suffix}.json"
    temporary = f".{filename}.{secrets.token_hex(12)}.tmp"
    try:
        with ExitStack() as stack:
            directory = _open_data_directory(data_dir, stack)
            parents = []
            for component in ("raw", "coros-mcp"):
                parents.append(directory)
                try:
                    os.mkdir(component, mode=0o700, dir_fd=directory)
                except FileExistsError:
                    pass
                directory = os.open(component, _DIR_FLAGS, dir_fd=directory)
                stack.callback(os.close, directory)
                _private_directory(directory)
            fd = os.open(
                temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory,
            )
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(encoded)
                    handle.flush()
                    os.fsync(handle.fileno())
                if fit:
                    os.link(temporary, filename, src_dir_fd=directory, dst_dir_fd=directory)
                else:
                    os.replace(temporary, filename, src_dir_fd=directory, dst_dir_fd=directory)
                os.fsync(directory)
                for parent in reversed(parents):
                    os.fsync(parent)
            finally:
                try:
                    os.unlink(temporary, dir_fd=directory)
                except FileNotFoundError:
                    pass
    except (OSError, _Unresolved):
        raise CorosCommandError("private COROS response storage is unavailable or unsafe") from None
    provenance = {'sha256': digest, 'path': f'raw/coros-mcp/{filename}'}
    if fit:
        provenance['observation_id'] = observation_id
    return provenance


def _extract_response(value: Any) -> Any:
    """Keep direct structured values only; resource URIs are inert metadata."""
    if not isinstance(value, dict):
        return value
    if value.get("isError"):
        raise CorosToolError("COROS tool returned an error; private response review required")
    if value.get("structuredContent") is not None:
        return value["structuredContent"]
    if "json" in value:
        return value["json"]
    content = value.get("content")
    if isinstance(content, list):
        direct = []
        for item in content:
            if not isinstance(item, dict):
                continue
            if item.get("type") == "text" and isinstance(item.get("text"), str):
                try:
                    direct.append(json.loads(item["text"]))
                except json.JSONDecodeError:
                    direct.append({"text": item["text"]})
            elif item.get("type") in {"resource", "resource_link"}:
                # Deliberately retain no URI: resolving one could become an unintended request.
                direct.append({"resource": "not_fetched"})
        return direct[0] if len(direct) == 1 else direct
    return value


def _history_value(response: Any) -> Any:
    if not isinstance(response, dict):
        return response
    if response.get('isError'):
        raise CorosToolError('COROS history tool returned an error; private review required')
    if response.get('structuredContent') is not None:
        return response['structuredContent']
    if 'json' in response:
        return response['json']
    if 'activities' in response:
        return response
    content = response.get('content')
    if isinstance(content, list) and content and all(
        isinstance(item, dict) and item.get('type') == 'text'
        and isinstance(item.get('text'), str) for item in content
    ):
        try:
            values = [json.loads(item['text']) for item in content]
        except (ValueError, RecursionError):
            pass
        else:
            value = values[0] if len(values) == 1 else values
            records = value.get('activities') if isinstance(value, dict) else value
            if records != []:
                return value
    raise CorosCommandError('unrecognized COROS history envelope; schema review required')


def _records(response: Any) -> list[dict[str, Any]]:
    value = _history_value(response)
    if isinstance(value, str):
        # COROS history currently returns JSON-encoded display text. Only parse
        # explicit same-line identity pairs; do not infer IDs from titles or times.
        records = []
        for line in value.splitlines():
            if "LabelId" not in line and "SportType" not in line:
                continue
            match = re.fullmatch(
                r"\s*LabelId\s*:\s*([A-Za-z0-9_-]+)\s*\|\s*SportType\s*:\s*([0-9]{1,19})\s*",
                line,
            )
            if not match:
                raise CorosCommandError("unrecognized COROS identity text; schema review required")
            records.append({"labelId": match[1], "sportType": int(match[2])})
        if not records:
            raise CorosCommandError("COROS history text contains no recognized activity pairs")
    else:
        records = value.get("activities") if isinstance(value, dict) else value
    if not isinstance(records, list):
        raise CorosCommandError("unrecognized COROS history response; schema review required")
    checked: list[dict[str, Any]] = []
    for record in records:
        if not isinstance(record, dict):
            raise CorosCommandError("invalid COROS activity record")
        pair = _activity_pair(record.get("labelId"), record.get("sportType"))
        checked.append({**record, **pair})
    return checked


class CorosCommands:
    """Synchronous bounded operations for a CLI caller sharing the writer lock."""

    def __init__(
        self,
        data_dir: Path,
        store: Store,
        invoke: Callable[[McpOperation], Any],
        *,
        writer_locked: bool = False,
        clock=None,
        budget=None,
        connected_invoke=None,
    ):
        self.data_dir, self.store, self.invoke = data_dir, store, invoke
        self.budget = budget
        self.connected_invoke = connected_invoke
        self.writer_locked = writer_locked
        self.clock = clock if clock is not None else lambda: time.time()

    @classmethod
    def connected(cls, data_dir, store, *, budget=None, transport=None, timeout_seconds=30,
                  invoke=invoke_coros_operation, **kwargs):
        """Construct a command service for one invocation, with optional offline injection."""
        budget = budget if budget is not None else CorosTransportBudget()

        def connected_invoke(operation, before_send):
            return invoke(data_dir, operation, budget=budget, on_tool_admit=before_send,
                          timeout_seconds=timeout_seconds, **(
                              {} if transport is None else {'test_transport': transport}
                          ))

        return cls(
            data_dir, store, None, budget=budget, connected_invoke=connected_invoke, **kwargs,
        )

    def _with_cooldown(self, call):
        return call_with_cooldown(self.store, self.clock, call, budget=self.budget)

    def _writer_lock(self):
        from contextlib import nullcontext

        return (
            nullcontext() if self.writer_locked else exclusive_lock(self.data_dir / ".writer.lock")
        )

    def _call(
        self, tool: str, arguments: dict[str, Any], *, before_invoke=None, schema=None,
        observation_id=None,
    ) -> tuple[Any, dict[str, Any], dict[str, Any]]:
        """Invoke one tool and retain a pointer to its exact private response envelope."""
        if schema is None:
            schemas, _ = _load_schemas(self.data_dir)
            schema = schemas.get(tool)
        if schema is None:
            raise CorosCommandError("approved COROS tool is absent from saved schemas")
        _validate_arguments(schema, arguments)
        operation = McpOperation(tool, arguments)

        def call():
            if self.connected_invoke is not None:
                return self.connected_invoke(operation, before_invoke)
            # Injected logical-only clients cannot report when a POST is sent.
            if before_invoke is not None:
                before_invoke()
            return self.invoke(operation)

        response = self._with_cooldown(call)
        provenance = _private_response(
            self.data_dir, tool, schema, arguments, response, observation_id=observation_id,
        )
        if tool in _FIT_TOOLS:
            if isinstance(response, dict) and response.get("isError"):
                raise CorosToolError(
                    "COROS tool returned an error; private response review required"
                )
            # FIT acquisition validates the saved envelope without decoding opaque text blocks.
            return None, schema, provenance
        if tool == _HISTORY:
            return response, schema, provenance
        if tool == _DETAIL:
            if isinstance(response, dict) and response.get('isError'):
                raise CorosToolError(
                    'COROS tool returned an error; private response review required'
                )
            return detail_summary(response), schema, provenance
        return _extract_response(response), schema, provenance

    def history(
        self, start: date, end: date, *, limit: int = 20, sport_type_codes: list[int] | None = None
    ) -> list[dict[str, Any]]:
        return self.discover(start, end, limit=limit, sport_type_codes=sport_type_codes)[0]

    def discover(self, start, end, *, limit=20, sport_type_codes=None):
        arguments = _history_arguments(start, end, limit, sport_type_codes)
        with _LOCK, self._writer_lock():
            response, _, provenance = self._call(_HISTORY, arguments)
            activities = _records(response)
            if len(activities) > _MAX_HISTORY_LIMIT:
                raise CorosCommandError("COROS history exceeded the supported record bound")
            coverage = persist_history(self.store, arguments, activities, provenance, self.clock())
            return [
                {"labelId": item["labelId"], "sportType": item["sportType"]} for item in activities
            ], coverage

    def select(self, label_id: str, sport_type: int) -> None:
        pair = _activity_pair(label_id, sport_type)
        with _LOCK, self._writer_lock():
            with self.store.connection() as db:
                row = db.execute(
                    "SELECT sport FROM source_records WHERE provider='coros' AND external_id=?",
                    (pair["labelId"],),
                ).fetchone()
            if row is None or row["sport"] != str(pair["sportType"]):
                raise CorosCommandError("activity must be selected from known COROS history")
            self.store.set_state("coros:selected", pair)

    def _selected(self) -> dict[str, Any]:
        selected = self.store.get_state("coros:selected")
        if not isinstance(selected, dict):
            raise CorosCommandError(
                "select a known COROS activity before requesting details or FIT"
            )
        return _activity_pair(selected.get("labelId"), selected.get("sportType"))

    def detail(self) -> dict[str, Any]:
        with _LOCK, self._writer_lock():
            pair = self._selected()
            summary, _, provenance = self._call(_DETAIL, pair)
            result = {"source": pair, "provenance": provenance}
            if summary:
                result["summary"] = summary
            return result

    def laps(self) -> dict[str, Any]:
        with _LOCK, self._writer_lock():
            pair = self._selected()
            response, schema, raw_provenance = self._call(_LAPS, pair)
            provenance = raw_provenance
            return {"source": pair, "provenance": provenance}

    def fit(self, *, tool: str = "queryActivityFitFileDownloadUrls") -> dict[str, Any]:
        with _LOCK, self._writer_lock():
            pair = self._selected()
            from .live_fit import verified_completion

            if tool not in _FIT_TOOLS:
                raise CorosCommandError("FIT operation is not approved")
            if verified_completion(self, pair):
                return {"source": pair, "status": "already_downloaded"}
            return self._request_fit(tool, pair)

    def _request_fit(self, tool, pair, *, on_admit=None):
        """Request only; caller owns the lock and decides whether to commit FIT bytes."""
        if tool not in _FIT_TOOLS:
            raise CorosCommandError("FIT operation is not approved")
        schemas, _ = _load_schemas(self.data_dir)
        schema = schemas.get(tool)
        if schema is None:
            raise CorosCommandError("approved COROS tool is absent from saved schemas")
        arguments = dict(pair)
        properties = schema.get('properties')
        if isinstance(properties, dict) and 'limit' in properties:
            arguments["limit"] = 1
        observation_id = secrets.token_hex(16)

        def admit():
            def bind(db, now):
                on_admit(db, now, observation_id)

            reserve_fit(self.store, self.clock(), bind if on_admit is not None else None)

        _, _, provenance = self._call(
            tool, arguments, schema=schema, before_invoke=admit, observation_id=observation_id,
        )
        status = {"status": "available", "provenance": provenance}
        self.store.set_state(f"coros:fit_request:{pair['labelId']}:{pair['sportType']}", status)
        return {"source": pair, **status}
