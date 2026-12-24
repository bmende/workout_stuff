import json
from datetime import date, timedelta

import pytest

from coaching.coros_commands import CorosCommandError, CorosCommands
from coaching.storage import Store

TOOLS = [
    {
        "name": "querySportRecords",
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "required": [],
            "properties": {
                "startDate": {"type": "string"},
                "endDate": {"type": "string"},
                "limit": {"type": "integer"},
                "sportTypeCodes": {"type": "array", "items": {"type": "integer"}},
            },
        },
    },
    *[
        {
            "name": name,
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "required": ["labelId", "sportType"],
                "properties": {"labelId": {"type": "string"}, "sportType": {"type": "integer"}},
            },
        }
        for name in ("getActivityDetail", "queryActivityLapData")
    ],
    *[
        {
            "name": name,
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "required": [],
                "properties": {
                    "labelId": {"type": "string"},
                    "sportType": {"type": "integer"},
                    "limit": {"type": "integer"},
                    "startDate": {"type": "string"},
                    "endDate": {"type": "string"},
                },
            },
        }
        for name in ("downloadActivityFitFiles", "queryActivityFitFileDownloadUrls")
    ],
]


class Invoker:
    def __init__(self):
        self.calls = []

    def __call__(self, operation):
        self.calls.append(operation)
        if operation.tool_name == "querySportRecords":
            return {"structuredContent": {"activities": [{"labelId": "known", "sportType": 0}]}}
        if operation.tool_name == "queryActivityFitFileDownloadUrls":
            return {
                "content": [
                    {"type": "resource", "resource": {"uri": "https://secret.example/signed"}}
                ]
            }
        return {"json": {"ok": True}}


@pytest.fixture
def commands(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir(mode=0o700)
    (raw / "coros-mcp-tools.json").write_text(json.dumps({"tools": TOOLS}))
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    invoker = Invoker()
    return CorosCommands(tmp_path, store, invoker), invoker, store


def test_history_is_bounded_schema_checked_and_preserves_numeric_zero(commands):
    service, invoker, _ = commands
    result = service.history(date(2025, 1, 1), date(2025, 2, 1), limit=20, sport_type_codes=[0])
    assert result == [{"labelId": "known", "sportType": 0}]
    assert invoker.calls[0].arguments == {
        "startDate": "20250101",
        "endDate": "20250201",
        "limit": 20,
        "sportTypeCodes": [0],
    }
    with pytest.raises(CorosCommandError, match="31"):
        service.history(date(2025, 1, 1), date(2025, 1, 1) + timedelta(days=32))
    with pytest.raises(CorosCommandError, match="1 and 20"):
        service.history(date(2025, 1, 1), date(2025, 1, 2), limit=21)


def test_selected_pair_required_for_detail_laps_and_fit(commands):
    service, invoker, _ = commands
    with pytest.raises(CorosCommandError, match="select"):
        service.detail()
    service.history(date(2025, 1, 1), date(2025, 1, 2))
    with pytest.raises(CorosCommandError, match="selected from known"):
        service.select("other", 0)
    service.select("known", 0)
    assert service.detail()["source"] == {"labelId": "known", "sportType": 0}
    assert service.laps()["source"] == {"labelId": "known", "sportType": 0}
    assert [call.tool_name for call in invoker.calls][-2:] == [
        "getActivityDetail",
        "queryActivityLapData",
    ]


def test_raw_provenance_is_private_and_response_resource_is_not_fetched_or_returned(
    commands, tmp_path
):
    service, _, _ = commands
    service.history(date(2025, 1, 1), date(2025, 1, 2))
    service.select("known", 0)
    result = service.fit()
    assert result["status"] == "available"
    assert "secret.example" not in json.dumps(result)
    raw = tmp_path / result["provenance"]["path"]
    assert raw.exists()
    assert raw.stat().st_mode & 0o077 == 0
    saved = json.loads(raw.read_text())
    assert saved["tool"] == "queryActivityFitFileDownloadUrls"
    assert saved["schema"] == TOOLS[-1]["inputSchema"]


def test_detail_returns_numeric_summary_and_private_provenance(commands, tmp_path):
    service, _, _ = commands
    service.history(date(2025, 1, 1), date(2025, 1, 2))
    service.select('known', 0)
    response = {
        'content': [{'type': 'text', 'text': json.dumps(
            'Average Power: 175 W\nTraining Load: 0\nNotes: synthetic private text'
        )}],
        'structuredContent': None,
        'isError': False,
    }
    service.invoke = lambda _: response

    result = service.detail()

    assert result['summary'] == {'average_power_w': 175, 'training_load': 0}
    assert 'synthetic private text' not in json.dumps(result)
    saved = tmp_path / result['provenance']['path']
    assert saved.stat().st_mode & 0o777 == 0o600
    assert json.loads(saved.read_text())['response'] == response


def test_private_response_preserves_existing_json_encoding_policy(commands, tmp_path):
    import math

    service, _, store = commands
    pair = {"labelId": "known", "sportType": 0}
    store.upsert_source("coros", "known", pair, sport="0")
    service.select("known", 0)
    service.invoke = lambda _: {"structuredContent": {
        "title": "caf\u00e9", "values": [float("nan"), float("inf"), -float("inf")],
    }}
    result = service.detail()
    encoded = (tmp_path / result["provenance"]["path"]).read_bytes()
    assert "caf\u00e9".encode("utf-8") in encoded
    assert b"[NaN,Infinity,-Infinity]" in encoded
    values = json.loads(encoded)["response"]["structuredContent"]["values"]
    assert math.isnan(values[0]) and values[1:] == [float("inf"), -float("inf")]


def test_fit_uses_discovered_arguments_and_retains_raw_response(commands, tmp_path):
    service, invoker, store = commands
    service.history(date(2025, 1, 1), date(2025, 1, 2))
    service.select("known", 0)
    schemas = json.loads((tmp_path / "raw" / "coros-mcp-tools.json").read_text())
    for tool in schemas["tools"]:
        if tool["name"] == "downloadActivityFitFiles":
            tool["inputSchema"] = {
                "type": "object",
                "additionalProperties": False,
                "required": ["labelId", "sportType"],
                "properties": {
                    "labelId": {"type": "string"},
                    "sportType": {"type": "integer"},
                },
            }
    (tmp_path / "raw" / "coros-mcp-tools.json").write_text(json.dumps(schemas))

    result = service.fit(tool="downloadActivityFitFiles")

    assert result["status"] == "available"
    assert invoker.calls[-1].tool_name == "downloadActivityFitFiles"
    assert invoker.calls[-1].arguments == {"labelId": "known", "sportType": 0}
    saved = json.loads((tmp_path / result["provenance"]["path"]).read_text())
    assert saved["response"] == {"json": {"ok": True}}
    assert store.get_state("coros:fit_request:known:0")["status"] == "available"


def test_fit_quota_is_durable_and_legacy_download_marker_does_not_skip_call(commands):
    service, invoker, store = commands
    service.history(date(2025, 1, 1), date(2025, 1, 2))
    service.select("known", 0)
    marker = {"status": "downloaded"}
    store.set_state("coros:fit:known:0", marker)
    assert service.fit()["status"] == "available"
    assert len(invoker.calls) == 2
    assert store.get_state("coros:fit:known:0") == marker
    store.set_state("coros:fit_quota", {"started_at": 9_999_999_999, "attempts": 50})
    with pytest.raises(CorosCommandError, match="quota"):
        service.fit()


def test_saved_schema_is_revalidated_before_invocation(commands, tmp_path):
    service, invoker, _ = commands
    schemas = json.loads((tmp_path / "raw" / "coros-mcp-tools.json").read_text())
    for tool in schemas["tools"]:
        if tool["name"] == "querySportRecords":
            tool["inputSchema"]["properties"].pop("limit")
    (tmp_path / "raw" / "coros-mcp-tools.json").write_text(json.dumps(schemas))
    with pytest.raises(CorosCommandError, match="accepted"):
        service.history(date(2025, 1, 1), date(2025, 1, 2))
    assert invoker.calls == []
