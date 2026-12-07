"""COROS MCP boundary: discover live schemas; do not invent endpoint/tool shapes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


class CorosError(RuntimeError):
    pass


class McpClient(Protocol):
    def list_tools(self) -> list[dict[str, Any]]: ...
    def call_tool(self, name: str, arguments: dict[str, Any]) -> Any: ...


# Discovery does not grant permission to invoke arbitrary server-advertised tools.
READ_TOOLS = frozenset(
    {"querySportRecords", "getActivityDetail", "queryActivityLapData", "queryCustomActivityLapData"}
)


@dataclass(frozen=True)
class CorosActivity:
    label_id: str
    sport_type: int
    raw: dict[str, Any]


class CorosService:
    def __init__(self, client: McpClient):
        self.client = client

    def discover_read_only(self) -> list[dict[str, Any]]:
        tools = self.client.list_tools()
        # Discovery may show write tools, but no application command invokes them.
        # Retain schemas verbatim so callers can select only documented read operations.
        return tools

    def activities(self, tool_name: str, arguments: dict[str, Any]) -> list[CorosActivity]:
        if tool_name not in READ_TOOLS:
            raise CorosError("tool is not an approved activity read operation")
        response = self.client.call_tool(tool_name, arguments)
        records = response.get("activities") if isinstance(response, dict) else response
        if not isinstance(records, list):
            raise CorosError("unrecognized COROS activity response; schema review required")
        output = []
        for record in records:
            if not isinstance(record, dict):
                raise CorosError("invalid COROS activity record")
            label, sport = record.get("labelId"), record.get("sportType")
            if label is None or label == "" or type(sport) is not int:
                raise CorosError("COROS activity requires a labelId and integer sportType")
            output.append(CorosActivity(str(label), sport, record))
        return output

    def fit_arguments(self, activity: CorosActivity) -> dict[str, str | int]:
        return {"labelId": activity.label_id, "sportType": activity.sport_type}
