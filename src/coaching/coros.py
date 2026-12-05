"""COROS MCP boundary: discover live schemas; do not invent endpoint/tool shapes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


class CorosError(RuntimeError):
    pass


class McpClient(Protocol):
    def list_tools(self) -> list[dict[str, Any]]: ...
    def call_tool(self, name: str, arguments: dict[str, Any]) -> Any: ...


WRITE_WORDS = ("create", "update", "delete", "upload", "write", "send")


@dataclass(frozen=True)
class CorosActivity:
    label_id: str
    sport_type: str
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
        response = self.client.call_tool(tool_name, arguments)
        records = response.get("activities", response) if isinstance(response, dict) else response
        output = []
        for record in records:
            label, sport = record.get("labelId"), record.get("sportType")
            if label and sport:
                output.append(CorosActivity(str(label), str(sport), record))
        return output

    def fit_arguments(self, activity: CorosActivity) -> dict[str, str]:
        return {"labelId": activity.label_id, "sportType": activity.sport_type}
