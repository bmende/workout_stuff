import asyncio

import pytest

from coaching.coros_connection import (
    DEFAULT_ENDPOINT,
    CorosConnectionError,
    OAuthMetadata,
    _discover_async,
    _requested_scope,
)


@pytest.mark.parametrize("regional", ["https://mcpus.coros.com/mcp", "https://mcpeu.coros.com/mcp"])
def test_global_discovery_rechecks_documented_region(tmp_path, monkeypatch, regional):
    calls = []
    metadata = OAuthMetadata(
        regional,
        "https://mcpus.coros.com",
        "https://mcpus.coros.com/oauth2/authorize",
        "https://mcpus.coros.com/oauth2/token",
        scopes=("openid", "mcp.tools", "offline_access"),
    )

    class Protocol:
        def __init__(self, **kwargs):
            pass

        async def discover(self, endpoint):
            calls.append(endpoint)
            return metadata

        async def run(self, endpoint, discovered, store, **kwargs):
            assert endpoint == regional
            assert discovered.resource == regional
            return [], "synthetic"

    monkeypatch.setattr("coaching.coros_connection.McpSdkProtocol", Protocol)
    result = asyncio.run(
        _discover_async(
            tmp_path,
            interactive=True,
            endpoint=DEFAULT_ENDPOINT,
            print_url=False,
            timeout_seconds=1,
        )
    )
    assert calls == [DEFAULT_ENDPOINT, regional]
    assert result["endpoint"] == regional
    assert _requested_scope(metadata.scopes) == "mcp.tools"


def test_global_discovery_rejects_arbitrary_resource(tmp_path, monkeypatch):
    class Protocol:
        def __init__(self, **kwargs):
            pass

        async def discover(self, endpoint):
            return OAuthMetadata(
                "https://attacker.example/mcp",
                "https://mcpus.coros.com",
                "https://mcpus.coros.com/oauth2/authorize",
                "https://mcpus.coros.com/oauth2/token",
            )

    monkeypatch.setattr("coaching.coros_connection.McpSdkProtocol", Protocol)
    with pytest.raises(CorosConnectionError, match="approved"):
        asyncio.run(
            _discover_async(
                tmp_path,
                interactive=True,
                endpoint=DEFAULT_ENDPOINT,
                print_url=False,
                timeout_seconds=1,
            )
        )
