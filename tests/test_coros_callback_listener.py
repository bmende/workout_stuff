import asyncio

import httpx

from coaching.coros_connection import _LoopbackCallback


def test_listener_survives_idle_request_timeout_and_unrelated_request():
    async def exercise():
        callback = _LoopbackCallback(timeout=2)
        callback.start()
        try:
            # Synchronize on two idle request timeouts, rather than assuming
            # browser consent completes within the server's short polling interval.
            for _ in range(2):
                await asyncio.to_thread(callback._thread.join, 0.15)
            assert callback._thread.is_alive()
            async with httpx.AsyncClient(trust_env=False) as client:
                wrong = await client.get(callback.redirect_uri.replace("/callback", "/favicon.ico"))
                assert wrong.status_code == 404
                response = await client.get(
                    callback.redirect_uri,
                    params={"code": "synthetic-code", "state": "synthetic-state"},
                )
                assert response.status_code == 200
            assert await callback.callback("https://mcpus.coros.com") == (
                "synthetic-code",
                "synthetic-state",
            )
            assert not callback._thread.is_alive()
        finally:
            await callback.close()

    asyncio.run(exercise())
