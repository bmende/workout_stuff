import io
import time
from email.message import Message

from test_storage_safety import minimal_fit

import coaching.downloads as downloads


def test_production_pinned_response_adapter_reads_stdlib_shape(tmp_path, monkeypatch):
    body = minimal_fit()
    captured = {}

    class Response:
        status = 200
        headers = Message()
        headers["content-length"] = str(len(body))

        def __init__(self):
            self.reader = io.BytesIO(body)

        def read(self, size):
            return self.reader.read(size)

        def close(self):
            pass

    class Connection:
        sock = None

        def __init__(self, host, address, timeout):
            captured.update(host=host, address=address)

        def request(self, method, target, headers):
            captured["headers"] = headers

        def getresponse(self):
            return Response()

        def close(self):
            pass

    monkeypatch.setattr(downloads, "_PinnedHTTPSConnection", Connection)

    def resolver(*args, **kwargs):
        return [(2, 1, 6, "", ("8.8.8.8", 443))]

    response, connection = downloads._pinned_response(
        "https://files.example/fit", resolver, time.monotonic() + 5, 1
    )
    assert response.status_code == 200
    assert b"".join(downloads._iter_response_bytes(response, time.monotonic() + 5)) == body
    assert captured["address"] == "8.8.8.8"
    assert "Authorization" not in captured["headers"]
    assert "Cookie" not in captured["headers"]
