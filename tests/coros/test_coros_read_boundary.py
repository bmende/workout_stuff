import pytest

from coaching.coros import CorosError, CorosService


class Client:
    def __init__(self, response):
        self.response = response
        self.calls = []

    def call_tool(self, name, arguments):
        self.calls.append(name)
        return self.response


def test_coros_write_tool_never_called():
    client = Client([])
    with pytest.raises(CorosError, match="approved"):
        CorosService(client).activities("deleteActivity", {})
    assert not client.calls


def test_coros_numeric_sport_zero_preserved():
    service = CorosService(Client({"activities": [{"labelId": "synthetic", "sportType": 0}]}))
    activity = service.activities("querySportRecords", {})[0]
    assert service.fit_arguments(activity) == {"labelId": "synthetic", "sportType": 0}


@pytest.mark.parametrize(
    "response", [{"unknown": []}, [None], [{"labelId": "x", "sportType": "1"}]]
)
def test_coros_unknown_response_rejected(response):
    with pytest.raises(CorosError):
        CorosService(Client(response)).activities("querySportRecords", {})
