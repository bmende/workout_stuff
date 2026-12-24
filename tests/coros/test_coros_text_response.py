import json

import pytest

from coaching.coros_commands import CorosCommandError, _records


def test_coros_json_string_history_with_nullable_structured_content():
    response = {
        "structuredContent": None,
        "isError": False,
        "content": [
            {
                "type": "text",
                "text": json.dumps(
                    "Synthetic history\nLabelId: synthetic-run | SportType: 100\n"
                    "LabelId: synthetic-ride | SportType: 200"
                ),
            }
        ],
    }
    assert _records(response) == [
        {"labelId": "synthetic-run", "sportType": 100},
        {"labelId": "synthetic-ride", "sportType": 200},
    ]


def test_coros_text_pair_format_change_fails_closed():
    with pytest.raises(CorosCommandError, match="identity text"):
        _records("LabelId: synthetic\nSportType: 100")


def test_coros_tool_error_is_not_a_record():
    with pytest.raises(CorosCommandError, match="tool returned an error"):
        _records({"isError": True, "structuredContent": {"activities": []}})
