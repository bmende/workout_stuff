import json

import pytest

from coaching.coros_detail import detail_summary

DISPLAY = (
    'Synthetic activity\n'
    'Average Cadence: 163 spm\n'
    'Average Power: 218 W\n'
    'Average Stride Length: 1.234 m\n'
    'Training Load: 75\n'
    'Aerobic TE: 3.25\n'
    'Anaerobic TE: 0\n'
    'Distance: 4.25 km\n'
    'Notes: synthetic private text'
)
EXPECTED = {
    'average_cadence_spm': 163,
    'average_power_w': 218,
    'average_stride_length_m': 1.234,
    'training_load': 75,
    'aerobic_training_effect': 3.25,
    'anaerobic_training_effect': 0,
}


def mcp(text):
    return {
        'content': [{'type': 'text', 'text': text}],
        'structuredContent': None,
        'isError': False,
    }


@pytest.mark.parametrize('response', [DISPLAY, mcp(DISPLAY), mcp(json.dumps(DISPLAY))])
def test_recognizes_allowlisted_metrics_only(response):
    assert detail_summary(response) == EXPECTED


def test_omits_duplicates_ambiguous_units_and_nonfinite_values():
    assert detail_summary(
        'Average Cadence: 200 rpm\n'
        'Average Power: 230 W\n'
        'Average Power: 231 W\n'
        'Average Stride Length: 120 cm\n'
        'Training Load: NaN\n'
        'Aerobic TE: 2.5 (unverified)\n'
        'Anaerobic TE: 0\n'
        'Note: Average Cadence: 200 spm\n'
    ) == {'anaerobic_training_effect': 0}


@pytest.mark.parametrize('response', [
    {'json': {'training_load': 75}},
    dict(mcp(DISPLAY), structuredContent={}),
    dict(mcp(DISPLAY), isError=True),
    {'content': [{'type': 'resource_link', 'text': DISPLAY}]},
    {'content': mcp(DISPLAY)['content'] * 2},
    mcp(json.dumps({'display': DISPLAY})),
    mcp(json.dumps(json.dumps(DISPLAY))),
    '```\n' + DISPLAY + '\n```',
    'x' * 2_000_001,
    '\n' * 512 + DISPLAY,
])
def test_unrecognized_or_out_of_bound_bodies_emit_no_summary(response):
    assert detail_summary(response) == {}
