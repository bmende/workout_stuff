"""Read the allowlisted metrics in COROS activity detail display text."""

import json
import re
from typing import Any

# Match exact labels and units seen in retained detail responses. The training
# load and effect values are provider scores, not physical measurements.
_METRICS = {
    'Average Cadence': ('average_cadence_spm', 'spm'),
    'Average Power': ('average_power_w', 'W'),
    'Average Stride Length': ('average_stride_length_m', 'm'),
    'Training Load': ('training_load', ''),
    'Aerobic TE': ('aerobic_training_effect', ''),
    'Anaerobic TE': ('anaerobic_training_effect', ''),
}
_NUMBER = r'[0-9]{1,9}(?:\.[0-9]{1,9})?'
_VALUES = {
    label: re.compile(_NUMBER + (r'[ \t]*' + re.escape(unit) if unit else ''))
    for label, (_, unit) in _METRICS.items()
}
_MAX_RESPONSE_BYTES = 2_000_000  # Same bound as the private detail envelope.
_MAX_LINES = 512


def detail_summary(response: Any) -> dict[str, float]:
    """Return recognized numeric metrics, never the provider's display text."""
    if isinstance(response, str):
        # Older archives saved the display text directly.
        text = response
    elif isinstance(response, dict):
        if response.get('isError') or response.get('structuredContent') is not None:
            return {}
        content = response.get('content')
        if not isinstance(content, list) or len(content) != 1:
            return {}
        block = content[0]
        if not isinstance(block, dict) or block.get('type') != 'text':
            return {}
        text = block.get('text')
    else:
        return {}

    if not isinstance(text, str) or len(text) > _MAX_RESPONSE_BYTES:
        return {}
    if text.lstrip().startswith('"'):
        try:
            text = json.loads(text)
        except (ValueError, RecursionError):
            return {}
        if not isinstance(text, str):
            return {}

    # Do not treat fragments of JSON, Markdown code blocks, or other wrappers
    # as a detail summary. Only a direct display body is supported.
    if text.lstrip().startswith(('{', '[', '"', '```')):
        return {}
    lines = text.split('\n', _MAX_LINES)
    if len(lines) > _MAX_LINES:
        return {}

    summary: dict[str, float] = {}
    seen: set[str] = set()
    for line in lines:
        label, sep, value = line.strip(' \t\r').partition(':')
        label = label.rstrip(' \t')
        if not sep or label not in _METRICS:
            continue
        name, unit = _METRICS[label]
        value = value.strip(' \t')
        if label in seen:
            summary.pop(name, None)
        elif _VALUES[label].fullmatch(value):
            number = value.removesuffix(unit).rstrip(' \t') if unit else value
            summary[name] = float(number)
        seen.add(label)
    return summary
