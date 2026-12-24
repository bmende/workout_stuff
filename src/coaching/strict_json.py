"""Decode retained JSON without collapsing ambiguous objects or nonfinite numbers."""

import json
import math


def _unique_object(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError('duplicate JSON keys')
    return result


def _reject_constant(_):
    raise ValueError('non-JSON constant')


def _finite_float(value):
    result = float(value)
    if not math.isfinite(result):
        raise ValueError('nonfinite JSON number')
    return result


def strict_json_loads(value):
    """Callers enforce byte limits before parsing."""
    return json.loads(value, object_pairs_hook=_unique_object, parse_constant=_reject_constant,
                      parse_float=_finite_float)
