"""Decode evidence without silently replacing earlier object members."""

import json
import math
from typing import Any, NoReturn


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate JSON field")
    return fields


def _invalid_number(_: str) -> NoReturn:
    raise ValueError("Invalid JSON number")


def _finite_number(raw: str) -> float:
    value = float(raw)
    if not math.isfinite(value):
        _invalid_number(raw)
    return value


def strict_json(raw: bytes | str) -> Any:
    try:
        return json.loads(
            raw, object_pairs_hook=_unique_fields,
            parse_constant=_invalid_number, parse_float=_finite_number,
        )
    except RecursionError as exc:
        raise ValueError("Excessive JSON nesting") from exc
