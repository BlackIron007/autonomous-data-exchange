"""Decode evidence without silently replacing earlier object members."""

import json
import math
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, NoReturn

exact_fields: ContextVar[frozenset[str]] = ContextVar("exact_fields", default=frozenset())


@contextmanager
def exact_scope(names: frozenset[str]) -> Iterator[None]:
    """Preserve approved columns only within this asynchronous record read."""
    token = exact_fields.set(names)
    try:
        yield
    finally:
        exact_fields.reset(token)


class _Number(str):
    """A JSON decimal lexeme awaiting its field name."""


def _source_value(value: Any, exact: bool = False) -> Any:
    if type(value) is _Number:
        return str(value) if exact else _finite_number(value)
    if isinstance(value, list):
        # Array members have no mapped name. Preserve their ordinary JSON type.
        for i, item in enumerate(value):
            value[i] = _source_value(item)
    return value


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
    return _decode(raw, _unique_fields)


def receipt_json(raw: bytes | str) -> Any:
    """Decode write evidence without normalizing a signed zero resource selector."""
    return _decode(raw, _unique_fields, parse_int=_signed_integer)


def _signed_integer(raw: str) -> int | float:
    # JSON permits -0. Preserve its sign as a number that cannot be mistaken
    # for a canonical integer ID. Other fields and sibling receipts stay usable.
    return -0.0 if raw == "-0" else int(raw)


def _decode(raw: bytes | str, hook: Callable, *, parse_int: Callable = int) -> Any:
    try:
        return json.loads(
            raw, object_pairs_hook=hook,
            parse_constant=_invalid_number, parse_float=_finite_number,
            parse_int=parse_int,
        )
    except RecursionError as exc:
        raise ValueError("Excessive JSON nesting") from exc


class SourceEvidenceError(ValueError):
    """Invalid source evidence without a trustworthy row boundary."""


class DisputedRow(dict):
    """Keep the field and presence evidence but never choose a disputed value."""

    def __init__(self, row: dict, competing: dict[str, list[Any]]):
        super().__init__(row)
        # A disputed scalar can veto ownership but cannot supply a mapped value.
        self.disputed = competing
        for name, observations in competing.items():
            if name in row:
                observations.append(row[name])
            self[name] = None


class SourcePage:
    """One parse. Only duplicates on the actual selected objects can be isolated."""

    def __init__(self, raw: bytes | str):
        self.disputed: set[int] = set()
        try:
            if exact_fields.get():
                self.body = _source_value(json.loads(
                    raw, object_pairs_hook=self._object, parse_float=_Number,
                    parse_constant=_invalid_number,
                ))
            else:
                self.body = _decode(raw, self._object)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise SourceEvidenceError("Invalid source JSON") from exc

    def _object(self, pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        if fields := exact_fields.get():
            pairs = [
                (name, _source_value(value, name in fields))
                for name, value in pairs
            ]
        row = dict(pairs)
        if len(row) == len(pairs):
            return row
        seen = set()
        repeated: dict[str, list[Any]] = {}
        # The final occurrence is already in row.
        for name, value in reversed(pairs):
            if name in seen:
                repeated.setdefault(name, []).append(value)
            seen.add(name)
        row = DisputedRow(row, repeated)
        self.disputed.add(id(row))
        return row

    def rows(self, selected: Any) -> list[dict[str, Any]]:
        records = source_rows(selected)
        if self.disputed and not self.disputed.issubset(map(id, records)):
            raise SourceEvidenceError("Ambiguous source envelope or projection")
        return records


def source_rows(selected: Any) -> list[dict[str, Any]]:
    if not isinstance(selected, list) or any(not isinstance(row, dict) for row in selected):
        raise SourceEvidenceError("Expected an array of source records")
    return selected


def same_json(left: Any, right: Any) -> bool:
    """Equality without implicit numeric promotion, including nested business values."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(same_json(v, right[k]) for k, v in left.items())
    if isinstance(left, list):
        return len(left) == len(right) and all(
            same_json(a, b) for a, b in zip(left, right, strict=True)
        )
    return left == right
