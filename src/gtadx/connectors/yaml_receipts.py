"""Structural provenance for single-resource YAML write selectors."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

import jmespath

from gtadx.connectors.http_receipts import Selector

Path = tuple[str | int, ...]


def _steps(node: dict[str, Any]) -> Iterator[str | int]:
    """Read decoded identifiers and literal indices from the installed parser."""
    kind = node["type"]
    if kind in {"field", "index"}:
        yield node["value"]
    elif kind in {"subexpression", "index_expression"}:
        for child in node["children"]:
            yield from _steps(child)
    elif kind not in {"identity", "current"}:
        raise ValueError("YAML receipt selectors require a single field path with fixed indices")


def _path(expression: str) -> tuple[Selector, Path, str]:
    compiled = jmespath.compile(expression)
    path = tuple(_steps(compiled.parsed))
    if not path or not isinstance(path[-1], str):
        raise ValueError("YAML receipt selectors must end in a resource field")
    return compiled.search, path[:-1], path[-1]


@dataclass(frozen=True)
class ReceiptPaths:
    identity: Selector
    created: Selector | None
    parent: Path
    fields: tuple[tuple[int, str], ...]

    def layers(self, raw: Any) -> Iterator[dict[str, Any]]:
        """Visit only selected envelopes. JMESPath alone collapses null and absent."""
        current = raw
        for depth in range(len(self.parent) + 1):
            step = self.parent[depth] if depth < len(self.parent) else None
            if isinstance(step, int):
                if not isinstance(current, list) or not -len(current) <= step < len(current):
                    raise ValueError("Missing indexed receipt object")
                current = current[step]
                continue
            if not isinstance(current, dict):
                raise ValueError("Expected a receipt object")
            for level, field in self.fields:
                if level == depth and field in current and current[field] is None:
                    raise ValueError("Null receipt field")
            yield current
            if step is None or step not in current:
                return
            current = current[step]


@lru_cache(maxsize=256)
def receipt_paths(identity: str, created: str | None) -> ReceiptPaths:
    extract_id, parent, key = _path(identity)
    fields = [(len(parent), key)]
    extract_created = None
    if created is not None:
        extract_created, flag_parent, flag = _path(created)
        outer, inner = sorted((parent, flag_parent), key=len)
        if inner[:len(outer)] != outer or (
            len(inner) > len(outer) and isinstance(inner[len(outer)], int)
        ):
            raise ValueError("YAML receipt identity and creation must share one resource path")
        fields.append((len(flag_parent), flag))
        if fields[0] == fields[1] or any(
            level < len(inner) and inner[level] == field for level, field in fields
        ):
            raise ValueError("YAML receipt selectors must identify distinct scalar fields")
        parent = inner
    return ReceiptPaths(extract_id, extract_created, parent, tuple(fields))
