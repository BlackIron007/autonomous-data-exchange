"""Strict evidence for single-resource JSON writes and HTTP refusal decisions."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import httpx

from gtadx.connectors.base import (
    WriteEffect,
    WriteOperationResult,
    conflicting_echo,
    destination_id,
    http_create_effect,
    uncertain_write,
)
from gtadx.strict_json import strict_json

if TYPE_CHECKING:
    from gtadx.connectors.http_resilience import HTTPWritePolicy

Selector = Callable[[Any], Any]
_DIAGNOSTICS = {
    "error", "errors", "odata.error", "error_description", "message", "code", "detail",
    "errorCode", "fields", "success", "created", "applied",
}


def receipt_body(response: httpx.Response) -> Any:
    """Parse once, including when OAuth and the dispatcher inspect the same reply."""
    if "gtadx.receipt" not in response.extensions:
        try:
            body = strict_json(response.content) if response.content else {}
        except ValueError:
            body = None
        response.extensions["gtadx.receipt"] = body
    return response.extensions["gtadx.receipt"]


def consistent_refusal(response: httpx.Response) -> bool:
    """Only empty or diagnostic-only challenges can authorize another mutation."""
    body = receipt_body(response)
    pending = list(body) if isinstance(body, list) else [body]
    if not pending or not all(isinstance(item, dict) for item in pending):
        return False
    while pending:
        item = pending.pop()
        if isinstance(item, dict):
            if item.keys() - _DIAGNOSTICS or any(
                item.get(k, False) is not False for k in ("success", "applied", "created")
            ):
                return False
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)
    return True


def _flag(value: Any) -> bool | None:
    if type(value) is bool:
        return value
    if isinstance(value, str):
        return {"true": True, "false": False}.get(value.strip().lower())
    return None


@dataclass(frozen=True)
class CreationReceipt:
    """Compiled endpoint contract. Only returned evidence can establish ownership."""

    id_field: str
    extract_id: Selector | None = None
    extract_created: Selector | None = None
    containers: tuple[tuple[Selector, str], ...] = ()
    relationships: tuple[str, ...] = ()
    client_assigned: bool = False
    upsert: bool = False
    update_only: bool = False

    def allows_refusal(self, response: httpx.Response) -> bool:
        if not consistent_refusal(response):
            return False
        body = receipt_body(response)
        # Configured selectors can also address diagnostic fields.
        try:
            flag = self.extract_created(body) if self.extract_created else None
            return (
                not (isinstance(body, dict) and self.id_field in body)
                and (not self.extract_id or self.extract_id(body) is None)
                and (flag is None or _flag(flag) is False)
            )
        except (ValueError, TypeError):
            return False

    def result(
        self, sid: str, response: httpx.Response, payload: dict[str, Any],
        policy: HTTPWritePolicy, prefix: list[WriteOperationResult],
    ) -> WriteOperationResult:
        if not response.is_success:
            if not self.allows_refusal(response):
                return uncertain_write(sid)
            policy.check_rate_limit(response, prefix)
            return policy.failure(sid, response)

        raw = receipt_body(response)
        # A declarative selector may address a single returned representation by index.
        body = raw[0] if self.extract_id and isinstance(raw, list) and len(raw) == 1 else raw
        if not isinstance(body, dict):
            return uncertain_write(sid)
        try:
            key = self.extract_id(raw) if self.extract_id else body.get(self.id_field)
            reported = self.extract_created(raw) if self.extract_created else None
            layers = [body]
            for select, field in self.containers:
                layer = select(raw)
                if layer is None:
                    continue
                if not isinstance(layer, dict) or (field in layer and layer[field] is None):
                    return uncertain_write(sid)
                if all(layer is not other for other in layers):
                    layers.append(layer)
        except (ValueError, TypeError):
            return uncertain_write(sid)
        assigned = payload.get(self.id_field) if self.client_assigned else None
        if key is None:
            key = assigned
        target = destination_id(key)
        # A bodyless fulfilment can lack a key. An explicit invalid key is disputed.
        if target is None and (key is not None or self.id_field in body):
            return uncertain_write(sid)
        created = _flag(reported)
        if reported is not None and created is None:
            return uncertain_write(sid)
        if assigned is not None and destination_id(assigned) != target:
            return uncertain_write(sid)
        observed = created
        for layer in layers:
            if (
                layer.get("success", True) is not True
                or layer.get("applied", True) is not True
                or any(layer.get(k) not in (None, [], "") for k in ("error", "errors", "errorCode"))
                or (self.id_field in layer and destination_id(layer[self.id_field]) != target)
                or any(conflicting_echo(payload, layer, f) for f in self.relationships)
            ):
                return uncertain_write(sid)
            if "created" in layer:
                direct = layer["created"]
                if type(direct) is not bool or (observed is not None and direct is not observed):
                    return uncertain_write(sid)
                observed = direct

        if not self.upsert and observed is False and (
            created is None or response.status_code == 201
        ):
            return uncertain_write(sid)
        if self.update_only and observed is True and created is None:
            return uncertain_write(sid)
        if target is None and observed is True:
            return uncertain_write(sid)
        effect = WriteEffect.UNKNOWN
        if self.extract_created:
            if created is False:
                effect = WriteEffect.UPDATED
            elif created is True and target is not None:
                effect = WriteEffect.CREATED
        elif self.update_only:
            effect = WriteEffect.UPDATED
        elif not self.upsert:
            effect = http_create_effect(response.status_code, key)
        return WriteOperationResult(
            source_id=sid, target_id=target, status="SUCCEEDED",
            status_code=response.status_code, effect=effect, created_payload=body,
        )
