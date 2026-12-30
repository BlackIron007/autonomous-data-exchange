"""Strict evidence for single-resource JSON writes and HTTP refusal decisions."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import httpx

from gtadx.connectors.base import (
    CompensationEvidence,
    CompensationReceipt,
    WriteEffect,
    WriteOperationResult,
    conflicting_echo,
    destination_id,
    http_create_effect,
    uncertain_write,
)
from gtadx.strict_json import receipt_json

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
            body = receipt_json(response.content) if response.content else {}
        except ValueError:
            body = None
        response.extensions["gtadx.receipt"] = body
    return response.extensions["gtadx.receipt"]


def compensation_response(
    request: CompensationReceipt, response: httpx.Response, key: str,
    resource_fields: Iterable[str] = (),
) -> CompensationReceipt:
    """Only for a declared DELETE or PATCH on one exact resource URL."""
    if response.status_code == 204 and not response.content:
        return request.with_evidence(CompensationEvidence.VERIFIED)
    if response.status_code == 200:
        body = receipt_body(response)
        if request.action == "delete":
            if body == {"deletedId": request.target_id} or (
                isinstance(body, dict) and body.get("success") is True
                and destination_id(body.get(key)) == request.target_id
                and not body.keys() - {key, "success", "errors"} and body.get("errors", []) == []
            ):
                return request.with_evidence(CompensationEvidence.VERIFIED)
        elif (
            isinstance(body, dict) and destination_id(body.get(key)) == request.target_id
            and not body.keys() & {"error", "errors", "success", "created", "applied", "deletedId"}
            and body.keys() <= {key, *request.fields, *resource_fields}
            and all(field in body and body[field] is None for field in request.fields)
        ):
            return request.with_evidence(CompensationEvidence.VERIFIED)
    return request


def consistent_refusal(response: httpx.Response) -> bool:
    """Only empty or diagnostic-only challenges can authorize another mutation."""
    if "gtadx.diagnostic" not in response.extensions:
        response.extensions["gtadx.diagnostic"] = _diagnostic(receipt_body(response))
    return response.extensions["gtadx.diagnostic"]


def _diagnostic(body: Any) -> bool:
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
    layers: Callable[[Any], Iterable[dict[str, Any]]] | None = None
    indexed_root: bool = False
    relationships: tuple[str, ...] = ()
    client_assigned: bool = False
    upsert: bool = False
    update_only: bool = False

    def allows_refusal(
        self, response: httpx.Response, payload: dict[str, Any] | None = None,
    ) -> bool:
        if not consistent_refusal(response):
            return False
        if self.layers and not response.content:
            return True
        body = receipt_body(response)
        # Some APIs send arrays of diagnostics even for object-shaped resources.
        # Each diagnostic must be safe, including fields used as custom keys.
        if isinstance(body, list) and self.layers:
            if self.indexed_root:
                return len(body) == 1 and self._refusal_item(body, payload)
            return all(self._refusal_item(item, payload) for item in body)
        return self._refusal_item(body, payload)

    def _refusal_item(self, body: Any, payload: dict[str, Any] | None) -> bool:
        # Configured selectors can also address diagnostic fields.
        try:
            flag = self.extract_created(body) if self.extract_created else None
            if (self.extract_id and self.extract_id(body) is not None) or (
                flag is not None and _flag(flag) is not False
            ):
                return False
            layers = self.layers(body) if self.layers else (body,)
            return not any(
                self.id_field in layer or any(
                    conflicting_echo(payload or {}, layer, f) for f in self.relationships
                )
                for layer in layers if isinstance(layer, dict)
            )
        except (ValueError, TypeError):
            return False

    def result(
        self, sid: str, response: httpx.Response, payload: dict[str, Any],
        policy: HTTPWritePolicy, prefix: list[WriteOperationResult],
        *, patch_selector: str | None = None,
    ) -> WriteOperationResult:
        if not response.is_success:
            if not self.allows_refusal(response, payload):
                return uncertain_write(sid)
            policy.check_rate_limit(response, prefix)
            return policy.failure(sid, response)

        if patch_selector is not None and response.status_code not in (200, 204):
            return uncertain_write(sid)
        raw = receipt_body(response)
        # A declarative selector may address a single returned representation by index.
        body = raw[0] if self.indexed_root and isinstance(raw, list) and len(raw) == 1 else raw
        if not isinstance(body, dict):
            return uncertain_write(sid)
        try:
            key = self.extract_id(raw) if self.extract_id else body.get(self.id_field)
            reported = self.extract_created(raw) if self.extract_created else None
            layers = tuple(self.layers(raw)) if self.layers and response.content else (body,)
        except (ValueError, TypeError):
            return uncertain_write(sid)
        assigned = patch_selector
        if assigned is None and self.client_assigned:
            assigned = payload.get(self.id_field)
        if key is None:
            key = assigned
        target = destination_id(key)
        # A bodyless fulfilment can lack a key. An explicit invalid key is disputed.
        if target is None and (
            key is not None or self.id_field in body or (self.layers and response.content)
        ):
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

        if patch_selector is not None:
            if observed is True or (reported is not None and reported is not False):
                return uncertain_write(sid)
            return WriteOperationResult(
                source_id=sid, target_id=patch_selector, status="SUCCEEDED",
                status_code=response.status_code, effect=WriteEffect.UPDATED, created_payload=body,
            )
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
