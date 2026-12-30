"""GraphQL protocol driver: __schema + SDL fallback, depth/cost budgets, 200 OK errors."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, Literal

import graphql
import httpx
import pyarrow as pa
from pydantic import BaseModel

from gtadx.auth.broker import ConnectionBroker
from gtadx.connectors.base import (
    BatchRetryableError,
    CompensationEvidence,
    CompensationReceipt,
    WriteEvidence,
    WriteOperationResult,
    compensation_request,
    destination_id,
    uncertain_write,
)
from gtadx.connectors.http_receipts import receipt_body
from gtadx.connectors.http_resilience import (
    DEFAULT_HTTP_WRITE,
    OperationPolicies,
    request_with_transient_retry,
    write_headers,
)
from gtadx.connectors.identity import fingerprint, validate_local_selectors
from gtadx.schema.arrow_codec import entity_to_arrow_schema, source_records
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    SchemaCatalog,
    SideEffectDescriptor,
)
from gtadx.security.ssrf import create_guarded_async_client
from gtadx.strict_json import SourceEvidenceError, SourcePage, strict_json

SleepFn = Callable[[float], Awaitable[None]]

_GQL_SCALAR_MAP: dict[str, FieldType] = {
    "Int": FieldType.INT64,
    "Float": FieldType.FLOAT64,
    "Boolean": FieldType.BOOLEAN,
    "DateTime": FieldType.TIMESTAMP_UTC,
    "Date": FieldType.DATE,
    "JSON": FieldType.JSON,
    "ID": FieldType.STRING,
    "String": FieldType.STRING,
}


class QueryBudget(BaseModel):
    """Prevents recursive type expansion and leaky-bucket cost exhaustion."""

    max_depth: int = 2
    max_fields: int = 25
    page_size: int = 50
    min_available_cost: int = 100


def _unwrap_gql_type(type_ref: dict[str, Any]) -> tuple[str, str, bool, bool]:
    """Return (kind, name, nullable, is_list) from a GraphQL introspection typeRef."""
    nullable = True
    is_list = False
    cur = type_ref
    while cur:
        kind = cur.get("kind", "")
        if kind == "NON_NULL":
            nullable = False
            cur = cur.get("ofType") or {}
        elif kind == "LIST":
            is_list = True
            cur = cur.get("ofType") or {}
        else:
            return kind, str(cur.get("name") or ""), nullable, is_list
    return "SCALAR", "String", nullable, is_list


def introspection_to_catalog(
    schema_dict: dict[str, Any],
    *,
    system_name: str = "graphql_api",
) -> SchemaCatalog:
    """Compile a GraphQL __schema introspection dict into Canonical Schema IR."""
    root_names = {
        (schema_dict.get("queryType") or {}).get("name"),
        (schema_dict.get("mutationType") or {}).get("name"),
        (schema_dict.get("subscriptionType") or {}).get("name"),
    }
    raw_types = {
        t["name"]: t
        for t in schema_dict.get("types", [])
        if t.get("name") and not str(t["name"]).startswith("__") and t["name"] not in root_names
    }

    object_names = {name for name, t in raw_types.items() if t.get("kind") == "OBJECT"}
    entities: dict[str, EntitySchema] = {}

    for type_name, tdef in raw_types.items():
        if tdef.get("kind") != "OBJECT":
            continue
        fields: list[FieldSchema] = []
        fk_edges: list[ForeignKeyEdge] = []
        pk_name = "id"

        for fld in tdef.get("fields") or []:
            kind, ref_name, nullable, is_list = _unwrap_gql_type(fld["type"])
            if kind == "OBJECT" and ref_name in object_names and not is_list:
                # Represent single object relation as a FK field `<name>_id` -> target.id.
                fk_field = f"{fld['name']}_id"
                fields.append(
                    FieldSchema(
                        name=fk_field,
                        field_type=FieldType.STRING,
                        nullable=nullable,
                    )
                )
                fk_edges.append(
                    ForeignKeyEdge(
                        source_entity=type_name,
                        source_field=fk_field,
                        target_entity=ref_name,
                        target_field="id",
                        nullable=nullable,
                    )
                )
            elif kind in {"SCALAR", "ENUM"} and not is_list:
                ftype = _GQL_SCALAR_MAP.get(ref_name, FieldType.STRING)
                is_pk = fld["name"] == "id" or ref_name == "ID"
                if is_pk:
                    pk_name = fld["name"]
                fields.append(
                    FieldSchema(
                        name=fld["name"],
                        field_type=ftype,
                        nullable=nullable,
                        is_primary_key=is_pk,
                    )
                )

        if fields:
            entities[type_name] = EntitySchema(
                name=type_name,
                primary_key=pk_name,
                fields=fields,
                foreign_keys=fk_edges,
            )

    return SchemaCatalog(system_name=system_name, protocol="graphql", entities=entities)


class GraphQLConnector:
    """GraphQL driver supporting __schema/SDL introspection, QueryBudget, and 200 OK errors."""

    def __init__(
        self,
        endpoint_url: str,
        *,
        system_name: str = "graphql_api",
        sdl_text: str | None = None,
        allow_private_network: bool = False,
        auth_profile: str | None = None,
        broker: ConnectionBroker | None = None,
        inner_transport: httpx.AsyncBaseTransport | None = None,
        write_policies: OperationPolicies | None = None,
        query_budget: QueryBudget | None = None,
        payload_error_field: str = "userErrors",
        non_application_codes: dict[tuple[str, str], frozenset[str]] | None = None,
        sleep_fn: SleepFn = asyncio.sleep,
    ) -> None:
        self.endpoint_url = endpoint_url
        self.system_name = system_name
        self.sdl_text = sdl_text
        self.auth_profile = auth_profile
        self.broker = broker
        self.budget = query_budget or QueryBudget()
        self.payload_error_field = payload_error_field
        self._non_application_codes = dict(non_application_codes or {})
        self._sleep = sleep_fn
        self._client = create_guarded_async_client(
            base_url=endpoint_url,
            allow_private_network=allow_private_network,
            inner_transport=inner_transport,
        )
        self._token_client = create_guarded_async_client(
            base_url="",
            allow_private_network=allow_private_network,
            inner_transport=inner_transport,
            follow_redirects=False,
            validate_base_url=False,
        )
        self._catalog: SchemaCatalog | None = None
        self._raw_schema: dict[str, Any] = {}
        self.throttle_pauses: list[float] = []
        self._write_policies = dict(write_policies or {})

    async def _auth_headers(self) -> dict[str, str]:
        if self.broker is not None and self.auth_profile is not None:
            return await self.broker.get_auth_headers(self.auth_profile, self._token_client)
        return {}

    async def _request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        return await request_with_transient_retry(
            self._client,
            method,
            url,
            broker=self.broker,
            auth_profile=self.auth_profile,
            token_client=self._token_client,
            headers=headers,
            sleep_fn=self._sleep,
            **kwargs,
        )

    def destination_address(self, schema: EntitySchema) -> str:
        # The mutation convention used by this adapter addresses exactly the id field.
        if not schema.scalar_id_represents("id"):
            return ""
        return fingerprint(str(self._client.base_url), self.auth_profile, schema.name)

    async def discover_schema(self) -> SchemaCatalog:
        """Introspect __schema or fall back to user-supplied SDL when introspection is disabled."""
        introspection_q = graphql.get_introspection_query(descriptions=False)
        resp = await self._request("POST", "", json={"query": introspection_q}, read_only=True)

        schema_dict: dict[str, Any] | None = None
        if resp.status_code == 200:
            payload = strict_json(resp.content)
            if payload.get("data", {}).get("__schema"):
                schema_dict = payload["data"]["__schema"]

        if schema_dict is None:
            if not self.sdl_text:
                resp.raise_for_status()
                raise RuntimeError("GraphQL __schema introspection disabled and no sdl_text given")
            gql_schema = graphql.build_schema(self.sdl_text)
            schema_dict = graphql.introspection_from_schema(gql_schema)["__schema"]

        self._raw_schema = schema_dict
        self._catalog = introspection_to_catalog(schema_dict, system_name=self.system_name)
        return self._catalog

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    def build_selection_set(self, type_name: str) -> str:
        """Synthesize a depth- and field-budgeted GraphQL selection set (stops recursion)."""
        types_by_name = {t["name"]: t for t in self._raw_schema.get("types", []) if t.get("name")}
        remaining = [self.budget.max_fields]

        def _render(tname: str, depth: int, visited: set[str]) -> str:
            tdef = types_by_name.get(tname)
            if tdef is None or depth > self.budget.max_depth or remaining[0] <= 0:
                return ""
            selected: list[str] = []
            for fld in tdef.get("fields") or []:
                if remaining[0] <= 0:
                    break
                kind, ref_name, _, _ = _unwrap_gql_type(fld["type"])
                if kind in {"SCALAR", "ENUM"}:
                    selected.append(fld["name"])
                    remaining[0] -= 1
                elif kind == "OBJECT" and depth < self.budget.max_depth and ref_name not in visited:
                    sub = _render(ref_name, depth + 1, visited | {ref_name})
                    if sub:
                        selected.append(f"{fld['name']} {sub}")
                        remaining[0] -= 1
            return "{ " + " ".join(selected) + " }" if selected else ""

        return _render(type_name, 0, {type_name})

    async def _maybe_throttle(self, payload: dict[str, Any]) -> None:
        throttle = (
            payload.get("extensions", {}).get("cost", {}).get("throttleStatus")
            if isinstance(payload, dict)
            else None
        )
        if not isinstance(throttle, dict):
            return
        available = float(throttle.get("currentlyAvailable", 1000))
        restore_rate = max(1.0, float(throttle.get("restoreRate", 50)))
        if available < self.budget.min_available_cost:
            deficit = self.budget.min_available_cost - available
            wait_sec = round(deficit / restore_rate, 3)
            self.throttle_pauses.append(wait_sec)
            await self._sleep(wait_sec)

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
    ) -> AsyncIterator[pa.Table]:
        """Execute depth-budgeted cursor-paginated GraphQL queries into Arrow tables."""
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities[entity]
        arrow_schema = entity_to_arrow_schema(ent_schema)
        selection = self.build_selection_set(entity) or f"{{ {ent_schema.primary_key} }}"
        query_name = entity[0].lower() + entity[1:] + "s"
        cursor: str | None = None
        cap = max(1, int(max_rows)) if max_rows is not None else None
        yielded = 0

        while True:
            page_limit = min(batch_size, self.budget.page_size)
            if cap is not None:
                page_limit = min(page_limit, max(1, cap - yielded))
            query = (
                f"query($first: Int, $after: String) {{ "
                f"{query_name}(first: $first, after: $after) {{ "
                f"nodes {selection} pageInfo {{ hasNextPage endCursor }} }} }}"
            )
            resp = await self._request(
                "POST",
                "",
                json={"query": query, "variables": {"first": page_limit, "after": cursor}},
                idempotent=True,
                read_only=True,
            )
            if resp.status_code == 429:
                raise BatchRetryableError(
                    "GraphQL rate limit 429",
                    status_code=429,
                    retry_after=resp.headers.get("Retry-After"),
                )
            resp.raise_for_status()
            page = SourcePage(resp.content)
            body = page.body
            if not isinstance(body, dict) or body.get("errors"):
                raise SourceEvidenceError("Invalid GraphQL response")
            data = body.get("data")
            conn = data.get(query_name) if isinstance(data, dict) else None
            if not isinstance(conn, dict):
                raise SourceEvidenceError("Missing GraphQL connection")
            nodes = page.rows(conn.get("nodes"))
            await self._maybe_throttle(body)
            if nodes:
                if cap is not None:
                    nodes = nodes[: max(0, cap - yielded)]
                yield source_records(nodes, arrow_schema)
                yielded += len(nodes)
            if cap is not None and yielded >= cap:
                break
            page_info = conn.get("pageInfo", {})
            if not isinstance(page_info, dict) or not isinstance(
                page_info.get("hasNextPage", False), bool
            ):
                raise SourceEvidenceError("Invalid GraphQL pagination")
            if not page_info.get("hasNextPage"):
                break
            cursor = page_info.get("endCursor")
            if not isinstance(cursor, str) or not cursor:
                raise SourceEvidenceError("Missing GraphQL cursor")

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
        idempotency_key: str | None = None,
    ) -> list[WriteOperationResult]:
        """Execute aliased GraphQL mutations and parse HTTP 200 OK partial errors/userErrors."""
        if self._catalog is None:
            await self.discover_schema()
        rows = batch.to_pylist()
        if not rows:
            return []

        op_prefix = "create" if mode == "insert" else "update"
        policy = self._write_policies.get((entity, mode), DEFAULT_HTTP_WRITE)
        refusal_codes = self._non_application_codes.get((entity, mode), frozenset())
        error_fields = "field message code" if refusal_codes else "field message"
        mutation_parts: list[str] = []
        source_ids: list[str] = []
        aliases: list[str] = []

        for idx, row in enumerate(rows):
            payload = dict(row)
            src_id = str(payload.pop(source_id_field, ""))
            source_ids.append(src_id)
            alias = f"m{idx}"
            aliases.append(alias)
            args_str = ", ".join(f"{k}: {json.dumps(v)}" for k, v in payload.items())
            mutation_parts.append(
                f"{alias}: {op_prefix}{entity}(input: {{ {args_str} }}) {{ "
                f"{entity[0].lower() + entity[1:]} {{ {id_field} }} "
                f"{self.payload_error_field} {{ {error_fields} }} }}"
            )

        query = "mutation { " + " ".join(mutation_parts) + " }"
        resp = await self._request(
            "POST", "", json={"query": query}, headers=write_headers(idempotency_key),
            write_policy=policy,
        )
        policy.check_rate_limit(resp)
        if not resp.is_success and resp.status_code != 400:
            return [policy.failure(sid, resp) for sid in source_ids]
        if resp.status_code in {202, 204}:
            return [
                WriteOperationResult(
                    source_id=sid, status="SUCCEEDED", status_code=resp.status_code
                )
                for sid in source_ids
            ]
        body = receipt_body(resp)
        if not isinstance(body, dict):
            return [uncertain_write(sid) for sid in source_ids]
        await self._maybe_throttle(body)

        errors = body.get("errors", [])
        if not isinstance(errors, list):
            return [uncertain_write(sid) for sid in source_ids]
        # Request validation runs before any resolver. Execution errors can
        # occur after a mutation commits, even at the root alias.
        replayed = resp.extensions.get("write_replayed")
        if not replayed and "data" not in body and errors and all(
            isinstance(err, dict)
            and "path" not in err
            and isinstance(err.get("extensions"), dict)
            and err["extensions"].get("code") in (
                "GRAPHQL_VALIDATION_FAILED", "GRAPHQL_PARSE_FAILED"
            )
            for err in errors
        ):
            return [
                WriteOperationResult(
                    # HTTP 200 describes the envelope, not an executed mutation.
                    source_id=sid, status="REJECTED",
                    status_code=400 if resp.status_code == 400 else None,
                    evidence=WriteEvidence.NOT_APPLIED,
                    error="Mutation request failed validation before execution.",
                )
                for sid in source_ids
            ]
        data = body.get("data")
        if resp.status_code == 400 or not isinstance(data, dict):
            return [uncertain_write(sid) for sid in source_ids]
        affected = set()
        known = set(aliases)
        for err in errors:
            path = err.get("path") if isinstance(err, dict) else None
            if not isinstance(path, list) or not path or not isinstance(path[0], str):
                return [uncertain_write(sid) for sid in source_ids]
            if path[0] not in known:
                return [uncertain_write(sid) for sid in source_ids]
            affected.add(path[0])
        lower_ent = entity[0].lower() + entity[1:]
        results: list[WriteOperationResult] = []

        for alias, src_id in zip(aliases, source_ids, strict=True):
            item_data = data.get(alias)
            if alias in affected or not isinstance(item_data, dict):
                results.append(uncertain_write(src_id))
                continue

            obj = item_data.get(lower_ent)
            user_errors = item_data.get(self.payload_error_field) or []
            if user_errors:
                # A message (even with a field path) may describe a post-commit failure.
                if replayed or obj is not None or not isinstance(user_errors, list) or not all(
                    isinstance(e, dict) and isinstance(e.get("code"), str)
                    and e["code"].strip() and e["code"] in refusal_codes
                    and isinstance(e.get("message"), str)
                    and e["message"].strip() for e in user_errors
                ):
                    results.append(uncertain_write(src_id))
                    continue
                msg = "; ".join(
                    f"{e.get('field', '*')}: {e.get('message', e)}" for e in user_errors
                )
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        status="REJECTED",
                        evidence=WriteEvidence.NOT_APPLIED,
                        error=msg,
                    )
                )
                continue

            if not isinstance(obj, dict) or destination_id(obj.get(id_field)) is None:
                results.append(uncertain_write(src_id))
                continue
            results.append(
                WriteOperationResult(
                    source_id=src_id,
                    target_id=destination_id(obj.get(id_field)),
                    status="SUCCEEDED",
                    status_code=200,
                    created_payload=obj,
                )
            )
        return results

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensationReceipt:
        if self._catalog and entity in self._catalog.entities:
            validate_local_selectors(self._catalog.entities[entity], [target_id])
        request = compensation_request(entity, action, target_id, patch_fields)
        if "id" in request.fields or self.payload_error_field in (
            "deletedId", entity[0].lower() + entity[1:],
        ):
            return request.with_evidence(CompensationEvidence.UNSUPPORTED)
        for name in (entity, *request.fields):
            graphql.assert_name(name)
        selector = json.dumps(target_id)
        if action == "patch_null":
            fields = sorted(request.fields)
            null_args = ", ".join(f"{k}: null" for k in fields)
            obj = entity[0].lower() + entity[1:]
            op = f"update{entity}"
            args = f"input: {{ id: {selector}, {null_args} }}"
            selection = f"{obj} {{ id {' '.join(fields)} }}"
            expected = {obj: {"id": target_id, **dict.fromkeys(fields)}}
        else:
            op = f"delete{entity}"
            args, selection = f"id: {selector}", "deletedId"
            expected = {"deletedId": target_id}

        # Include the configured business error list when advertised by the schema.
        types = {t["name"]: t for t in self._raw_schema.get("types", [])}
        root = (self._raw_schema.get("mutationType") or {}).get("name")
        for mutation in types.get(root, {}).get("fields") or []:
            if mutation["name"] == op:
                _, name, _, _ = _unwrap_gql_type(mutation["type"])
                if any(f["name"] == self.payload_error_field
                       for f in types.get(name, {}).get("fields") or []):
                    selection += f" {graphql.assert_name(self.payload_error_field)} {{ message }}"
                    expected[self.payload_error_field] = []
        query = f"mutation {{ {op}({args}) {{ {selection} }} }}"
        resp = await self._request("POST", "", json={"query": query}, read_only=False)
        body = receipt_body(resp)
        if not isinstance(body, dict) or body.keys() - {"data", "errors", "extensions"}:
            return request
        if not isinstance(body.get("extensions", {}), dict):
            return request
        errors = body.get("errors", [])
        if resp.status_code in (200, 400) and "data" not in body and (
            isinstance(errors, list) and errors and all(
                isinstance(err, dict) and not err.keys() - {"message", "locations", "extensions"}
                and isinstance(err.get("message"), str) and err["message"].strip()
                and isinstance(err.get("extensions"), dict)
                and err["extensions"].keys() == {"code"}
                and err["extensions"].get("code") in (
                    "GRAPHQL_VALIDATION_FAILED", "GRAPHQL_PARSE_FAILED",
                ) for err in errors
            )
        ):
            return request.with_evidence(CompensationEvidence.NOT_APPLIED)
        if resp.status_code != 200 or errors != []:
            return request
        data = body.get("data")
        if data == {op: expected} or (
            self.payload_error_field not in expected
            and data == {op: {**expected, self.payload_error_field: []}}
        ):
            return request.with_evidence(CompensationEvidence.VERIFIED)
        return request

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._token_client.aclose()
