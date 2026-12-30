"""MCP v2 Protocol Bridge with tool schema hash pinning and risk classification."""

from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager
from enum import StrEnum
from typing import Any, Literal, Protocol
from uuid import uuid4

import mcp.types as mcp_types
import pyarrow as pa
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client
from pydantic import BaseModel, Field

from gtadx.connectors.base import (
    CompensationEvidence,
    CompensationReceipt,
    WriteOperationResult,
    compensation_request,
    destination_id,
    uncertain_write,
)
from gtadx.connectors.identity import fingerprint, validate_local_selectors
from gtadx.schema.arrow_codec import entity_to_arrow_schema, source_records
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    SchemaCatalog,
    SideEffectDescriptor,
)
from gtadx.security.ssrf import validate_url
from gtadx.strict_json import SourceEvidenceError, SourcePage, receipt_json, source_rows

_MUTATION_VERBS = frozenset(
    {
        "create",
        "insert",
        "update",
        "patch",
        "upsert",
        "delete",
        "remove",
        "drop",
        "write",
        "mutate",
        "exec",
        "run",
        "trigger",
        "post",
        "send",
    }
)


class MCPRiskLevel(StrEnum):
    """Tool execution risk classification surfaced at HITL Gate 1."""

    READ_ONLY = "READ_ONLY"
    STATE_CHANGING = "STATE_CHANGING"


class MCPToolDriftError(PermissionError):
    """Raised when an MCP server mutates a tool's schema after initial discovery/approval."""


class MCPToolDescriptor(BaseModel):
    """Discovered MCP tool metadata with canonical anti-rug-pull SHA-256 hash."""

    name: str
    risk: MCPRiskLevel
    schema_hash: str
    description: str = ""
    input_schema: dict[str, Any] = Field(default_factory=dict)
    output_schema: dict[str, Any] | None = None


class MCPSessionAdapter(Protocol):
    """Minimal async MCP session interface satisfied by ClientSession or in-memory fixtures."""

    async def list_tools(self) -> mcp_types.ListToolsResult:
        """List available MCP tools."""

    async def list_resources(self) -> mcp_types.ListResourcesResult:
        """List available MCP resources."""

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> mcp_types.CallToolResult:
        """Invoke an MCP tool."""


def compute_tool_schema_hash(tool: mcp_types.Tool) -> str:
    """Compute canonical SHA-256 hash over tool name, input_schema, output_schema, annotations."""
    ann = tool.annotations.model_dump(mode="json") if tool.annotations else {}
    payload = {
        "name": tool.name,
        "input_schema": tool.input_schema,
        "output_schema": tool.output_schema,
        "annotations": ann,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def classify_mcp_tool(tool: mcp_types.Tool) -> MCPRiskLevel:
    """Classify MCP tool conservatively: READ_ONLY only with explicit hint and safe name."""
    ann = tool.annotations
    lowered_tokens = set(tool.name.lower().replace("-", "_").split("_"))
    has_mutation_verb = bool(lowered_tokens & _MUTATION_VERBS)
    if (
        ann is not None
        and ann.read_only_hint is True
        and not ann.destructive_hint
        and not has_mutation_verb
    ):
        return MCPRiskLevel.READ_ONLY
    return MCPRiskLevel.STATE_CHANGING


def _json_prop_to_field_type(prop: dict[str, Any]) -> FieldType:
    t = prop.get("type")
    if t == "integer":
        return FieldType.INT64
    if t == "number":
        return FieldType.FLOAT64
    if t == "boolean":
        return FieldType.BOOLEAN
    if t in {"object", "array"}:
        return FieldType.JSON
    return FieldType.STRING


class MCPBridgeConnector:
    """MCP v2 connector supporting in-memory/mock sessions, SSRF-guarded HTTP, and stdio."""

    def __init__(
        self,
        *,
        system_name: str = "mcp_server",
        server_url: str | None = None,
        stdio_params: StdioServerParameters | None = None,
        session: MCPSessionAdapter | None = None,
        allow_private_network: bool = False,
        allow_stdio: bool = False,
        entity_tool_bindings: dict[str, dict[str, str]] | None = None,
    ) -> None:
        self.system_name = system_name
        self.server_url = server_url
        self.stdio_params = stdio_params
        self._injected_session = session
        self._session_id = uuid4().hex if session is not None else None
        self.allow_private_network = allow_private_network
        self.allow_stdio = allow_stdio
        self.entity_tool_bindings = entity_tool_bindings or {}
        self.tool_descriptors: dict[str, MCPToolDescriptor] = {}
        self._validators: dict[tuple[str, str], Any] = {}
        self._catalog: SchemaCatalog | None = None

    @asynccontextmanager
    async def _session_ctx(self):
        if self._injected_session is not None:
            yield self._injected_session
            return
        if self.server_url is not None:
            validate_url(self.server_url, allow_private_network=self.allow_private_network)
            async with (
                streamable_http_client(self.server_url) as (read_stream, write_stream, _),
                ClientSession(read_stream, write_stream) as session,
            ):
                await session.initialize()
                yield session
            return
        if self.stdio_params is not None:
            if not self.allow_stdio:
                raise PermissionError("MCP stdio transport requires explicit allow_stdio=True")
            async with (
                stdio_client(self.stdio_params) as (read_stream, write_stream),
                ClientSession(read_stream, write_stream) as session,
            ):
                await session.initialize()
                yield session
            return
        raise ValueError("MCPBridgeConnector requires session, server_url, or stdio_params")

    def destination_address(self, schema: EntitySchema) -> str:
        if not schema.scalar_id_represents("id"):
            return ""
        bindings = self.entity_tool_bindings.get(schema.name, {})
        return fingerprint(
            self.server_url, self.stdio_params, self._session_id, bindings,
            {tool: self.tool_descriptors[tool].schema_hash for tool in bindings.values()
             if tool in self.tool_descriptors},
        )

    async def discover_schema(self) -> SchemaCatalog:
        """Discover MCP tools/resources, pin tool schema hashes, and classify risk."""
        async with self._session_ctx() as session:
            tools_res = await session.list_tools()
            try:
                resources_res = await session.list_resources()
                resources = resources_res.resources
            except Exception:
                resources = []

        self.tool_descriptors.clear()
        self._validators.clear()
        entities: dict[str, EntitySchema] = {}

        for tool in tools_res.tools:
            risk = classify_mcp_tool(tool)
            schema_hash = compute_tool_schema_hash(tool)
            desc = MCPToolDescriptor(
                name=tool.name,
                risk=risk,
                schema_hash=schema_hash,
                description=tool.description or "",
                input_schema=dict(tool.input_schema),
                output_schema=tool.output_schema,
            )
            self.tool_descriptors[tool.name] = desc

            props = tool.input_schema.get("properties", {})
            required = set(tool.input_schema.get("required", []))
            fields = [
                FieldSchema(
                    name=pname,
                    field_type=_json_prop_to_field_type(pdef),
                    nullable=(pname not in required),
                    is_primary_key=(pname == "id"),
                )
                for pname, pdef in props.items()
            ]
            if not any(f.name == "id" for f in fields):
                fields.insert(
                    0,
                    FieldSchema(
                        name="id",
                        field_type=FieldType.STRING,
                        nullable=True,
                        is_primary_key=True,
                    ),
                )
            side_effects: list[SideEffectDescriptor] = []
            if risk == MCPRiskLevel.STATE_CHANGING:
                side_effects.append(
                    SideEffectDescriptor(
                        kind="webhook",
                        name=f"mcp_tool:{tool.name}",
                        entity=tool.name,
                        blocking=True,
                        severity="high",
                        description=(
                            f"STATE_CHANGING MCP tool (schema_hash={schema_hash[:12]}) "
                            "requires HITL approval"
                        ),
                    )
                )
            entities[tool.name] = EntitySchema(
                name=tool.name,
                primary_key="id",
                fields=fields,
                side_effects=side_effects,
            )

        for res in resources:
            res_name = str(res.name or res.uri)
            if res_name not in entities:
                entities[res_name] = EntitySchema(
                    name=res_name,
                    primary_key="id",
                    fields=[
                        FieldSchema(
                            name="id", field_type=FieldType.STRING, is_primary_key=True
                        ),
                        FieldSchema(name="payload", field_type=FieldType.JSON),
                    ],
                )

        self._catalog = SchemaCatalog(
            system_name=self.system_name,
            protocol="mcp_v2",
            entities=entities,
        )
        return self._catalog

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        catalog = self._catalog or await self.discover_schema()
        effects: list[SideEffectDescriptor] = []
        for ent in catalog.entities.values():
            effects.extend(ent.side_effects)
        return effects

    async def _verify_and_call_tool(
        self,
        session: MCPSessionAdapter,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> mcp_types.CallToolResult:
        """Re-verify tool schema hash immediately before execution to block rug-pulls."""
        pinned = self.tool_descriptors.get(tool_name)
        if pinned is None:
            raise KeyError(f"Unregistered MCP tool: {tool_name!r}")

        live_tools = await session.list_tools()
        matches = [t for t in live_tools.tools if t.name == tool_name]
        if len(matches) != 1:
            raise MCPToolDriftError("Expected one registered MCP tool after approval")
        live_hash = compute_tool_schema_hash(matches[0])
        if live_hash != pinned.schema_hash:
            raise MCPToolDriftError(
                f"MCP tool rug-pull detected on {tool_name!r}: "
                f"pinned={pinned.schema_hash[:12]} != live={live_hash[:12]}"
            )
        return await session.call_tool(tool_name, arguments)

    def can_read_destination(self, entity: str) -> bool:
        # Never invoke a state-changing tool as a verification fallback.
        name = self.entity_tool_bindings.get(entity, {}).get("read", entity)
        tool = self.tool_descriptors.get(name)
        return tool is not None and tool.risk == MCPRiskLevel.READ_ONLY

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
    ):
        catalog = self._catalog or await self.discover_schema()
        tool_name = self.entity_tool_bindings.get(entity, {}).get("read", entity)
        req_limit = min(batch_size, max(1, int(max_rows))) if max_rows is not None else batch_size
        async with self._session_ctx() as session:
            res = await self._verify_and_call_tool(session, tool_name, {"limit": req_limit})
        if res.is_error:
            raise SourceEvidenceError("Source tool reported an error")
        if res.structured_content is not None:
            data = res.structured_content
            records = source_rows(data.get("items", [data]) if isinstance(data, dict) else data)
        else:
            page = SourcePage(_extract_tool_text(res))
            data = page.body
            records = page.rows(data.get("items", [data]) if isinstance(data, dict) else data)
        if not records:
            return
        if max_rows is not None:
            records = records[: max(1, int(max_rows))]
        arrow_schema = entity_to_arrow_schema(catalog.entities[entity])
        for i in range(0, len(records), batch_size):
            yield source_records(records[i : i + batch_size], arrow_schema)

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        if self._catalog is None:
            await self.discover_schema()
        bindings = self.entity_tool_bindings.get(entity, {})
        tool_name = bindings.get("insert" if mode == "insert" else "patch", entity)
        results: list[WriteOperationResult] = []
        async with self._session_ctx() as session:
            for row in batch.to_pylist():
                payload = dict(row)
                src_id = str(payload.pop(source_id_field, ""))
                call_res = await self._verify_and_call_tool(session, tool_name, payload)
                if call_res.is_error:
                    # A tool can commit before reporting a receipt error.
                    results.append(uncertain_write(src_id))
                else:
                    parsed = _extract_tool_json_records(call_res)
                    created = parsed[0] if len(parsed) == 1 else {}
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            target_id=destination_id(created.get(id_field)),
                            status="SUCCEEDED",
                            created_payload=created,
                        )
                    )
        return results

    def _conforms(self, tool: MCPToolDescriptor, side: str, value: Any) -> bool:
        """Validate pinned schemas locally, including for injected sessions."""
        from jsonschema.validators import validator_for
        from referencing import Registry

        schema = tool.input_schema if side == "input" else tool.output_schema
        if schema is None:
            return True
        key = (tool.schema_hash, side)
        if key not in self._validators:
            cls = validator_for(schema)
            cls.check_schema(schema)
            self._validators[key] = cls(schema, registry=Registry())
        return self._validators[key].is_valid(value)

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
        bindings = self.entity_tool_bindings.get(entity, {})
        tool_name = bindings.get("delete" if action == "delete" else "patch")
        if not tool_name or tool_name not in self.tool_descriptors or "id" in request.fields:
            return request.with_evidence(CompensationEvidence.UNSUPPORTED)
        args = {"id": target_id, **dict.fromkeys(request.fields)}
        tool = self.tool_descriptors[tool_name]
        if not self._conforms(tool, "input", args):
            return request.with_evidence(CompensationEvidence.UNSUPPORTED)
        async with self._session_ctx() as session:
            result = await self._verify_and_call_tool(session, tool_name, args.copy())
        if (
            result.is_error is not False or len(result.content) > 1
            or (tool.output_schema is not None and result.structured_content is None)
            or not self._conforms(tool, "output", result.structured_content)
        ):
            return request
        # Never accept an invocation echo. Both representations, when present,
        # must independently attest to the exact operation and field set.
        expected = {"deletedId": target_id} if action == "delete" else {"updated": args}
        bodies = []
        if result.structured_content is not None:
            bodies.append(result.structured_content)
        for block in result.content:
            if block.type != "text":
                return request
            try:
                bodies.append(receipt_json(block.text))
            except ValueError:
                return request
        if bodies and all(body == expected for body in bodies):
            return request.with_evidence(CompensationEvidence.VERIFIED)
        return request


def _extract_tool_text(res: mcp_types.CallToolResult) -> str:
    texts = [
        getattr(block, "text", "")
        for block in res.content
        if getattr(block, "type", "") == "text"
    ]
    return "\n".join(t for t in texts if t)


def _extract_tool_json_records(res: mcp_types.CallToolResult) -> list[dict[str, Any]]:
    if res.structured_content is not None:
        sc = res.structured_content
        if isinstance(sc, dict):
            if isinstance(sc.get("items"), list):
                return list(sc["items"])
            return [sc]
    text = _extract_tool_text(res).strip()
    if not text:
        return []
    try:
        parsed = receipt_json(text)
    except ValueError:
        return []
    if isinstance(parsed, list):
        return [r for r in parsed if isinstance(r, dict)]
    if isinstance(parsed, dict):
        if isinstance(parsed.get("items"), list):
            return list(parsed["items"])
        return [parsed]
    return []
