"""OData V2/V4 protocol driver: lxml CSDL XML parser, SAP x-csrf-token, and $batch builder."""

from __future__ import annotations

import asyncio
import json
import re
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from email.parser import BytesParser
from typing import Any, Literal
from urllib.parse import quote

import httpx
import pyarrow as pa
from lxml import etree

from gtadx.auth.broker import ConnectionBroker
from gtadx.connectors.base import (
    BatchAtomicFailureError,
    CompensateBatchResult,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
    ambiguous_write_status,
    check_atomic_results,
    conflicting_echo,
    destination_id,
    filter_writable_batch_columns,
    graph_relationships,
    is_idempotent_absent_response,
    is_idempotent_delete_error_code,
    uncertain_write,
)
from gtadx.connectors.http_resilience import (
    DEFAULT_HTTP_WRITE,
    HTTPWritePolicy,
    OperationPolicies,
    request_with_transient_retry,
    write_headers,
)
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

_ODATA_DATE_RE = re.compile(r"^/Date\((-?\d+)(?:[+-]\d{4})?\)/$")

_EDM_TYPE_MAP: dict[str, FieldType] = {
    "Edm.String": FieldType.STRING,
    "Edm.Guid": FieldType.STRING,
    "Edm.Int16": FieldType.INT64,
    "Edm.Int32": FieldType.INT64,
    "Edm.Int64": FieldType.INT64,
    "Edm.Byte": FieldType.INT64,
    "Edm.SByte": FieldType.INT64,
    "Edm.Decimal": FieldType.FLOAT64,
    "Edm.Double": FieldType.FLOAT64,
    "Edm.Single": FieldType.FLOAT64,
    "Edm.Boolean": FieldType.BOOLEAN,
    "Edm.DateTimeOffset": FieldType.TIMESTAMP_UTC,
    "Edm.DateTime": FieldType.TIMESTAMP_UTC,
    "Edm.Date": FieldType.DATE,
    "Edm.Binary": FieldType.BINARY,
}

ReferenceLoader = Callable[[str], Awaitable[bytes]]


def normalize_odata_value(value: Any, field_type: FieldType) -> Any:
    """Convert OData V2 /Date(ms)/ literals and numeric strings into canonical Python values."""
    if value is None:
        return None
    if isinstance(value, str):
        m = _ODATA_DATE_RE.match(value.strip())
        if m:
            ms = int(m.group(1))
            return datetime.fromtimestamp(ms / 1000.0, tz=UTC).isoformat()
    if field_type == FieldType.INT64 and isinstance(value, str):
        return int(value)
    if field_type == FieldType.FLOAT64 and isinstance(value, str):
        return float(value)
    return value


def _localname(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def _strip_ns(name: str) -> str:
    return name.rsplit(".", 1)[-1] if "." in name else name


def parse_csdl_metadata(
    xml_bytes: bytes,
    *,
    system_name: str = "odata_service",
    extra_schemas: list[bytes] | None = None,
) -> SchemaCatalog:
    """Parse OData V2 or V4 CSDL $metadata XML into Canonical Schema IR using lxml."""
    parser = etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=False)
    roots = [etree.fromstring(xml_bytes, parser=parser)]
    for ref_bytes in extra_schemas or []:
        roots.append(etree.fromstring(ref_bytes, parser=parser))

    entity_types: dict[str, dict[str, Any]] = {}
    associations: dict[str, dict[str, Any]] = {}
    entity_sets: list[dict[str, Any]] = []
    association_sets: list[dict[str, Any]] = []

    for root in roots:
        for elem in root.iter():
            lname = _localname(elem.tag)
            if lname != "Schema":
                continue
            namespace = elem.attrib.get("Namespace", "")
            for child in elem:
                clname = _localname(child.tag)
                if clname == "EntityType":
                    et_name = child.attrib["Name"]
                    full_name = f"{namespace}.{et_name}" if namespace else et_name
                    parsed_et = _parse_entity_type(child)
                    entity_types[et_name] = parsed_et
                    entity_types[full_name] = parsed_et
                elif clname == "Association":
                    assoc_name = child.attrib["Name"]
                    full_assoc = f"{namespace}.{assoc_name}" if namespace else assoc_name
                    parsed_assoc = _parse_v2_association(child)
                    associations[assoc_name] = parsed_assoc
                    associations[full_assoc] = parsed_assoc
                elif clname == "EntityContainer":
                    for ec_child in child:
                        ec_name = _localname(ec_child.tag)
                        if ec_name == "EntitySet":
                            nav_bindings: dict[str, str] = {}
                            es_writable = not any(
                                _localname(k).lower() in ("insertable", "creatable")
                                and str(v).strip().lower() in ("false", "0")
                                for k, v in ec_child.attrib.items()
                            )
                            for sub in ec_child:
                                slname = _localname(sub.tag)
                                if slname == "NavigationPropertyBinding":
                                    nav_bindings[sub.attrib["Path"]] = sub.attrib["Target"]
                                elif (
                                    slname == "Annotation"
                                    and "InsertRestrictions" in sub.attrib.get("Term", "")
                                ):
                                    for elem_pv in sub.iter():
                                        if (
                                            _localname(elem_pv.tag) == "PropertyValue"
                                            and elem_pv.attrib.get("Property") == "Insertable"
                                            and elem_pv.attrib.get("Bool", "").lower() == "false"
                                        ):
                                            es_writable = False
                            entity_sets.append(
                                {
                                    "name": ec_child.attrib["Name"],
                                    "entity_type": ec_child.attrib["EntityType"],
                                    "nav_bindings": nav_bindings,
                                    "writable": es_writable,
                                }
                            )
                        elif ec_name == "AssociationSet":
                            ends: dict[str, str] = {}
                            for sub in ec_child:
                                if _localname(sub.tag) == "End":
                                    ends[sub.attrib["Role"]] = sub.attrib["EntitySet"]
                            association_sets.append(
                                {
                                    "association": ec_child.attrib["Association"],
                                    "ends": ends,
                                }
                            )

    type_to_set: dict[str, str] = {}
    for es in entity_sets:
        type_to_set[es["entity_type"]] = es["name"]
        type_to_set[_strip_ns(es["entity_type"])] = es["name"]

    entities: dict[str, EntitySchema] = {}
    for es in entity_sets:
        set_name = es["name"]
        et = entity_types.get(es["entity_type"]) or entity_types.get(_strip_ns(es["entity_type"]))
        if et is None:
            continue
        key_fields: list[str] = list(et["keys"])
        primary_key = key_fields[0] if key_fields else "id"
        fields = [
            FieldSchema(
                name=p["name"],
                field_type=_EDM_TYPE_MAP.get(p["type"], FieldType.STRING),
                nullable=p["nullable"],
                is_primary_key=(p["name"] in key_fields),
                is_auto_number=p["is_auto_number"],
                read_only=p["is_auto_number"],
            )
            for p in et["properties"]
        ]
        fk_edges: list[ForeignKeyEdge] = []
        null_by_field = {f.name: f.nullable for f in fields}

        # V4 NavigationProperty ReferentialConstraints
        for nav in et["nav_props"]:
            target_set = es["nav_bindings"].get(nav["name"]) or type_to_set.get(
                _strip_ns(nav["target_type"])
            )
            if not target_set:
                continue
            for rc in nav["constraints"]:
                fk_edges.append(
                    ForeignKeyEdge(
                        source_entity=set_name,
                        source_field=rc["property"],
                        target_entity=target_set,
                        target_field=rc["referenced_property"],
                        nullable=null_by_field.get(rc["property"], True),
                    )
                )

        # V2 AssociationSet ReferentialConstraints
        for nav in et["nav_props"]:
            rel = nav.get("relationship")
            if not rel:
                continue
            assoc = associations.get(rel) or associations.get(_strip_ns(rel))
            if assoc is None or assoc.get("dependent_role") != nav.get("from_role"):
                continue
            aset = next(
                (
                    a
                    for a in association_sets
                    if a["association"] == rel or _strip_ns(a["association"]) == _strip_ns(rel)
                ),
                None,
            )
            if aset is None:
                continue
            target_set = aset["ends"].get(assoc["principal_role"], "")
            if not target_set:
                continue
            for dep_prop, prin_prop in zip(
                assoc["dependent_props"], assoc["principal_props"], strict=True
            ):
                fk_edges.append(
                    ForeignKeyEdge(
                        source_entity=set_name,
                        source_field=dep_prop,
                        target_entity=target_set,
                        target_field=prin_prop,
                        nullable=null_by_field.get(dep_prop, True),
                    )
                )

        entities[set_name] = EntitySchema(
            name=set_name,
            primary_key=primary_key,
            key_fields=key_fields,
            fields=fields,
            foreign_keys=fk_edges,
            supports_patch=bool(es.get("writable", True)),
            supports_delete=bool(es.get("writable", True)),
            writable=bool(es.get("writable", True)),
        )

    return SchemaCatalog(system_name=system_name, protocol="odata", entities=entities)


def _parse_entity_type(et_elem: etree._Element) -> dict[str, Any]:
    keys: list[str] = []
    properties: list[dict[str, Any]] = []
    nav_props: list[dict[str, Any]] = []

    for child in et_elem:
        lname = _localname(child.tag)
        if lname == "Key":
            for pref in child:
                if _localname(pref.tag) == "PropertyRef":
                    keys.append(pref.attrib["Name"])
        elif lname == "Property":
            computed = False
            for ann in child:
                if _localname(ann.tag) == "Annotation" and "Computed" in ann.attrib.get("Term", ""):
                    computed = ann.attrib.get("Bool", "false").lower() == "true"
            properties.append(
                {
                    "name": child.attrib["Name"],
                    "type": child.attrib.get("Type", "Edm.String"),
                    "nullable": child.attrib.get("Nullable", "true").lower() != "false",
                    "is_auto_number": computed,
                }
            )
        elif lname == "NavigationProperty":
            constraints: list[dict[str, str]] = []
            for sub in child:
                if _localname(sub.tag) == "ReferentialConstraint":
                    constraints.append(
                        {
                            "property": sub.attrib["Property"],
                            "referenced_property": sub.attrib["ReferencedProperty"],
                        }
                    )
            nav_props.append(
                {
                    "name": child.attrib["Name"],
                    "target_type": child.attrib.get("Type", ""),
                    "relationship": child.attrib.get("Relationship"),
                    "from_role": child.attrib.get("FromRole"),
                    "to_role": child.attrib.get("ToRole"),
                    "constraints": constraints,
                }
            )
    return {"keys": keys, "properties": properties, "nav_props": nav_props}


def _parse_v2_association(assoc_elem: etree._Element) -> dict[str, Any]:
    principal_role = ""
    dependent_role = ""
    principal_props: list[str] = []
    dependent_props: list[str] = []
    for child in assoc_elem:
        if _localname(child.tag) == "ReferentialConstraint":
            for sub in child:
                slname = _localname(sub.tag)
                if slname == "Principal":
                    principal_role = sub.attrib["Role"]
                    principal_props = [
                        p.attrib["Name"] for p in sub if _localname(p.tag) == "PropertyRef"
                    ]
                elif slname == "Dependent":
                    dependent_role = sub.attrib["Role"]
                    dependent_props = [
                        p.attrib["Name"] for p in sub if _localname(p.tag) == "PropertyRef"
                    ]
    return {
        "principal_role": principal_role,
        "dependent_role": dependent_role,
        "principal_props": principal_props,
        "dependent_props": dependent_props,
    }


def extract_edmx_references(xml_bytes: bytes) -> list[str]:
    """Return external URIs declared in <edmx:Reference Uri='...'>."""
    parser = etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=False)
    root = etree.fromstring(xml_bytes, parser=parser)
    uris: list[str] = []
    for elem in root.iter():
        if _localname(elem.tag) == "Reference" and "Uri" in elem.attrib:
            uris.append(elem.attrib["Uri"])
    return uris


def build_multipart_batch(
    operations: list[dict[str, Any]],
    *,
    batch_boundary: str | None = None,
    changeset_boundary: str | None = None,
) -> tuple[str, bytes]:
    """Serialize OData $batch multipart/mixed payload using strict CRLF and Content-IDs."""
    b_bound = batch_boundary or f"batch_{secrets.token_hex(8)}"
    c_bound = changeset_boundary or f"changeset_{secrets.token_hex(8)}"

    lines: list[str] = [
        f"--{b_bound}",
        f"Content-Type: multipart/mixed; boundary={c_bound}",
        "",
    ]

    for idx, op in enumerate(operations, start=1):
        content_id = op.get("content_id", idx)
        method = op["method"].upper()
        url = op["url"]
        body_json = json.dumps(op["body"], separators=(",", ":")) if op.get("body") else ""

        lines.append(f"--{c_bound}")
        lines.append("Content-Type: application/http")
        lines.append("Content-Transfer-Encoding: binary")
        lines.append(f"Content-ID: {content_id}")
        lines.append("")
        lines.append(f"{method} {url} HTTP/1.1")
        lines.append("Accept: application/json")
        if body_json:
            lines.append("Content-Type: application/json")
            lines.append("")
            lines.append(body_json)
        else:
            lines.append("")

    lines.append(f"--{c_bound}--")
    lines.append(f"--{b_bound}--")
    lines.append("")
    payload = "\r\n".join(lines).encode("utf-8")
    return f"multipart/mixed; boundary={b_bound}", payload


def parse_multipart_batch_response(
    content_type: str,
    raw_body: bytes,
) -> list[dict[str, Any]]:
    """Parse an OData multipart/mixed $batch response into per-item HTTP statuses and bodies."""
    message = BytesParser().parsebytes(
        b"Content-Type: " + content_type.encode("ascii") + b"\r\n\r\n" + raw_body
    )
    items = []
    for part in message.walk():
        if part.defects:
            return []
        if part.is_multipart():
            if part.get_content_type() != "multipart/mixed":
                return []
            continue
        if part.get_content_type() != "application/http":
            return []
        ids = part.get_all("Content-ID", [])
        if len(ids) > 1:
            return []
        content_id = ids[0].strip() if ids else None
        payload = part.get_payload(decode=True)
        items.append(_parse_single_http_part(payload.decode("utf-8"), content_id))
    return items


def _parse_single_http_part(part_text: str, content_id: str | None) -> dict[str, Any]:
    http_block, _, body_block = part_text.replace("\r\n", "\n").partition("\n\n")
    embedded_ids = [
        line.split(":", 1)[1].strip()
        for line in http_block.splitlines() if line.lower().startswith("content-id:")
    ]
    if embedded_ids:
        if len(embedded_ids) != 1 or (content_id is not None and content_id != embedded_ids[0]):
            return {"content_id": None, "status_code": 500, "body": None}
        content_id = embedded_ids[0]
    match = re.match(r"HTTP/\d(?:\.\d)?\s+(\d{3})\b", http_block)
    status_code = int(match.group(1)) if match else 500
    parsed_body: Any = None
    body_str = body_block.strip()
    if body_str:
        try:
            parsed_body = strict_json(body_str)
        except ValueError:
            # Preserve non-JSON HTTP errors, but never discard conflicting JSON.
            if body_str.startswith(("{", "[")):
                status_code = 500

    return {"content_id": content_id, "status_code": status_code, "body": parsed_body}


def _has_error(data: dict[str, Any]) -> bool:
    return any(data.get(k) not in (None, [], "") for k in ("error", "odata.error", "errors"))


def _contradicts_refusal(resp: httpx.Response, keys: list[str] | None = None) -> bool:
    """A configured outer HTTP refusal cannot override a possible applied write."""
    if "multipart/mixed" in resp.headers.get("content-type", "").lower():
        return True
    if not resp.content.lstrip().startswith((b"{", b"[")):
        return False
    try:
        body = strict_json(resp.content)
    except ValueError:
        return True
    if not isinstance(body, dict):
        return True
    if keys is None:
        # A CSRF challenge precedes entity correlation and cannot carry a resource.
        return bool(body.keys() - {"error", "odata.error", "errors", "message", "code"})
    for layer in (body, body.get("d", {})):
        if (
            not isinstance(layer, dict) or "responses" in layer
            or layer.get("created") or layer.get("success") or any(k in layer for k in keys)
        ):
            return True
    return False


def _batch_items(resp: httpx.Response, batch_format: str) -> list[dict[str, Any]]:
    if batch_format != "json":
        return parse_multipart_batch_response(resp.headers.get("content-type", ""), resp.content)
    try:
        body = strict_json(resp.content)
    except ValueError:
        return []
    rows = body.get("responses") if isinstance(body, dict) else None
    if (
        not isinstance(rows, list) or _has_error(body)
        or "d" in body or "created" in body or "success" in body
    ):
        return []
    if not all(
        isinstance(row, dict) and ("id" not in row or isinstance(row["id"], str))
        for row in rows
    ):
        return []
    return [
        {
            "content_id": r.get("id"),
            "status_code": r.get("status"),
            "body": r.get("body"),
            "envelope": r,
        }
        for r in rows
    ]


def _correlate_items(
    items: list[dict[str, Any]], operations: list[dict[str, Any]]
) -> list[dict[str, Any]] | None:
    """Require exact request coverage before exposing any key or atomic rejection."""
    if len(items) != len(operations):
        return None
    if any(
        type(item["status_code"]) is not int
        or not 200 <= item["status_code"] < 500
        or ambiguous_write_status(item["status_code"])
        for item in items
    ):
        return None
    if len(items) == 1 and items[0]["content_id"] is None:
        # Exactly one reply to one operation has no competing association.
        return items
    by_id = {item["content_id"]: item for item in items if isinstance(item["content_id"], str)}
    expected = [str(op["content_id"]) for op in operations]
    if set(by_id) != set(expected):
        return None
    if any(i["status_code"] >= 400 for i in items) and any(i["status_code"] < 400 for i in items):
        return None
    return [by_id[key] for key in expected]


def _validated_items(
    resp: httpx.Response, batch_format: str, operations: list[dict[str, Any]],
    keys: list[list[str]], *, relationships: tuple[str, ...] = (),
) -> list[dict[str, Any]] | None:
    """Check every layer before exposing an entity or authorizing changeset bisection."""
    replies = _batch_items(resp, batch_format)
    if (
        batch_format == "multipart" and len(replies) == 1
        and replies[0]["content_id"] is None
        and 400 <= replies[0]["status_code"] < 500
        and not ambiguous_write_status(replies[0]["status_code"])
    ):
        # Check an unnumbered refusal against every possible entity's keys.
        items = replies * len(operations)
    else:
        items = _correlate_items(replies, operations)
    if items is None:
        return None
    checked = []
    for item, key_fields, operation in zip(items, keys, operations, strict=True):
        code = item["status_code"]
        if code == 429 or (resp.extensions.get("write_replayed") and code not in (200, 201, 204)):
            return None
        outer = item["body"] if item["body"] is not None else {}
        if not isinstance(outer, dict):
            return None
        entity = outer.get("d", outer)
        if not isinstance(entity, dict) or "d" in entity:
            return None
        # The response id is correlation metadata. Only the body carries entity keys.
        for layer in (item.get("envelope", {}), outer, entity):
            if "success" in layer and layer["success"] is not (code < 300):
                return None
            if "created" in layer and layer["created"] is not (code == 201):
                return None
            if code < 300 and _has_error(layer):
                return None
        for key in key_fields:
            if code >= 400 and (key in outer or key in entity):
                return None
            if key in outer and destination_id(outer[key]) != destination_id(entity.get(key)):
                return None
        if operation["method"] == "PATCH":
            if code < 400 and code not in (200, 204):
                return None
            for layer in (outer, entity):
                for field, expected in operation["body"].items():
                    if field in layer and (
                        code >= 400 or type(layer[field]) is not type(expected)
                        or layer[field] != expected
                    ):
                        return None
        elif any(
            conflicting_echo(operation["body"], layer, field)
            for field in relationships for layer in (outer, entity)
        ):
            return None
        checked.append({**item, "body": entity})
    return checked


class ODataConnector:
    """Universal OData V2/V4 connector with lxml CSDL parser, CSRF handshake, and $batch."""

    def __init__(
        self,
        service_root: str,
        *,
        system_name: str = "odata_service",
        allow_private_network: bool = False,
        auth_profile: str | None = None,
        broker: ConnectionBroker | None = None,
        inner_transport: httpx.AsyncBaseTransport | None = None,
        write_policies: OperationPolicies | None = None,
        batch_format: Literal["multipart", "json"] = "multipart",
        enable_csrf_handshake: bool = True,
        reference_loader: ReferenceLoader | None = None,
    ) -> None:
        self.service_root = service_root.rstrip("/")
        self.system_name = system_name
        self.auth_profile = auth_profile
        self.broker = broker
        self.batch_format = batch_format
        self.enable_csrf_handshake = enable_csrf_handshake
        self._reference_loader = reference_loader
        self._client = create_guarded_async_client(
            base_url=self.service_root,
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
        self._csrf_token: str | None = None
        self.csrf_fetch_count: int = 0
        self.supports_atomic_graph: bool = True
        self._write_policies = dict(write_policies or {})

    async def write_atomic_graph_cluster(
        self,
        cluster_entities: list[str],
        cluster_batches: dict[str, pa.Table],
        *,
        target_catalog: SchemaCatalog,
        mapping: Any,
    ) -> dict[str, list[WriteOperationResult]]:
        """Execute required-cycle cluster in one atomic OData $batch using $Content-ID refs."""
        operations: list[dict[str, Any]] = []
        meta: list[tuple[str, str, list[str]]] = []
        cid_map: dict[tuple[str, str], int] = {}

        cid = 0
        for ent in cluster_entities:
            for row in cluster_batches.get(ent, pa.table({})).to_pylist():
                cid += 1
                cid_map[(ent, str(row.get("__source_id", "")))] = cid

        for ent in cluster_entities:
            ent_schema = target_catalog.entities[ent]
            relationships = graph_relationships(ent_schema, mapping)
            key_fields = ent_schema.effective_key_fields()
            for row in cluster_batches.get(ent, pa.table({})).to_pylist():
                sid = str(row.get("__source_id", ""))
                body = {k: v for k, v in row.items() if k != "__source_id"}
                for fk in relationships:
                    raw_ref = body.get(fk.source_field)
                    if raw_ref is None:
                        continue
                    ref_cid = cid_map.get((fk.target_entity, str(raw_ref)))
                    if ref_cid is not None:
                        body[fk.source_field] = f"${ref_cid}"
                op_cid = len(operations) + 1
                operations.append(
                    {"content_id": op_cid, "method": "POST", "url": ent, "body": body}
                )
                meta.append((ent, sid, key_fields))

        resp = await self._send_batch_request(operations, idempotency_key=None)
        resp.raise_for_status()

        expected = {
            e: tuple(str(s) for s in cluster_batches[e]["__source_id"].to_pylist())
            if e in cluster_batches else ()
            for e in cluster_entities
        }
        if resp.extensions.get("write_replayed") or resp.status_code == 202:
            return check_atomic_results(expected, None)
        items = _validated_items(resp, self.batch_format, operations, [m[2] for m in meta])
        if items is None:
            return check_atomic_results(expected, None)
        results_by_ent: dict[str, list[WriteOperationResult]] = {e: [] for e in cluster_entities}
        for idx, (ent, sid, key_fields) in enumerate(meta):
            item = items[idx]
            sc = item["status_code"]
            unwrapped = item["body"]
            if 200 <= sc < 300:
                if item["content_id"] != str(idx + 1):
                    return check_atomic_results(expected, None)
                minted = (
                    EntitySchema.encode_key(unwrapped, key_fields)
                    if key_fields
                    and all(destination_id(unwrapped.get(k)) is not None for k in key_fields)
                    else None
                )
                results_by_ent[ent].append(
                    WriteOperationResult(
                        source_id=sid,
                        target_id=minted,
                        effect=_odata_create_effect(item, idx, unwrapped, key_fields),
                        status="SUCCEEDED",
                        status_code=sc,
                        created_payload=unwrapped,
                    )
                )
            else:
                results_by_ent[ent].append(
                    WriteOperationResult(
                        source_id=sid,
                        status="REJECTED",
                        evidence=WriteEvidence.NOT_APPLIED,
                        status_code=sc,
                        error="Atomic changeset rejected.",
                    )
                )
        return check_atomic_results(expected, results_by_ent)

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
            **kwargs,
        )

    async def _ensure_csrf_token(self, *, force_refresh: bool = False) -> str | None:
        if not self.enable_csrf_handshake:
            return None
        if self._csrf_token is not None and not force_refresh:
            return self._csrf_token
        resp = await self._request("GET", "/$metadata", headers={"x-csrf-token": "fetch"})
        token = resp.headers.get("x-csrf-token")
        self.csrf_fetch_count += 1
        if resp.is_success and token and token.lower() != "required":
            self._csrf_token = token
        elif force_refresh:
            self._csrf_token = None
        return self._csrf_token

    async def discover_schema(self) -> SchemaCatalog:
        """Fetch /$metadata CSDL XML (plus edmx:Reference schemas) and build SchemaCatalog."""
        resp = await self._request("GET", "/$metadata")
        resp.raise_for_status()
        xml_bytes = resp.content

        extra_schemas: list[bytes] = []
        for ref_uri in extract_edmx_references(xml_bytes):
            if self._reference_loader is not None:
                extra_schemas.append(await self._reference_loader(ref_uri))
            else:
                ref_resp = await self._request("GET", ref_uri)
                ref_resp.raise_for_status()
                extra_schemas.append(ref_resp.content)

        self._catalog = parse_csdl_metadata(
            xml_bytes,
            system_name=self.system_name,
            extra_schemas=extra_schemas,
        )
        return self._catalog

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        """Stream OData EntitySet records following @odata.nextLink / V2 d.__next."""
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities[entity]
        if columns:
            col_set = set(columns)
            if ent_schema.primary_key:
                col_set.add(ent_schema.primary_key)
            selected_fields = [
                f for f in ent_schema.fields if f.name in col_set
            ] or ent_schema.fields
            scoped_schema = ent_schema.model_copy(update={"fields": selected_fields})
        else:
            scoped_schema = ent_schema
        arrow_schema = entity_to_arrow_schema(scoped_schema)
        field_types = {f.name: f.field_type for f in scoped_schema.fields}

        cap = max(1, int(max_rows)) if max_rows is not None else None
        yielded = 0
        query_parts: list[str] = []
        if columns and scoped_schema.fields:
            query_parts.append(f"$select={','.join(f.name for f in scoped_schema.fields)}")
        if cap is not None:
            query_parts.append(f"$top={cap}")
        next_url: str | None = (
            f"/{entity}?{'&'.join(query_parts)}" if query_parts else f"/{entity}"
        )
        while next_url:
            resp = await self._request("GET", next_url)
            resp.raise_for_status()
            page = SourcePage(resp.content)
            data = page.body
            if not isinstance(data, dict) or ("d" in data and "value" in data):
                raise SourceEvidenceError("Invalid OData envelope")

            if "d" in data and isinstance(data["d"], dict):
                rows = page.rows(data["d"].get("results"))
                next_url = data["d"].get("__next")
            else:
                rows = page.rows(data.get("value"))
                next_url = data.get("@odata.nextLink")
            if next_url is not None and not isinstance(next_url, str):
                raise SourceEvidenceError("Invalid OData continuation")

            if rows:
                if cap is not None:
                    rows = rows[: max(0, cap - yielded)]
                for i in range(0, len(rows), batch_size):
                    yield source_records(
                        rows[i : i + batch_size],
                        schema=arrow_schema,
                        decode=lambda col, value: normalize_odata_value(value, field_types[col]),
                    )
                yielded += len(rows)
            if cap is not None and (yielded >= cap or not rows):
                break

    async def verify_records_exist(self, entity: str, target_ids: list[str]) -> int:
        """Verify how many of this run's target_ids exist on the OData EntitySet."""
        clean_ids = list(
            dict.fromkeys(str(i).strip() for i in target_ids if i is not None and str(i).strip())
        )
        if not clean_ids:
            return 0
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities[entity]
        pk_name = ent_schema.primary_key
        wanted_set = set(clean_ids)
        found_ids: set[str] = set()
        async for batch in self.read_batches(entity, batch_size=2000, columns=[pk_name]):
            if pk_name not in batch.column_names:
                continue
            for val in batch.column(pk_name).to_pylist():
                if val is not None:
                    s_val = str(val).strip()
                    if s_val in wanted_set:
                        found_ids.add(s_val)
            if len(found_ids) >= len(wanted_set):
                break
        return len(found_ids)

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
        """Execute OData $batch (multipart/mixed or JSON) with SAP CSRF handshake."""
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities[entity]
        filtered = filter_writable_batch_columns(
            batch,
            mode=mode,
            entity_schema=ent_schema,
            id_field=id_field,
            source_id_field=source_id_field,
        )
        key_fields = ent_schema.effective_key_fields()
        rows = filtered.to_pylist()
        if not rows:
            return []

        operations: list[dict[str, Any]] = []
        source_ids: list[str] = []
        for idx, row in enumerate(rows, start=1):
            payload = dict(row)
            src_id = str(payload.pop(source_id_field, ""))
            source_ids.append(src_id)
            if mode == "insert":
                operations.append(
                    {
                        "content_id": idx,
                        "method": "POST",
                        "url": entity,
                        "body": payload,
                    }
                )
            else:
                target_id = destination_id(payload.pop(id_field))
                if target_id is None:
                    raise ValueError("Missing patch selector")
                key_path = _format_odata_key_segment(target_id, key_fields, ent_schema)
                operations.append(
                    {
                        "content_id": idx,
                        "method": "PATCH",
                        "url": f"{entity}({key_path})",
                        "body": payload,
                    }
                )

        policy = self._write_policies.get((entity, mode), DEFAULT_HTTP_WRITE)
        resp = await self._send_batch_request(
            operations, idempotency_key=idempotency_key, policy=policy
        )
        if (
            policy.evidence(resp) is WriteEvidence.NOT_APPLIED
            and _contradicts_refusal(
                resp, [*key_fields, *operations[0]["body"]] if mode == "patch" else key_fields,
            )
        ):
            return [uncertain_write(sid) for sid in source_ids]
        policy.check_rate_limit(resp)
        if resp.status_code == 202 or resp.is_redirect:
            return [uncertain_write(sid) for sid in source_ids]
        if resp.status_code >= 400:
            if policy.evidence(resp) is WriteEvidence.NOT_APPLIED:
                raise BatchAtomicFailureError(
                    "OData batch refused", status_code=resp.status_code,
                    evidence=WriteEvidence.NOT_APPLIED,
                )
            return [uncertain_write(sid) for sid in source_ids]

        items = _validated_items(
            resp, self.batch_format, operations, [key_fields] * len(rows),
            relationships=tuple(edge.source_field for edge in ent_schema.foreign_keys),
        )
        if items is None:
            return [uncertain_write(sid) for sid in source_ids]
        if len(rows) > 1 and all(item["status_code"] >= 400 for item in items):
            raise BatchAtomicFailureError(
                "OData changeset rejected", evidence=WriteEvidence.NOT_APPLIED
            )

        results: list[WriteOperationResult] = []
        for idx, src_id in enumerate(source_ids):
            item = items[idx]
            sc = item["status_code"]
            body = item["body"]
            if 200 <= sc < 300:
                unwrapped = body
                minted_id = destination_id(rows[idx].get(id_field)) if mode == "patch" else None
                if mode == "patch" and (
                    sc not in (200, 204) or minted_id is None
                    or (id_field in unwrapped and destination_id(unwrapped[id_field]) != minted_id)
                ):
                    return [uncertain_write(sid) for sid in source_ids]
                if (
                    key_fields
                    and all(destination_id(unwrapped.get(k)) is not None for k in key_fields)
                ):
                    minted_id = EntitySchema.encode_key(unwrapped, key_fields)
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        target_id=minted_id,
                        effect=(
                            _odata_create_effect(item, idx, unwrapped, key_fields)
                            if mode == "insert" else WriteEffect.UPDATED
                        ),
                        status="SUCCEEDED",
                        status_code=sc,
                        created_payload=unwrapped,
                    )
                )
            else:
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        status="REJECTED",
                        evidence=WriteEvidence.NOT_APPLIED,
                        status_code=sc,
                        error="OData changeset rejected.",
                    )
                )
        return results

    async def _send_batch_request(
        self,
        operations: list[dict[str, Any]],
        *,
        idempotency_key: str | None,
        policy: HTTPWritePolicy = DEFAULT_HTTP_WRITE,
    ) -> httpx.Response:
        extra_headers = write_headers(idempotency_key)
        csrf = await self._ensure_csrf_token()
        if csrf:
            extra_headers["x-csrf-token"] = csrf

        if self.batch_format == "json":
            extra_headers["Content-Type"] = "application/json"
            payload_json = {
                "requests": [
                    {
                        "id": str(op["content_id"]),
                        "atomicityGroup": "cg-1",
                        "method": op["method"],
                        "url": op["url"],
                        "headers": {"Content-Type": "application/json"},
                        "body": op["body"],
                    }
                    for op in operations
                ]
            }
            body = httpx.Request("POST", "/$batch", json=payload_json).content
        else:
            content_type, body = build_multipart_batch(operations)
            extra_headers["Content-Type"] = content_type

        async def send() -> httpx.Response:
            return await self._request(
                "POST", "/$batch", content=body, headers=extra_headers, write_policy=policy,
                patch_request=any(op["method"] == "PATCH" for op in operations),
            )

        resp = await send()
        if (
            resp.status_code == 403 and self.enable_csrf_handshake
            and resp.headers.get("x-csrf-token", "").lower() == "required"
            and not resp.extensions.get("write_replayed")
            and not _contradicts_refusal(resp)
        ):
            token = await self._ensure_csrf_token(force_refresh=True)
            if token:
                extra_headers["x-csrf-token"] = token
                resp = await send()
        return resp

    async def _compensate_one(
        self,
        entity: str,
        key_fields: list[str],
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        schema = self._catalog.entities[entity] if self._catalog else None
        key_path = _format_odata_key_segment(target_id, key_fields, schema)
        hdrs = dict(extra_headers or {})
        if action == "patch_null" and patch_fields:
            resp = await self._request(
                "PATCH",
                f"/{entity}({key_path})",
                json=dict.fromkeys(patch_fields, None),
                headers=hdrs,
            )
            if not is_idempotent_absent_response(resp.status_code, resp.text):
                resp.raise_for_status()
        elif action == "delete":
            resp = await self._request("DELETE", f"/{entity}({key_path})", headers=hdrs)
            if not is_idempotent_absent_response(resp.status_code, resp.text):
                resp.raise_for_status()

    async def compensate_batch(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_ids: list[str],
        patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
        on_chunk_done: Callable[[list[str], dict[str, str]], None] | None = None,
        concurrency: int = 8,
    ) -> CompensateBatchResult:
        """Delete/unpatch OData records with bounded concurrency and idempotent 404 handling."""
        clean_ids = list(dict.fromkeys(str(i) for i in target_ids if str(i)))
        if not clean_ids:
            return CompensateBatchResult()

        catalog = self._catalog or await self.discover_schema()
        key_fields = catalog.entities[entity].effective_key_fields()
        extra_headers: dict[str, str] = {}
        csrf = await self._ensure_csrf_token()
        if csrf:
            extra_headers["x-csrf-token"] = csrf

        sem = asyncio.Semaphore(max(1, concurrency))
        succeeded_ids: list[str] = []
        failed_errors: dict[str, str] = {}

        async def _one(tid: str) -> tuple[str, str | None]:
            async with sem:
                try:
                    await self._compensate_one(
                        entity,
                        key_fields,
                        action=action,
                        target_id=tid,
                        patch_fields=(
                            patch_fields_by_id.get(tid) if patch_fields_by_id else None
                        ),
                        extra_headers=extra_headers,
                    )
                    return tid, None
                except Exception as exc:
                    err_txt = str(exc)
                    if is_idempotent_delete_error_code(err_txt):
                        return tid, None
                    return tid, err_txt

        for start in range(0, len(clean_ids), 100):
            slice_ids = clean_ids[start : start + 100]
            outcomes = await asyncio.gather(*(_one(tid) for tid in slice_ids))
            chunk_ok: list[str] = []
            chunk_err: dict[str, str] = {}
            for tid, err in outcomes:
                if err is None:
                    chunk_ok.append(tid)
                    succeeded_ids.append(tid)
                else:
                    chunk_err[tid] = err
                    failed_errors[tid] = err
            if on_chunk_done is not None:
                on_chunk_done(chunk_ok, chunk_err)

        return CompensateBatchResult(succeeded_ids=succeeded_ids, failed_errors=failed_errors)

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str | None = None,
        target_ids: list[str] | None = None,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensateBatchResult | None:
        if target_ids is not None:
            return await self.compensate_batch(
                entity,
                action=action,
                target_ids=target_ids,
                patch_fields_by_id=(
                    {str(tid): patch_fields for tid in target_ids} if patch_fields else None
                ),
            )
        if target_id is None:
            return None
        catalog = self._catalog or await self.discover_schema()
        key_fields = catalog.entities[entity].effective_key_fields()
        extra_headers: dict[str, str] = {}
        csrf = await self._ensure_csrf_token()
        if csrf:
            extra_headers["x-csrf-token"] = csrf
        await self._compensate_one(
            entity,
            key_fields,
            action=action,
            target_id=target_id,
            patch_fields=patch_fields,
            extra_headers=extra_headers,
        )
        return None

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._token_client.aclose()


def _odata_create_effect(
    item: dict[str, Any], index: int, body: Any, key_fields: list[str]
) -> WriteEffect:
    if (
        item["status_code"] == 201
        and item.get("content_id") == str(index + 1)
        and isinstance(body, dict)
        and key_fields
        and all(type(body.get(k)) in (int, str) and str(body[k]).strip() for k in key_fields)
    ):
        return WriteEffect.CREATED
    return WriteEffect.UNKNOWN


def _format_odata_key_segment(
    encoded_id: str, key_fields: list[str], schema: EntitySchema | None = None,
) -> str:
    if len(key_fields) == 1:
        field = schema.get_field(key_fields[0]) if schema else None
        if field and field.field_type == FieldType.STRING:
            escaped = quote(encoded_id.replace("'", "''"), safe="'")
            return f"'{escaped}'"
        if field and field.field_type == FieldType.INT64:
            if not re.fullmatch(r"0|-?[1-9][0-9]*", encoded_id):
                raise ValueError("Invalid numeric destination selector")
            return encoded_id
        return encoded_id if encoded_id.isdigit() else f"'{encoded_id}'"
    parts: list[str] = []
    for kv in encoded_id.split("|"):
        k, v = kv.split("=", 1)
        formatted_v = v if v.isdigit() else f"'{v}'"
        parts.append(f"{k}={formatted_v}")
    return ",".join(parts)
