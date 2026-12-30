"""HTTP fixtures share a reflected SQLite catalog with a simulated REST API."""

from gtadx.connectors.openapi import OpenAPIConnector


def serve_catalog(target, catalog):
    async def discover():
        if isinstance(target, OpenAPIConnector):
            paths = {}
            for name in catalog.entities:
                paths[f"/{name}"] = {"post": {"requestBody": {"content": {
                    "application/json": {"schema": {"$ref": f"#/components/schemas/{name}"}}
                }}}}
                paths[f"/{name}/{{id}}"] = {"delete": {}, "patch": {}}
            for name, schema in catalog.entities.items():
                kind = "integer" if schema.get_field("id").field_type == "int64" else "string"
                target._entity_paths[name] = f"/{name}"
                target._compile_entity(
                    entity_name=name, path=f"/{name}", paths=paths, spec={"paths": paths},
                    schema_obj={"x-primary-key": "id", "properties": {"id": {"type": kind}}},
                )
        target._catalog = catalog
        return catalog

    target.discover_schema = discover
