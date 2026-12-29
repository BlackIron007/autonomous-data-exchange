"""Bounded in-process raw OpenAPI read through Arrow, without network latency."""

import asyncio
import json
import time

import httpx

from gtadx.connectors import openapi
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, SchemaCatalog


async def benchmark():
    count, passes = 10001, 10
    raw = json.dumps({"items": [{"id": str(i), "ref": i} for i in range(count)]}).encode()
    source = openapi.OpenAPIConnector(
        "https://example.com",
        allow_private_network=True,
        inner_transport=httpx.MockTransport(lambda _: httpx.Response(200, content=raw)),
    )
    source._catalog = SchemaCatalog(
        system_name="source",
        protocol="openapi",
        entities={
            "C": EntitySchema(
                name="C",
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.STRING),
                    FieldSchema(name="ref", field_type=FieldType.INT64),
                ],
            )
        },
    )

    async def read():
        batches = [batch async for batch in source.read_batches("C", batch_size=1000)]
        assert sum(batch.num_rows for batch in batches) == count
        assert batches[-1]["ref"][0].as_py() == count - 1

    try:
        await read()
        start = time.perf_counter()
        for _ in range(passes):
            await read()
        elapsed = time.perf_counter() - start
        print(openapi.__file__, f"{count=} {passes=} {elapsed=:.4f}s")
    finally:
        await source.aclose()


if __name__ == "__main__":
    asyncio.run(benchmark())
