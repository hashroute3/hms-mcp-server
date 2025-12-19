from __future__ import annotations

import asyncio
import json

import pytest
from mcp import Client

from hive_metastore_mcp.config import Settings
from hive_metastore_mcp.server import build_server
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import FieldSchema

from fakes import (
    ORC,
    TEXT,
    FakeClient,
    FakeMetastore,
    bool_stats,
    function,
    long_stats,
    partition,
    string_stats,
    table,
)

MIB = 1024 * 1024


def sample_client() -> FakeClient:
    c = FakeClient()
    c.add_db("default")
    c.add_db("sales", description="Sales data", params={"owner_team": "revenue"})
    c.add_db("analytics")

    orders = table(
        "sales",
        "orders",
        cols=[FieldSchema("order_id", "bigint", None), FieldSchema("customer_id", "bigint", None)],
        keys=["ds"],
        params={"comment": "All orders"},
    )
    parts = []
    for day in range(1, 6):
        params = {"numFiles": "4", "totalSize": str(400 * MIB), "numRows": "1000"}
        if day == 3:
            params = {"numFiles": "4", "totalSize": str(400 * MIB)}  # no row count
        parts.append(partition(orders, [f"2024-01-0{day}"], params))
    c.add_table(orders, parts)

    customers = table(
        "sales",
        "customers",
        cols=[
            FieldSchema("customer_id", "bigint", None),
            FieldSchema("name", "string", None),
            FieldSchema("active", "boolean", None),
        ],
        formats=ORC,
        params={
            "numRows": "500",
            "numFiles": "1",
            "totalSize": str(200 * MIB),
            "COLUMN_STATS_ACCURATE": '{"BASIC_STATS":"true","COLUMN_STATS":{"customer_id":"true"}}',
            "transient_lastDdlTime": "1700000000",
        },
    )
    c.add_table(customers)
    c.column_stats[("sales", "customers")] = [
        long_stats("customer_id", 1, 500, ndv=500),
        string_stats("name"),
        bool_stats("active"),
    ]

    c.add_table(
        table(
            "sales",
            "raw_events",
            cols=[FieldSchema("line", "string", None)],
            table_type="EXTERNAL_TABLE",
            formats=TEXT,
            location="s3a://lake/raw/events",
            params={"EXTERNAL": "TRUE", "numFiles": "5000", "totalSize": str(500 * 1024)},
        )
    )
    c.add_table(
        table(
            "sales",
            "ice",
            table_type="EXTERNAL_TABLE",
            location="s3://lake/ice",
            params={
                "EXTERNAL": "TRUE",
                "table_type": "ICEBERG",
                "metadata_location": "s3://lake/ice/metadata/00003-abc.metadata.json",
                "previous_metadata_location": "s3://lake/ice/metadata/00002-abc.metadata.json",
                "format-version": "2",
            },
        )
    )
    c.add_table(
        table(
            "sales",
            "orders_v",
            table_type="VIRTUAL_VIEW",
            location=None,
            view_text="SELECT `orders`.`order_id` FROM `sales`.`orders`",
        )
    )
    c.add_table(
        table(
            "analytics",
            "daily",
            cols=[
                FieldSchema("customer_id", "bigint", None),
                FieldSchema("revenue", "double", None),
            ],
            params={"spark.sql.create.version": "3.5.1", "numRows": "10"},
        )
    )
    c.functions = [
        function("sales", "my_upper", "com.example.Upper", "s3://lake/jars/udf.jar"),
        function("analytics", "geo_hash", "com.example.GeoHash"),
    ]
    return c


@pytest.fixture
def fake() -> FakeClient:
    return sample_client()


@pytest.fixture
def settings() -> Settings:
    return Settings()


@pytest.fixture
def server(fake, settings):
    return build_server(settings, FakeMetastore(fake, settings))


async def _call(server, name, args):
    async with Client(server) as client:
        return await client.call_tool(name, args)


def call(server, tool_name: str, **args):
    """Call a tool through a real in-process MCP client; return (is_error, payload)."""
    result = asyncio.run(_call(server, tool_name, args))
    if result.is_error:
        return True, result.content[0].text
    payload = result.structured_content
    if payload is None:
        payload = json.loads(result.content[0].text)
    return False, payload


def ok(server, tool_name: str, **args) -> dict:
    is_error, payload = call(server, tool_name, **args)
    assert not is_error, payload
    return payload


def err(server, tool_name: str, **args) -> str:
    is_error, payload = call(server, tool_name, **args)
    assert is_error, payload
    return payload
