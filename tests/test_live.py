"""End-to-end tests against a real Hive Metastore.

Skipped unless HMS_URI is set; scripts/live_test.sh starts one in Docker,
runs these and tears it down. The fixture seeds the metastore through the
Thrift API, then every tool runs through an MCP client, in process and as
a stdio and a streamable-HTTP subprocess.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time

import pytest
from live_seed import ANALYTICS, MIB, ORDER_DAYS, SALES, seed
from mcp import Client, StdioServerParameters

from hive_metastore_mcp.config import Settings
from hive_metastore_mcp.server import build_server

from conftest import err, ok

HMS_URI = os.environ.get("HMS_URI")
pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(not HMS_URI, reason="set HMS_URI to run the live tests"),
]


@pytest.fixture(scope="module")
def seeded():
    return seed(HMS_URI)


@pytest.fixture(scope="module")
def hive4(seeded):
    return seeded["version"].startswith("4")


@pytest.fixture
def live(seeded):
    return build_server(Settings.from_env({"HMS_URI": HMS_URI}))


def test_metastore_info(live, seeded):
    info = ok(live, "get_metastore_info")
    assert info["server_version"] == seeded["version"]
    assert "hive" in info["catalogs"]
    assert info["database_count"] >= 3


def test_list_catalogs(live):
    out = ok(live, "list_catalogs")
    hive = next(c for c in out["catalogs"] if c["name"] == "hive")
    assert hive["location"]


def test_list_databases(live):
    out = ok(live, "list_databases", pattern="mcp_live_*")
    assert out["databases"] == [ANALYTICS, SALES]
    with_catalog = ok(live, "list_databases", pattern="mcp_live_*", catalog="hive")
    assert with_catalog["databases"] == [ANALYTICS, SALES]
    assert "default" in ok(live, "list_databases")["databases"]


def test_get_database(live, seeded):
    db = ok(live, "get_database", database=SALES)
    assert db["description"] == "Sales data for the live tests"
    assert db["parameters"] == {"owner_team": "revenue"}
    assert db["location"] == seeded["sales_location"]
    assert "not found" in err(live, "get_database", database="mcp_live_missing").lower()


def test_list_tables(live, hive4):
    out = ok(live, "list_tables", database=SALES)
    types = {t["name"]: t["type"] for t in out["tables"]}
    assert set(types) == {
        "bad_serde",
        "customers",
        "ice_moved",
        "ice_orders",
        "orders",
        "orders_v",
        "raw_events",
    }
    assert types["orders_v"] == "VIRTUAL_VIEW"
    assert types["raw_events"] == "EXTERNAL_TABLE"
    # Hive 4 turns non-transactional managed tables into external ones.
    assert types["orders"] == ("EXTERNAL_TABLE" if hive4 else "MANAGED_TABLE")
    views = ok(live, "list_tables", database=SALES, table_type="VIRTUAL_VIEW")
    assert [t["name"] for t in views["tables"]] == ["orders_v"]
    ice = ok(live, "list_tables", database=SALES, pattern="ice*")
    assert [t["name"] for t in ice["tables"]] == ["ice_moved", "ice_orders"]
    limited = ok(live, "list_tables", database=SALES, limit=2)
    assert len(limited["tables"]) == 2 and limited["truncated"] is True and limited["count"] == 7


def test_get_table_partitioned(live, hive4):
    t = ok(live, "get_table", database=SALES, table="orders")
    assert [c["name"] for c in t["columns"]] == ["order_id", "customer_id", "amount"]
    assert t["columns"][0]["comment"] == "Order id"
    assert [k["name"] for k in t["partition_keys"]] == ["ds", "region"]
    assert t["format"] == {
        "table_format": "hive",
        "file_format": "parquet",
        "storage_handler": None,
        "spark_provider": None,
        "evidence": ["inputFormat=org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"],
    }
    assert t["storage"]["location"].endswith("/orders")
    assert t["parameters"]["comment"] == "All orders"
    if hive4:
        assert t["parameters"]["TRANSLATED_TO_EXTERNAL"] == "TRUE"


def test_get_table_iceberg_and_view(live):
    ice = ok(live, "get_table", database=SALES, table="ice_orders")
    assert ice["format"]["table_format"] == "iceberg"
    assert ice["iceberg"]["metadata_location"].endswith("/metadata/00002-aa.metadata.json")
    assert ice["iceberg"]["format_version"] == "2"
    view = ok(live, "get_table", database=SALES, table="orders_v")
    assert view["format"]["table_format"] == "view"
    assert f"FROM `{SALES}`.`orders`" in view["view_expanded_text"]


def test_get_table_missing(live):
    assert "table not found" in err(live, "get_table", database=SALES, table="missing")


def test_list_partitions_and_paging(live):
    first = ok(live, "list_partitions", database=SALES, table="orders", limit=4)
    names = [p["name"] for p in first["partitions"]]
    assert names == [
        "ds=2023-12-31/region=eu",
        "ds=2024-01-01/region=eu",
        "ds=2024-01-02/region=eu",
        "ds=2024-01-03/region=eu",
    ]
    assert first["has_more"] is True and first["next_offset"] == 4
    assert first["partitions"][1]["parameters"]["numRows"] == "1000"
    rest = ok(live, "list_partitions", database=SALES, table="orders", offset=4, limit=4)
    assert [p["values"][0] for p in rest["partitions"]] == ["2024-01-04", "2024-01-05"]
    assert rest["has_more"] is False


def test_list_partitions_with_filter(live):
    out = ok(
        live,
        "list_partitions",
        database=SALES,
        table="orders",
        filter='ds >= "2024-01-04" and region = "eu"',
    )
    assert [p["values"] for p in out["partitions"]] == [["2024-01-04", "eu"], ["2024-01-05", "eu"]]
    msg = err(live, "list_partitions", database=SALES, table="orders", filter="ds >>> 1")
    assert "Metastore" in msg


def test_get_partition(live):
    p = ok(
        live, "get_partition", database=SALES, table="orders", partition="ds=2024-01-02/region=eu"
    )
    assert p["values"] == {"ds": "2024-01-02", "region": "eu"}
    assert p["basic_stats"]["numRows"] == 2000
    assert p["basic_stats"]["totalSize"] == 256 * MIB
    assert p["storage"]["location"].endswith("/orders/ds=2024-01-02/region=eu")
    assert err(
        live, "get_partition", database=SALES, table="orders", partition="ds=1999-01-01/region=eu"
    )


def test_get_partition_stats(live):
    out = ok(live, "get_partition_stats", database=SALES, table="orders", recent=3)
    assert out["partition_count"] == 6 and out["partition_count_exact"] is True
    assert [p["values"][0] for p in out["recent_partitions"]] == list(reversed(ORDER_DAYS))[:3]
    totals = out["recent_totals"]
    assert totals["files"] == 6 and totals["total_bytes"] == 768 * MIB
    assert totals["rows"] == 9000 and totals["partitions_with_row_counts"] == 2


def test_get_table_statistics(live):
    out = ok(live, "get_table_statistics", database=SALES, table="customers")
    assert out["basic_stats"]["numRows"] == 500
    by_col = {s["column"]: s for s in out["column_stats"]}
    assert by_col["customer_id"]["low_value"] == 1
    assert by_col["customer_id"]["high_value"] == 500
    assert by_col["customer_id"]["num_d_vs"] == 500
    assert by_col["name"]["avg_col_len"] == 11.5
    assert by_col["name"]["num_nulls"] == 3
    assert out["columns_without_stats"] == []
    one = ok(live, "get_table_statistics", database=SALES, table="customers", columns=["name"])
    assert [s["column"] for s in one["column_stats"]] == ["name"]


def test_list_functions(live):
    out = ok(live, "list_functions", database=SALES)
    assert [(f["name"], f["class"]) for f in out["functions"]] == [
        ("my_upper", "com.example.hive.Upper")
    ]
    assert out["functions"][0]["resources"] == [{"type": "JAR", "uri": "file:///opt/udf/upper.jar"}]
    everywhere = ok(live, "list_functions", pattern="my_*")
    found = [(f["database"], f["name"]) for f in everywhere["functions"]]
    assert (SALES, "my_upper") in found


def test_lineage_lite(live):
    out = ok(live, "get_table_lineage_lite", database=SALES, table="orders")
    assert out["location"]["scheme"] == "file"
    parts = out["partitions"]
    assert parts["count"] == 6 and parts["sampled"] == 6
    assert parts["under_table_location"] == 5 and parts["outside_table_location"] == 1
    assert parts["outside_examples"][0].endswith("/orders_archive/ds=2023-12-31/region=eu")
    view = ok(live, "get_table_lineage_lite", database=SALES, table="orders_v")
    assert view["upstream_tables"] == [f"{SALES}.orders", f"{SALES}.customers"]
    spark = ok(live, "get_table_lineage_lite", database=ANALYTICS, table="daily_revenue")
    assert spark["engines"] == ["spark"]
    ice = ok(live, "get_table_lineage_lite", database=SALES, table="ice_moved")
    assert ice["metadata_location"]["authority"] == "old-bucket"


def test_find_tables(live):
    by_name = ok(live, "find_tables", name="order", database_pattern="mcp_live_*")
    assert [m["table"] for m in by_name["matches"]] == ["ice_orders", "orders", "orders_v"]
    by_col = ok(live, "find_tables", column="customer_id", database_pattern="mcp_live_*")
    assert [(m["database"], m["table"]) for m in by_col["matches"]] == [
        (ANALYTICS, "daily_revenue"),
        (SALES, "customers"),
        (SALES, "orders"),
    ]
    both = ok(live, "find_tables", name="orders", column="amount", database_pattern="mcp_live_*")
    assert [m["table"] for m in both["matches"]] == ["orders"]
    bounded = ok(
        live, "find_tables", column="id", database_pattern="mcp_live_*", max_tables_scanned=3
    )
    assert bounded["tables_scanned"] == 3 and bounded["scan_truncated"] is True


def _codes(out):
    return {f["code"]: f for f in out["findings"]}


def test_diagnose_partitioned(live, hive4):
    out = ok(live, "diagnose_table", database=SALES, table="orders")
    codes = _codes(out)
    assert out["partition_count"] == 6
    assert codes["PARTITION_STATS_MISSING"]["evidence"]["examples"] == [["2024-01-03", "eu"]]
    assert "PARTITIONS_OUTSIDE_TABLE_LOCATION" in codes
    assert "SMALL_FILES" not in codes
    assert ("TRANSLATED_TO_EXTERNAL" if hive4 else "MANAGED_TABLE") in codes


def test_diagnose_small_files_and_external(live):
    codes = _codes(ok(live, "diagnose_table", database=SALES, table="raw_events"))
    assert codes["SMALL_FILES"]["severity"] == "critical"
    assert codes["SMALL_FILES"]["evidence"]["files"] == 5000
    assert codes["EXTERNAL_TABLE"]["evidence"] == {"external.table.purge": False}
    assert codes["STATS_MISSING"]["severity"] == "warning"


def test_diagnose_serde_mismatch(live):
    out = ok(live, "diagnose_table", database=SALES, table="bad_serde")
    assert out["findings"][0]["code"] == "FORMAT_SERDE_MISMATCH"
    assert out["findings"][0]["severity"] == "critical"
    assert out["summary"]["critical"] == 1


def test_diagnose_column_stats(live):
    codes = _codes(ok(live, "diagnose_table", database=SALES, table="customers"))
    assert "COLUMN_STATS_MISSING" not in codes and "STATS_MISSING" not in codes
    codes = _codes(ok(live, "diagnose_table", database=ANALYTICS, table="daily_revenue"))
    assert "COLUMN_STATS_MISSING" in codes and "STATS_MISSING" in codes


def test_diagnose_iceberg(live):
    good = _codes(ok(live, "diagnose_table", database=SALES, table="ice_orders"))
    assert not [c for c, f in good.items() if f["severity"] != "info"], good
    moved = _codes(ok(live, "diagnose_table", database=SALES, table="ice_moved"))
    assert moved["ICEBERG_METADATA_OUTSIDE_LOCATION"]["severity"] == "warning"


def test_diagnose_view(live):
    assert list(_codes(ok(live, "diagnose_table", database=SALES, table="orders_v"))) == ["VIEW"]


# -- the server as a subprocess -------------------------------------------------


def _server_env() -> dict:
    env = dict(os.environ)
    env["HMS_URI"] = HMS_URI
    return env


async def _stdio_session():
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "hive_metastore_mcp"], env=_server_env()
    )
    async with Client(params) as client:
        tools = (await client.list_tools()).tools
        info = await client.call_tool("get_metastore_info", {})
        table = await client.call_tool("get_table", {"database": SALES, "table": "orders"})
        diag = await client.call_tool("diagnose_table", {"database": SALES, "table": "bad_serde"})
        missing = await client.call_tool("get_table", {"database": SALES, "table": "missing"})
        return tools, info, table, diag, missing


def test_stdio_subprocess(seeded):
    tools, info, table, diag, missing = asyncio.run(_stdio_session())
    assert len(tools) == 14
    assert all(t.annotations.read_only_hint for t in tools)
    assert info.structured_content["server_version"] == seeded["version"]
    assert [c["name"] for c in table.structured_content["columns"]] == [
        "order_id",
        "customer_id",
        "amount",
    ]
    assert json.loads(table.content[0].text)["table"] == "orders"
    assert diag.structured_content["findings"][0]["code"] == "FORMAT_SERDE_MISMATCH"
    assert missing.is_error and "table not found" in missing.content[0].text


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def _http_session(url):
    async with Client(url) as client:
        tools = (await client.list_tools()).tools
        dbs = await client.call_tool("list_databases", {"pattern": "mcp_live_*"})
        return tools, dbs


def test_streamable_http_subprocess(seeded):
    port = _free_port()
    cmd = [sys.executable, "-m", "hive_metastore_mcp", "--transport", "streamable-http"]
    proc = subprocess.Popen(
        [*cmd, "--port", str(port)],
        env=_server_env(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.time() + 30
        while time.time() < deadline:
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", port)) == 0:
                    break
            time.sleep(0.2)
        tools, dbs = asyncio.run(_http_session(f"http://127.0.0.1:{port}/mcp"))
        assert len(tools) == 14
        assert dbs.structured_content["databases"] == [ANALYTICS, SALES]
    finally:
        proc.terminate()
        proc.wait(timeout=10)
