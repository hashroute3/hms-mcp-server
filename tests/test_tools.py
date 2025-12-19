"""Every tool, called through an in-process MCP client against the fake metastore."""

from __future__ import annotations

import asyncio

from mcp import Client

from hive_metastore_mcp.config import Settings
from hive_metastore_mcp.server import build_server
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import MetaException

from conftest import MIB, err, ok
from fakes import FakeMetastore, partition, table

EXPECTED_TOOLS = {
    "get_metastore_info",
    "list_catalogs",
    "list_databases",
    "get_database",
    "list_tables",
    "get_table",
    "list_partitions",
    "get_partition",
    "get_partition_stats",
    "get_table_statistics",
    "list_functions",
    "get_table_lineage_lite",
    "find_tables",
    "diagnose_table",
}


def test_tools_are_listed_and_annotated_read_only(server):
    async def list_tools():
        async with Client(server) as client:
            return (await client.list_tools()).tools

    tools = asyncio.run(list_tools())
    assert {t.name for t in tools} == EXPECTED_TOOLS
    for t in tools:
        assert t.annotations.read_only_hint is True, t.name
        assert t.annotations.destructive_hint is False, t.name
        assert t.annotations.idempotent_hint is True, t.name
        assert t.description and t.annotations.title or t.title, t.name


def test_get_metastore_info(server):
    info = ok(server, "get_metastore_info")
    assert info["server_version"] == "4.0.1"
    assert info["catalogs"] == ["hive"]
    assert info["database_count"] == 3
    assert info["settings"]["uris"] == ["thrift://localhost:9083"]


def test_list_catalogs(server):
    out = ok(server, "list_catalogs")
    assert out["catalogs"] == [
        {"name": "hive", "description": "Default catalog", "location": "file:/warehouse"}
    ]
    assert out["count"] == 1 and out["truncated"] is False


def test_list_databases_with_pattern_and_limit(server, fake):
    assert ok(server, "list_databases")["databases"] == ["analytics", "default", "sales"]
    assert ok(server, "list_databases", pattern="s*|def*")["databases"] == ["default", "sales"]
    out = ok(server, "list_databases", limit=2)
    assert out["databases"] == ["analytics", "default"]
    assert out["count"] == 3 and out["truncated"] is True


def test_list_databases_prefixes_the_catalog(server, fake):
    ok(server, "list_databases", catalog="spark")
    assert ("get_databases", "@spark#*") in fake.calls


def test_get_database(server):
    db = ok(server, "get_database", database="sales")
    assert db["name"] == "sales"
    assert db["description"] == "Sales data"
    assert db["location"] == "file:/warehouse/sales.db"
    assert db["parameters"] == {"owner_team": "revenue"}
    assert db["type"] == "NATIVE"


def test_get_database_not_found(server):
    assert "database hive.nope not found" in err(server, "get_database", database="nope")


def test_list_tables(server):
    out = ok(server, "list_tables", database="sales")
    names = [t["name"] for t in out["tables"]]
    assert names == ["customers", "ice", "orders", "orders_v", "raw_events"]
    assert {"name": "orders", "type": "MANAGED_TABLE", "comment": "All orders"} in out["tables"]


def test_list_tables_by_type_and_pattern(server):
    out = ok(server, "list_tables", database="sales", table_type="external_table")
    assert [t["name"] for t in out["tables"]] == ["ice", "raw_events"]
    out = ok(server, "list_tables", database="sales", pattern="ord*")
    assert [t["name"] for t in out["tables"]] == ["orders", "orders_v"]


def test_list_tables_rejects_unknown_type_and_missing_database(server):
    assert "table_type must be one of" in err(
        server, "list_tables", database="sales", table_type="X"
    )
    assert "not found" in err(server, "list_tables", database="nope")


def test_get_table_plain_hive(server):
    t = ok(server, "get_table", database="sales", table="orders")
    assert t["type"] == "MANAGED_TABLE"
    assert [c["name"] for c in t["columns"]] == ["order_id", "customer_id"]
    assert t["partition_keys"] == [{"name": "ds", "type": "string"}]
    assert t["format"]["table_format"] == "hive"
    assert t["format"]["file_format"] == "parquet"
    assert t["storage"]["location"] == "file:/warehouse/sales.db/orders"
    assert t["storage"]["serde"].endswith("ParquetHiveSerDe")


def test_get_table_iceberg(server):
    t = ok(server, "get_table", database="sales", table="ice")
    assert t["format"]["table_format"] == "iceberg"
    assert "table_type=ICEBERG" in t["format"]["evidence"]
    assert t["iceberg"]["metadata_location"].endswith("00003-abc.metadata.json")
    assert t["iceberg"]["format_version"] == "2"


def test_get_table_view(server):
    t = ok(server, "get_table", database="sales", table="orders_v")
    assert t["format"]["table_format"] == "view"
    assert "FROM `sales`.`orders`" in t["view_expanded_text"]


def test_get_table_truncates_long_parameters(server, fake):
    fake.tables[("sales", "orders")].parameters["huge"] = "x" * 5000
    t = ok(server, "get_table", database="sales", table="orders")
    assert t["parameters_truncated"] is True
    assert len(t["parameters"]["huge"]) < 1100


def test_get_table_not_found(server):
    assert "hive.sales.nope table not found" in err(
        server, "get_table", database="sales", table="nope"
    )


def test_list_partitions_pages(server):
    page = ok(server, "list_partitions", database="sales", table="orders", limit=2)
    assert [p["name"] for p in page["partitions"]] == ["ds=2024-01-01", "ds=2024-01-02"]
    assert page["has_more"] is True and page["next_offset"] == 2
    assert page["partitions"][0]["parameters"]["numRows"] == "1000"
    last = ok(server, "list_partitions", database="sales", table="orders", offset=4, limit=2)
    assert [p["name"] for p in last["partitions"]] == ["ds=2024-01-05"]
    assert last["has_more"] is False and "next_offset" not in last


def test_list_partitions_with_filter(server):
    out = ok(
        server,
        "list_partitions",
        database="sales",
        table="orders",
        filter='ds >= "2024-01-04"',
    )
    assert [p["values"] for p in out["partitions"]] == [["2024-01-04"], ["2024-01-05"]]
    assert out["filter"] == 'ds >= "2024-01-04"'


def test_list_partitions_bad_filter_is_a_tool_error(server):
    msg = err(server, "list_partitions", database="sales", table="orders", filter="ds ~ 1")
    assert "Error parsing partition filter" in msg


def test_list_partitions_unpartitioned(server):
    assert "is not partitioned" in err(
        server, "list_partitions", database="sales", table="customers"
    )


def test_list_partitions_never_sends_more_than_an_i16(server, fake):
    # offset + limit beyond 32767 needs every name; the fake asserts the i16 range.
    out = ok(server, "list_partitions", database="sales", table="orders", offset=40000, limit=5)
    assert out["partitions"] == [] and out["has_more"] is False
    assert ("get_partition_names", "sales", "orders", -1) in fake.calls


def test_list_partitions_refuses_to_list_too_many_names(fake):
    settings = Settings(max_partition_names=3)
    server = build_server(settings, FakeMetastore(fake, settings))
    msg = err(server, "list_partitions", database="sales", table="orders", offset=40000)
    assert "HMS_MAX_PARTITION_NAMES" in msg


def test_get_partition(server):
    p = ok(server, "get_partition", database="sales", table="orders", partition="ds=2024-01-02")
    assert p["values"] == {"ds": "2024-01-02"}
    assert p["basic_stats"] == {"numFiles": 4, "numRows": 1000, "totalSize": 400 * MIB}
    assert p["storage"]["location"] == "file:/warehouse/sales.db/orders/ds=2024-01-02"
    assert "schema_differs_from_table" not in p


def test_get_partition_not_found(server):
    msg = err(server, "get_partition", database="sales", table="orders", partition="ds=1999")
    assert "partition ds=1999 not found" in msg


def test_get_partition_stats(server):
    out = ok(server, "get_partition_stats", database="sales", table="orders", recent=3)
    assert out["partition_count"] == 5 and out["partition_count_exact"] is True
    assert [p["name"] for p in out["recent_partitions"]] == [
        "ds=2024-01-05",
        "ds=2024-01-04",
        "ds=2024-01-03",
    ]
    totals = out["recent_totals"]
    assert totals["files"] == 12
    assert totals["total_bytes"] == 1200 * MIB
    assert totals["rows"] == 2000 and totals["partitions_with_row_counts"] == 2
    assert totals["average_file_bytes"] == 100 * MIB


def test_partition_count_falls_back_when_the_filter_count_fails(server, fake):
    fake.fail_with["get_num_partitions_by_filter"] = MetaException(message="filter not supported")
    out = ok(server, "get_partition_stats", database="sales", table="orders")
    assert out["partition_count"] == 5 and out["partition_count_exact"] is True


def test_get_table_statistics(server):
    out = ok(server, "get_table_statistics", database="sales", table="customers")
    assert out["basic_stats"] == {"numFiles": 1, "numRows": 500, "totalSize": 200 * MIB}
    assert out["stats_accuracy"]["BASIC_STATS"] == "true"
    by_col = {s["column"]: s for s in out["column_stats"]}
    assert by_col["customer_id"]["low_value"] == 1 and by_col["customer_id"]["high_value"] == 500
    assert by_col["customer_id"]["num_d_vs"] == 500
    assert by_col["name"]["avg_col_len"] == 4.5
    assert by_col["active"]["num_trues"] == 3
    assert out["columns_without_stats"] == []


def test_get_table_statistics_selected_and_unknown_columns(server):
    out = ok(server, "get_table_statistics", database="sales", table="customers", columns=["NAME"])
    assert [s["column"] for s in out["column_stats"]] == ["name"]
    assert "no column(s) nope" in err(
        server, "get_table_statistics", database="sales", table="customers", columns=["nope"]
    )


def test_get_table_statistics_partitioned_has_a_note(server):
    out = ok(server, "get_table_statistics", database="sales", table="orders")
    assert out["partitioned"] is True
    assert "per partition" in out["note"]
    assert out["columns_without_stats"] == ["order_id", "customer_id"]


def test_list_functions_in_a_database(server):
    out = ok(server, "list_functions", database="sales")
    assert out["functions"] == [
        {
            "database": "sales",
            "name": "my_upper",
            "class": "com.example.Upper",
            "owner": "hive",
            "type": "JAVA",
            "created": "2023-11-14T22:13:20Z",
            "resources": [{"type": "JAR", "uri": "s3://lake/jars/udf.jar"}],
        }
    ]


def test_list_functions_everywhere_with_pattern(server):
    out = ok(server, "list_functions", pattern="geo*")
    assert [(f["database"], f["name"]) for f in out["functions"]] == [("analytics", "geo_hash")]
    assert ok(server, "list_functions")["count"] == 2


def test_lineage_lite_for_a_partitioned_table(server, fake):
    orders = fake.tables[("sales", "orders")]
    fake.partitions[("sales", "orders")].append(
        partition(orders, ["2024-02-01"], location="s3://archive/orders/2024-02-01")
    )
    out = ok(server, "get_table_lineage_lite", database="sales", table="orders")
    assert out["location"]["scheme"] == "file"
    parts = out["partitions"]
    assert parts["count"] == 6 and parts["sampled"] == 6
    assert parts["under_table_location"] == 5 and parts["outside_table_location"] == 1
    assert parts["outside_examples"] == ["s3://archive/orders/2024-02-01"]
    assert parts["storage_roots"] == ["file://", "s3://archive"]


def test_lineage_lite_for_view_and_iceberg_and_spark(server):
    view = ok(server, "get_table_lineage_lite", database="sales", table="orders_v")
    assert view["upstream_tables"] == ["sales.orders"]
    ice = ok(server, "get_table_lineage_lite", database="sales", table="ice")
    assert ice["metadata_location"]["path"] == "/ice/metadata/00003-abc.metadata.json"
    spark = ok(server, "get_table_lineage_lite", database="analytics", table="daily")
    assert spark["engines"] == ["spark"]


def test_find_tables_by_name(server):
    out = ok(server, "find_tables", name="order")
    assert [(m["database"], m["table"]) for m in out["matches"]] == [
        ("sales", "orders"),
        ("sales", "orders_v"),
    ]


def test_find_tables_by_column(server):
    out = ok(server, "find_tables", column="customer_id")
    assert [(m["database"], m["table"]) for m in out["matches"]] == [
        ("analytics", "daily"),
        ("sales", "customers"),
        ("sales", "orders"),
    ]
    assert out["matches"][0]["columns"] == [{"name": "customer_id", "type": "bigint"}]
    assert out["scan_truncated"] is False


def test_find_tables_by_partition_key_and_database(server):
    out = ok(server, "find_tables", column="ds", database_pattern="sales")
    assert [m["table"] for m in out["matches"]] == ["orders"]


def test_find_tables_scan_is_bounded(server):
    out = ok(server, "find_tables", column="customer_id", max_tables_scanned=2)
    assert out["tables_scanned"] == 2 and out["scan_truncated"] is True
    assert out["tables_considered"] == 6


def test_find_tables_needs_a_criterion(server):
    assert "give a table name" in err(server, "find_tables")


def test_diagnose_table_partitioned(server):
    out = ok(server, "diagnose_table", database="sales", table="orders")
    codes = [f["code"] for f in out["findings"]]
    assert "PARTITION_STATS_MISSING" in codes
    assert "MANAGED_TABLE" in codes
    assert "SMALL_FILES" not in codes  # 100 MiB files
    assert out["partition_count"] == 5 and out["partitions_sampled"] == 5
    assert out["summary"]["critical"] == 0


def test_diagnose_table_small_files_and_external(server):
    out = ok(server, "diagnose_table", database="sales", table="raw_events")
    by_code = {f["code"]: f for f in out["findings"]}
    # 5,000 files averaging 100 bytes: tiny files at scale are critical
    assert by_code["SMALL_FILES"]["severity"] == "critical"
    assert by_code["SMALL_FILES"]["evidence"]["files"] == 5000
    assert by_code["EXTERNAL_TABLE"]["severity"] == "info"
    assert by_code["STATS_MISSING"]["severity"] == "warning"
    # findings are ordered by severity
    severities = [f["severity"] for f in out["findings"]]
    assert severities == sorted(severities, key=["critical", "warning", "info"].index)


def test_diagnose_table_iceberg_unexpected_metadata_location(server, fake):
    fake.tables[("sales", "ice")].parameters["metadata_location"] = (
        "s3://other-bucket/ice/metadata/00003-abc.metadata.json"
    )
    out = ok(server, "diagnose_table", database="sales", table="ice")
    codes = {f["code"] for f in out["findings"]}
    assert "ICEBERG_METADATA_OUTSIDE_LOCATION" in codes
    assert "STATS_MISSING" not in codes  # Iceberg keeps its own statistics


def test_diagnose_table_column_stats_stale(server, fake):
    fake.tables[("sales", "customers")].parameters["transient_lastDdlTime"] = str(
        1_700_000_000 + 30 * 86400
    )
    out = ok(server, "diagnose_table", database="sales", table="customers")
    by_code = {f["code"]: f for f in out["findings"]}
    assert by_code["COLUMN_STATS_STALE"]["severity"] == "warning"
    assert "30 days" in by_code["COLUMN_STATS_STALE"]["message"]


def test_diagnose_table_view(server):
    out = ok(server, "diagnose_table", database="sales", table="orders_v")
    assert [f["code"] for f in out["findings"]] == ["VIEW"]


def test_diagnose_table_huge_partition_count(server, fake):
    fake.add_table(table("sales", "wide", keys=["ds", "hr"]), [])
    fake.get_num_partitions_by_filter = lambda *a: 150_000
    fake.get_partition_names = lambda db, tbl, n: []  # too many to list: sampled from the start
    settings = Settings(max_partition_names=1000)
    server = build_server(settings, FakeMetastore(fake, settings))
    out = ok(server, "diagnose_table", database="sales", table="wide")
    by_code = {f["code"]: f for f in out["findings"]}
    assert by_code["TOO_MANY_PARTITIONS"]["severity"] == "critical"
    assert "150,000" in by_code["TOO_MANY_PARTITIONS"]["message"]
    assert "smallest names" in out["sample_basis"]


def test_limits_are_capped_by_max_results(fake):
    settings = Settings(max_results=2)
    server = build_server(settings, FakeMetastore(fake, settings))
    out = ok(server, "list_tables", database="sales", limit=500)
    assert len(out["tables"]) == 2 and out["truncated"] is True
    out = ok(server, "list_partitions", database="sales", table="orders", limit=500)
    assert len(out["partitions"]) == 2 and out["has_more"] is True


def test_invalid_arguments_are_rejected(server):
    assert err(server, "list_databases", limit=0)
    assert err(server, "list_partitions", database="sales", table="orders", offset=-1)


def test_each_tool_call_uses_one_session(fake, settings):
    metastore = FakeMetastore(fake, settings)
    server = build_server(settings, metastore)
    ok(server, "diagnose_table", database="sales", table="orders")
    assert metastore.sessions == 1
