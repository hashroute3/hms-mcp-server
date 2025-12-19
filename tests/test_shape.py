from hive_metastore_mcp import shape
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import (
    ColumnStatisticsData,
    ColumnStatisticsObj,
    Date,
    DateColumnStatsData,
    Decimal,
    DecimalColumnStatsData,
    FieldSchema,
)

from fakes import bool_stats, long_stats, string_stats


def test_iso():
    assert shape.iso(0) is None
    assert shape.iso(1_700_000_000) == "2023-11-14T22:13:20Z"


def test_clip_and_clip_params():
    assert shape.clip("abc", 5) == "abc"
    assert shape.clip("abcdef", 3) == "abc... [3 more characters]"
    params, truncated = shape.clip_params({"b": "1", "a": "x" * 20}, max_value=5)
    assert list(params) == ["a", "b"] and truncated
    params, truncated = shape.clip_params({str(i): "v" for i in range(10)}, max_keys=3)
    assert len(params) == 3 and truncated
    assert shape.clip_params(None) == ({}, False)


def test_basic_stats_and_accuracy():
    stats = shape.basic_stats(
        {"numRows": "5", "totalSize": "x", "spark.sql.statistics.numRows": "7"}
    )
    assert stats == {"numRows": 5, "spark.sql.statistics.numRows": 7}
    assert shape.stats_accuracy({"COLUMN_STATS_ACCURATE": '{"BASIC_STATS":"true"}'}) == {
        "BASIC_STATS": "true"
    }
    assert shape.stats_accuracy({"COLUMN_STATS_ACCURATE": "true"}) == {"BASIC_STATS": "true"}
    assert shape.stats_accuracy({}) is None


def test_partition_names_are_escaped_like_hive():
    keys = [FieldSchema("ds", "string", None), FieldSchema("path", "string", None)]
    assert shape.partition_name(keys, ["2024-01-01", "a/b:c"]) == "ds=2024-01-01/path=a%2Fb%3Ac"
    assert shape.escape_path_name("") == "__HIVE_DEFAULT_PARTITION__"


def test_locations():
    assert shape.is_under("s3a://b/t/ds=1", "s3://b/t/")
    assert shape.is_under("s3://b/t", "s3://b/t")
    assert not shape.is_under("s3://b/tother", "s3://b/t")
    assert not shape.is_under("s3://other/t/x", "s3://b/t")
    assert shape.is_under("file:/w/t/p", "file:///w/t")
    assert not shape.is_under(None, "s3://b")
    assert shape.location_parts("hdfs://nn:8020/w/t") == {
        "uri": "hdfs://nn:8020/w/t",
        "scheme": "hdfs",
        "authority": "nn:8020",
        "path": "/w/t",
    }


def test_patterns():
    match = shape.compile_pattern("sales*|Default")
    assert match("sales_eu") and match("default") and not match("hr")
    assert shape.compile_pattern(None)("anything")
    assert shape.contains_pattern("order") == "*order*"
    assert shape.contains_pattern("ord*") == "ord*"


def test_column_stats_conversions():
    assert shape.column_stats(long_stats("id", 1, 9, nulls=2, ndv=8)) == {
        "column": "id",
        "type": "bigint",
        "stats_type": "long",
        "num_nulls": 2,
        "num_d_vs": 8,
        "low_value": 1,
        "high_value": 9,
    }
    assert shape.column_stats(string_stats("s"))["max_col_len"] == 10
    assert shape.column_stats(bool_stats("b"))["num_falses"] == 2
    dec = ColumnStatisticsObj(
        colName="amount",
        colType="decimal(10,2)",
        statsData=ColumnStatisticsData(
            decimalStats=DecimalColumnStatsData(
                lowValue=Decimal(scale=2, unscaled=(-150).to_bytes(2, "big", signed=True)),
                highValue=Decimal(scale=2, unscaled=(12345).to_bytes(3, "big", signed=True)),
                numNulls=0,
                numDVs=3,
            )
        ),
    )
    out = shape.column_stats(dec)
    assert (out["low_value"], out["high_value"]) == ("-1.50", "123.45")
    date = ColumnStatisticsObj(
        colName="d",
        colType="date",
        statsData=ColumnStatisticsData(
            dateStats=DateColumnStatsData(
                lowValue=Date(0), highValue=Date(19723), numNulls=0, numDVs=2
            )
        ),
    )
    out = shape.column_stats(date)
    assert (out["low_value"], out["high_value"]) == ("1970-01-01", "2024-01-01")


def test_view_references():
    text = (
        "SELECT `o`.`order_id`, `c`.`name` FROM `sales`.`orders` `o` "
        "JOIN `sales`.`customers` `c` ON `o`.`customer_id` = `c`.`customer_id`"
    )
    assert shape.view_references(text) == ["sales.orders", "sales.customers"]
    comma = (
        "SELECT `a`.`x` FROM `db1`.`a` `a`, `db2`.`b` WHERE `a`.`x` IN (SELECT 1 FROM `db1`.`a`)"
    )
    assert shape.view_references(comma) == ["db1.a", "db2.b"]
    assert shape.view_references(None) == []
