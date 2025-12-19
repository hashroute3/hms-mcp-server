"""The diagnose_table rules on hand-built metadata."""

from hive_metastore_mcp.diagnose import TableFacts, Thresholds, diagnose
from hive_metastore_mcp.formats import detect_format
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import Database, FieldSchema

from fakes import ORC, PARQUET, TEXT, partition, table

MIB = 1024 * 1024


def run(t, **facts):
    return {f.code: f for f in diagnose(TableFacts(table=t, fmt=detect_format(t), **facts))}


def good_stats(**extra):
    return {
        "numRows": "10",
        "numFiles": "1",
        "totalSize": str(256 * MIB),
        "COLUMN_STATS_ACCURATE": '{"BASIC_STATS":"true"}',
        **extra,
    }


def test_healthy_unpartitioned_table_only_has_info():
    t = table("db", "t", params=good_stats())
    found = run(t, column_stats=[], column_stats_last_analyzed=None)
    assert {f.severity for f in found.values()} <= {"info", "warning"}
    assert set(found) == {"MANAGED_TABLE", "COLUMN_STATS_MISSING"}


def test_stats_missing_inaccurate_and_stale():
    assert "STATS_MISSING" in run(table("db", "t"))
    found = run(
        table("db", "t", params=good_stats(COLUMN_STATS_ACCURATE='{"BASIC_STATS":"false"}'))
    )
    assert "STATS_INACCURATE" in found
    found = run(table("db", "t", params=good_stats(numRows="0")))
    assert found["STATS_STALE"].severity == "warning"


def test_spark_statistics_count_as_statistics():
    t = table("db", "t", params={"spark.sql.statistics.numRows": "5"})
    assert "STATS_MISSING" not in run(t)


def test_column_stats_partial_and_stale():
    t = table(
        "db",
        "t",
        cols=[FieldSchema("a", "int", None), FieldSchema("b", "int", None)],
        params=good_stats(transient_lastDdlTime=str(100 * 86400)),
    )

    class Obj:
        colName = "A"

    found = run(t, column_stats=[Obj()], column_stats_last_analyzed=50 * 86400)
    assert found["COLUMN_STATS_PARTIAL"].evidence == {"columns": ["b"]}
    assert "50 days" in found["COLUMN_STATS_STALE"].message
    found = run(t, column_stats=[Obj()], column_stats_last_analyzed=99 * 86400)
    assert "COLUMN_STATS_STALE" not in found


def test_partition_count_thresholds():
    t = table("db", "t", keys=["ds"])
    assert "TOO_MANY_PARTITIONS" not in run(t, partition_count=9_999)
    assert run(t, partition_count=10_000)["TOO_MANY_PARTITIONS"].severity == "warning"
    found = run(t, partition_count=32767, partition_count_exact=False)
    assert "at least 32,767" in found["TOO_MANY_PARTITIONS"].message
    assert run(t, partition_count=100_000)["TOO_MANY_PARTITIONS"].severity == "critical"
    assert "NO_PARTITIONS" in run(t, partition_count=0)
    custom = Thresholds(partitions_warning=5, partitions_critical=10)
    facts = TableFacts(table=t, fmt=detect_format(t), partition_count=6)
    assert diagnose(facts, custom)[0].code == "TOO_MANY_PARTITIONS"


def test_partition_stats_and_small_files():
    t = table("db", "t", keys=["ds"])
    tiny = {"numFiles": "200", "totalSize": str(200 * 1024), "numRows": "1"}
    sample = [partition(t, [f"2024-01-0{i}"], tiny) for i in range(1, 6)]
    sample.append(partition(t, ["2024-01-09"], {"numFiles": "0", "totalSize": "0"}))
    found = run(t, partition_count=6, sample=sample, sample_basis="newest")
    # 1,000 files averaging 1 KiB: tiny files at scale
    assert found["SMALL_FILES"].severity == "critical"
    assert found["SMALL_FILES"].evidence["files"] == 1000
    assert found["EMPTY_PARTITIONS"].evidence == {"examples": [["2024-01-09"]]}
    assert found["PARTITION_STATS_MISSING"].severity == "info"  # 1 of 6


def test_small_files_below_threshold_is_a_warning():
    t = table("db", "t", params=good_stats(numFiles="20", totalSize=str(20 * 8 * MIB)))
    assert run(t)["SMALL_FILES"].severity == "warning"


def test_small_files_tiny_at_scale_is_critical():
    t = table("db", "t", params=good_stats(numFiles="2000", totalSize=str(2000 * 1024)))
    assert run(t)["SMALL_FILES"].severity == "critical"


def test_few_files_are_never_small_files():
    t = table("db", "t", params=good_stats(numFiles="3", totalSize="30"))
    assert "SMALL_FILES" not in run(t)


def test_partition_stats_mostly_missing_is_a_warning():
    t = table("db", "t", keys=["ds"])
    sample = [partition(t, [str(i)]) for i in range(4)]
    found = run(t, partition_count=4, sample=sample, sample_basis="newest")
    assert found["PARTITION_STATS_MISSING"].severity == "warning"
    acc = {"numRows": "1", "COLUMN_STATS_ACCURATE": '{"BASIC_STATS":"false"}'}
    sample = [partition(t, ["1"], acc)]
    assert "PARTITION_STATS_INACCURATE" in run(t, partition_count=1, sample=sample)


def test_format_mismatch_on_table_and_partitions():
    t = table("db", "t", formats=(PARQUET[0], PARQUET[1], TEXT[2]))
    assert run(t)["FORMAT_SERDE_MISMATCH"].severity == "critical"
    t = table("db", "t", keys=["ds"])
    sample = [
        partition(t, ["1"], formats=(ORC[0], ORC[1], PARQUET[2])),
        partition(t, ["2"], formats=ORC),
        partition(t, ["3"]),
    ]
    found = run(t, partition_count=3, sample=sample)
    assert found["PARTITION_FORMAT_SERDE_MISMATCH"].evidence["examples"][0]["values"] == ["1"]
    assert found["PARTITION_FORMATS_DIFFER"].evidence == {"examples": [["2"]]}


def test_table_kinds():
    found = run(table("db", "t", table_type="EXTERNAL_TABLE", params={"EXTERNAL": "TRUE"}))
    assert "leaves the data" in found["EXTERNAL_TABLE"].message
    found = run(
        table("db", "t", table_type="EXTERNAL_TABLE", params={"external.table.purge": "true"})
    )
    assert "deletes the data too" in found["EXTERNAL_TABLE"].message
    found = run(
        table("db", "t", table_type="EXTERNAL_TABLE", params={"TRANSLATED_TO_EXTERNAL": "TRUE"})
    )
    assert "TRANSLATED_TO_EXTERNAL" in found and "EXTERNAL_TABLE" not in found
    found = run(table("db", "t", params={"EXTERNAL": "TRUE"}))
    assert found["TABLE_TYPE_INCONSISTENT"].severity == "warning"
    found = run(table("db", "t", params={"transactional": "true"}))
    assert "ACID" in found["MANAGED_TABLE"].message


def test_locations():
    db = Database(name="db", locationUri="file:/warehouse/db.db")
    t = table("db", "t", location="s3://elsewhere/t")
    assert "MANAGED_OUTSIDE_DATABASE" in run(t, database=db)
    assert "MANAGED_OUTSIDE_DATABASE" not in run(table("db", "t"), database=db)
    assert "NO_LOCATION" in run(table("db", "t", location=None))
    t = table("db", "t", keys=["ds"])
    sample = [partition(t, ["1"], location="s3://other/p1"), partition(t, ["2"])]
    found = run(t, partition_count=2, sample=sample)
    assert found["PARTITIONS_OUTSIDE_TABLE_LOCATION"].evidence["examples"] == ["s3://other/p1"]


def iceberg(**params):
    base = {"table_type": "ICEBERG", "metadata_location": "s3://b/t/metadata/1.metadata.json"}
    base.update(params)
    return table("db", "t", table_type="EXTERNAL_TABLE", location="s3://b/t", params=base)


def test_iceberg_rules():
    assert "ICEBERG_NO_STORAGE_HANDLER" in run(iceberg())
    assert not [f for f in run(iceberg()).values() if f.severity != "info"]
    found = run(iceberg(metadata_location=None))
    assert found["ICEBERG_NO_METADATA_LOCATION"].severity == "critical"
    assert "ICEBERG_METADATA_OUTSIDE_LOCATION" in run(
        iceberg(metadata_location="s3://other/t/metadata/1.metadata.json")
    )
    assert "ICEBERG_METADATA_LOCATION_SUSPICIOUS" in run(
        iceberg(metadata_location="s3://b/t/metadata/1.avro")
    )
    assert "ICEBERG_METADATA_OUTSIDE_LOCATION" in run(
        iceberg(metadata_location="gs://b/t/metadata/1.metadata.json")
    )
    found = run(iceberg(previous_metadata_location="s3://b/t/metadata/1.metadata.json"))
    assert "ICEBERG_METADATA_NOT_ADVANCING" in found
    t = iceberg()
    t.partitionKeys = [FieldSchema("ds", "string", None)]
    assert "ICEBERG_HIVE_PARTITION_KEYS" in run(t)
    # s3a vs s3 resolve to the same place, so no outside-location warning
    assert "ICEBERG_METADATA_OUTSIDE_LOCATION" not in run(
        iceberg(metadata_location="s3a://b/t/metadata/1.metadata.json")
    )


def test_delta_and_spark_placeholder():
    t = table(
        "db",
        "t",
        cols=[FieldSchema("col", "array<string>", "from deserializer")],
        params={"spark.sql.sources.provider": "delta"},
    )
    found = run(t)
    assert "DELTA_TABLE" in found and "SPARK_PLACEHOLDER_SCHEMA" in found
    assert "STATS_MISSING" not in found


def test_view_short_circuits():
    assert list(run(table("db", "v", table_type="VIRTUAL_VIEW"))) == ["VIEW"]
