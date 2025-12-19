import pytest

from hive_metastore_mcp.formats import (
    detect_format,
    engine_hints,
    format_mismatch,
    is_spark_placeholder_schema,
)
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import FieldSchema

from fakes import ORC, PARQUET, TEXT, sd, table

AVRO = (
    "org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat",
    "org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat",
    "org.apache.hadoop.hive.serde2.avro.AvroSerDe",
)
CSV = (TEXT[0], TEXT[1], "org.apache.hadoop.hive.serde2.OpenCSVSerde")


@pytest.mark.parametrize(
    "formats, expected",
    [(PARQUET, "parquet"), (ORC, "orc"), (AVRO, "avro"), (TEXT, "text"), (CSV, "csv")],
)
def test_plain_hive_file_formats(formats, expected):
    info = detect_format(table("db", "t", formats=formats))
    assert (info.table_format, info.file_format) == ("hive", expected)


def test_iceberg_by_table_type_and_by_handler():
    t = table("db", "t", params={"table_type": "iceberg", "metadata_location": "s3://x/m.json"})
    info = detect_format(t)
    assert info.table_format == "iceberg" and info.file_format == "parquet"
    assert "metadata_location is set" in info.evidence
    t = table(
        "db",
        "t",
        params={
            "storage_handler": "org.apache.iceberg.mr.hive.HiveIcebergStorageHandler",
            "write.format.default": "ORC",
        },
    )
    info = detect_format(t)
    assert info.table_format == "iceberg" and info.file_format == "orc"
    assert info.storage_handler.endswith("HiveIcebergStorageHandler")


def test_delta_from_spark():
    t = table("db", "t", params={"spark.sql.sources.provider": "DELTA"})
    assert detect_format(t).table_format == "delta"


def test_hudi_from_input_format_and_sync_params():
    t = table(
        "db",
        "t",
        formats=("org.apache.hudi.hadoop.HoodieParquetInputFormat", PARQUET[1], PARQUET[2]),
        params={"last_commit_time_sync": "20240101"},
    )
    info = detect_format(t)
    assert info.table_format == "hudi"
    assert len(info.evidence) == 2


def test_spark_datasource_and_other_handler_and_view():
    t = table("db", "t", formats=TEXT, params={"spark.sql.sources.provider": "parquet"})
    info = detect_format(t)
    assert (info.table_format, info.file_format, info.spark_provider) == (
        "hive",
        "parquet",
        "parquet",
    )
    t = table(
        "db", "t", params={"storage_handler": "org.apache.hadoop.hive.hbase.HBaseStorageHandler"}
    )
    assert detect_format(t).table_format == "HBaseStorageHandler"
    assert detect_format(table("db", "v", table_type="VIRTUAL_VIEW")).table_format == "view"


def test_format_mismatch():
    assert format_mismatch(sd(formats=PARQUET)) is None
    assert format_mismatch(sd(formats=TEXT)) is None
    assert format_mismatch(sd(formats=CSV)) is None
    problem = format_mismatch(sd(formats=(PARQUET[0], PARQUET[1], TEXT[2])))
    assert "reads parquet but SerDe LazySimpleSerDe" in problem
    problem = format_mismatch(sd(formats=(ORC[0], PARQUET[1], ORC[2])))
    assert "OutputFormat MapredParquetOutputFormat writes parquet" in problem
    problem = format_mismatch(sd(formats=(TEXT[0], TEXT[1], ORC[2])))
    assert "reads text but SerDe OrcSerde handles orc" in problem
    assert format_mismatch(None) is None


def test_placeholder_schema_and_engines():
    assert is_spark_placeholder_schema([FieldSchema("col", "array<string>", "from deserializer")])
    assert not is_spark_placeholder_schema([FieldSchema("id", "bigint", None)])
    assert engine_hints({"trino_version": "440", "spark.sql.create.version": "3.5"}) == [
        "spark",
        "trino",
    ]
    assert engine_hints({"flink.watermark": "x"}) == ["flink"]
    assert engine_hints(None) == []
