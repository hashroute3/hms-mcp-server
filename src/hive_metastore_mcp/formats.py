"""Recognise table formats (Iceberg, Delta, Hudi, plain Hive files) from metastore metadata."""

from __future__ import annotations

from dataclasses import dataclass, field

# Simple class name -> file format, for InputFormat, OutputFormat and SerDe classes.
_INPUT_FORMATS = {
    "MapredParquetInputFormat": "parquet",
    "OrcInputFormat": "orc",
    "AvroContainerInputFormat": "avro",
    "TextInputFormat": "text",
    "SequenceFileInputFormat": "sequencefile",
    "RCFileInputFormat": "rcfile",
}
_OUTPUT_FORMATS = {
    "MapredParquetOutputFormat": "parquet",
    "OrcOutputFormat": "orc",
    "AvroContainerOutputFormat": "avro",
    "HiveIgnoreKeyTextOutputFormat": "text",
    "IgnoreKeyTextOutputFormat": "text",
    "HiveSequenceFileOutputFormat": "sequencefile",
    "SequenceFileOutputFormat": "sequencefile",
    "RCFileOutputFormat": "rcfile",
}
# A SerDe maps to the set of file formats it can read.
_ROW_SERDES = frozenset({"text", "sequencefile"})
_SERDES = {
    "ParquetHiveSerDe": frozenset({"parquet"}),
    "OrcSerde": frozenset({"orc"}),
    "AvroSerDe": frozenset({"avro"}),
    "ColumnarSerDe": frozenset({"rcfile"}),
    "LazyBinaryColumnarSerDe": frozenset({"rcfile"}),
    "LazySimpleSerDe": _ROW_SERDES,
    "LazyBinarySerDe": _ROW_SERDES,
    "OpenCSVSerde": _ROW_SERDES,
    "JsonSerDe": _ROW_SERDES,
    "RegexSerDe": _ROW_SERDES,
    "MultiDelimitSerDe": _ROW_SERDES,
}
# Row SerDes that say more about the data than "text" does.
_TEXT_FLAVOURS = {"OpenCSVSerde": "csv", "JsonSerDe": "json", "RegexSerDe": "regex"}

# spark.sql.sources.provider values that are plain file formats.
_SPARK_FILE_PROVIDERS = {
    "parquet": "parquet",
    "orc": "orc",
    "avro": "avro",
    "csv": "csv",
    "json": "json",
    "text": "text",
}

ICEBERG_HANDLER = "org.apache.iceberg.mr.hive.HiveIcebergStorageHandler"


def simple_name(class_name: str | None) -> str:
    return (class_name or "").rsplit(".", 1)[-1]


def input_format_family(class_name: str | None) -> str | None:
    return _INPUT_FORMATS.get(simple_name(class_name))


def output_format_family(class_name: str | None) -> str | None:
    return _OUTPUT_FORMATS.get(simple_name(class_name))


def serde_families(class_name: str | None) -> frozenset[str] | None:
    return _SERDES.get(simple_name(class_name))


def lower_params(params: dict[str, str] | None) -> dict[str, str]:
    return {k.lower(): v for k, v in (params or {}).items()}


@dataclass
class FormatInfo:
    """What a table is, as far as the metastore can tell."""

    #: iceberg, delta, hudi, hive (plain files), view, or a storage handler's name.
    table_format: str
    #: parquet, orc, avro, text, csv, json, sequencefile, rcfile, or None if unknown.
    file_format: str | None
    evidence: list[str] = field(default_factory=list)
    storage_handler: str | None = None
    #: Set when Spark wrote the table as a datasource table (USING ...).
    spark_provider: str | None = None

    def as_dict(self) -> dict[str, object]:
        return {
            "table_format": self.table_format,
            "file_format": self.file_format,
            "storage_handler": self.storage_handler,
            "spark_provider": self.spark_provider,
            "evidence": self.evidence,
        }


def detect_format(table) -> FormatInfo:
    """Work out a table's format from its type, parameters and storage descriptor."""
    params = table.parameters or {}
    lp = lower_params(params)
    sd = table.sd
    input_format = getattr(sd, "inputFormat", None)
    serde = getattr(getattr(sd, "serdeInfo", None), "serializationLib", None)
    handler = lp.get("storage_handler")
    provider = lp.get("spark.sql.sources.provider")
    provider_l = provider.lower() if provider else None
    evidence: list[str] = []

    def info(kind: str, file_format: str | None) -> FormatInfo:
        return FormatInfo(kind, file_format, evidence, handler, provider)

    if (table.tableType or "").upper() in ("VIRTUAL_VIEW", "MATERIALIZED_VIEW") and not handler:
        evidence.append(f"tableType={table.tableType}")
        return info("view", None)

    # Iceberg: Hive, Spark, Trino, Flink and Impala all set table_type=ICEBERG.
    if lp.get("table_type", "").upper() == "ICEBERG":
        evidence.append("table_type=ICEBERG")
    if handler and "iceberg" in handler.lower():
        evidence.append(f"storage_handler={handler}")
    if "iceberg" in (input_format or "").lower():
        evidence.append(f"inputFormat={input_format}")
    if evidence:
        if "metadata_location" in lp:
            evidence.append("metadata_location is set")
        return info("iceberg", lp.get("write.format.default", "parquet").lower())

    # Delta Lake, registered by Spark (USING delta) or by the Delta Hive connector.
    if provider_l == "delta":
        evidence.append("spark.sql.sources.provider=delta")
    if handler and "delta" in handler.lower():
        evidence.append(f"storage_handler={handler}")
    if "delta" in (input_format or "").lower():
        evidence.append(f"inputFormat={input_format}")
    if evidence:
        return info("delta", "parquet")

    # Hudi: its Hive sync registers Hoodie input formats and sync bookkeeping.
    if provider_l == "hudi":
        evidence.append("spark.sql.sources.provider=hudi")
    if "hoodie" in (input_format or "").lower() or "hudi" in (input_format or "").lower():
        evidence.append(f"inputFormat={input_format}")
    if "last_commit_time_sync" in lp:
        evidence.append("last_commit_time_sync is set")
    if any(k.startswith("hoodie.") for k in lp):
        evidence.append("hoodie.* parameters")
    if evidence:
        return info("hudi", "parquet")

    if handler:
        evidence.append(f"storage_handler={handler}")
        return info(simple_name(handler), None)

    if provider_l in _SPARK_FILE_PROVIDERS:
        evidence.append(f"spark.sql.sources.provider={provider}")
        return info("hive", _SPARK_FILE_PROVIDERS[provider_l])

    family = input_format_family(input_format)
    if family == "text" and simple_name(serde) in _TEXT_FLAVOURS:
        family = _TEXT_FLAVOURS[simple_name(serde)]
    if family:
        evidence.append(f"inputFormat={input_format}")
    elif serde_families(serde) and len(serde_families(serde)) == 1:
        family = next(iter(serde_families(serde)))
        evidence.append(f"serde={serde}")
    return info("hive", family)


def format_mismatch(sd) -> str | None:
    """Return a description if the InputFormat, OutputFormat and SerDe disagree."""
    if sd is None:
        return None
    input_format = sd.inputFormat
    output_format = sd.outputFormat
    serde = getattr(sd.serdeInfo, "serializationLib", None)
    in_family = input_format_family(input_format)
    out_family = output_format_family(output_format)
    serde_set = serde_families(serde)
    if in_family and out_family and in_family != out_family:
        return (
            f"InputFormat {simple_name(input_format)} reads {in_family} but OutputFormat "
            f"{simple_name(output_format)} writes {out_family}"
        )
    if in_family and serde_set and in_family not in serde_set:
        return (
            f"InputFormat {simple_name(input_format)} reads {in_family} but SerDe "
            f"{simple_name(serde)} handles {'/'.join(sorted(serde_set))}"
        )
    if out_family and serde_set and out_family not in serde_set:
        return (
            f"OutputFormat {simple_name(output_format)} writes {out_family} but SerDe "
            f"{simple_name(serde)} handles {'/'.join(sorted(serde_set))}"
        )
    return None


def is_spark_placeholder_schema(cols) -> bool:
    """Spark stores a dummy `col array<string>` column for non-Hive-compatible tables."""
    if not cols or len(cols) != 1:
        return False
    col = cols[0]
    return col.name == "col" and (col.type or "").lower() == "array<string>"


# Parameters that engines leave behind when they create or write a table.
_ENGINE_MARKERS = (
    ("spark", ("spark.sql.create.version", "spark.sql.sources.provider")),
    ("trino", ("trino_version", "trino_query_id")),
    ("presto", ("presto_version", "presto_query_id")),
    ("impala", ("impala.lastcomputestatstime", "impala.events.catalogserviceid")),
    ("flink", ("flink.connector", "connector", "is_generic")),
    ("hudi-sync", ("last_commit_time_sync",)),
)


def engine_hints(params: dict[str, str] | None) -> list[str]:
    """Engines that, by their parameters, created or wrote this table."""
    lp = lower_params(params)
    found = [engine for engine, keys in _ENGINE_MARKERS if any(k in lp for k in keys)]
    if any(k.startswith("flink.") for k in lp) and "flink" not in found:
        found.append("flink")
    return found
