"""Rules for diagnose_table. Pure functions over metadata already fetched from the metastore."""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from . import shape
from .formats import FormatInfo, format_mismatch, is_spark_placeholder_schema, lower_params

SEVERITY_ORDER = {"critical": 0, "warning": 1, "info": 2}
MIB = 1024 * 1024
DAY = 86400


@dataclass(frozen=True)
class Thresholds:
    #: Partition counts at which planning slows down noticeably for most engines.
    partitions_warning: int = 10_000
    partitions_critical: int = 100_000
    #: Average file size below which a table or partition has a small-file problem.
    small_file_bytes: int = 32 * MIB
    #: Fewer files than this are never a small-file problem, however small.
    small_file_min_files: int = 10
    tiny_file_bytes: int = 1 * MIB
    #: Column statistics older than the last DDL by more than this are stale.
    stale_stats_days: int = 7


@dataclass
class TableFacts:
    table: object
    fmt: FormatInfo
    database: object | None = None
    partition_count: int | None = None
    partition_count_exact: bool = True
    sample: list = field(default_factory=list)
    sample_basis: str = ""
    #: Column statistics of an unpartitioned table (None when not fetched).
    column_stats: list | None = None
    #: ColumnStatisticsDesc.lastAnalyzed of those statistics, in epoch seconds.
    column_stats_last_analyzed: int | None = None
    now: float = field(default_factory=time.time)


@dataclass
class Finding:
    severity: str
    code: str
    message: str
    evidence: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        out = {"severity": self.severity, "code": self.code, "message": self.message}
        if self.evidence:
            out["evidence"] = self.evidence
        return out


def diagnose(facts: TableFacts, thresholds: Thresholds | None = None) -> list[Finding]:
    t = thresholds or Thresholds()
    findings: list[Finding] = []
    table = facts.table
    if facts.fmt.table_format == "view":
        findings.append(
            Finding(
                "info",
                "VIEW",
                f"{table.tableType} has no storage of its own; nothing else to check",
            )
        )
        return findings
    findings += _table_kind(facts)
    findings += _location(facts)
    findings += _formats(facts)
    findings += _lakehouse(facts)
    findings += _partition_count(facts, t)
    findings += _stats(facts, t)
    findings += _small_files(facts, t)
    findings.sort(key=lambda f: (SEVERITY_ORDER[f.severity], f.code))
    return findings


def _table_kind(facts: TableFacts) -> list[Finding]:
    table = facts.table
    lp = lower_params(table.parameters)
    out = []
    table_type = (table.tableType or "").upper()
    external_param = lp.get("external", "").upper() == "TRUE"
    purge = lp.get("external.table.purge", "").upper() == "TRUE"
    if table_type == "EXTERNAL_TABLE":
        if lp.get("translated_to_external", "").upper() == "TRUE":
            out.append(
                Finding(
                    "info",
                    "TRANSLATED_TO_EXTERNAL",
                    "Created as a managed table, but the metastore translated it to an external "
                    "table with external.table.purge=true (Hive 4 does this for non-transactional "
                    "managed tables). Dropping it still deletes the data.",
                )
            )
        else:
            out.append(
                Finding(
                    "info",
                    "EXTERNAL_TABLE",
                    "External table: dropping it "
                    + (
                        "deletes the data too (external.table.purge=true)"
                        if purge
                        else "leaves the data in place"
                    ),
                    {"external.table.purge": purge},
                )
            )
    elif table_type == "MANAGED_TABLE":
        if external_param:
            out.append(
                Finding(
                    "warning",
                    "TABLE_TYPE_INCONSISTENT",
                    "tableType is MANAGED_TABLE but the EXTERNAL parameter is TRUE; engines "
                    "disagree about whether DROP deletes the data",
                )
            )
        transactional = lp.get("transactional", "").lower() == "true"
        props = lp.get("transactional_properties", "default")
        out.append(
            Finding(
                "info",
                "MANAGED_TABLE",
                "Managed table: dropping it deletes the data"
                + (
                    f"; ACID transactional ({props}), so readers must understand Hive ACID"
                    if transactional
                    else ""
                ),
                {"transactional": transactional},
            )
        )
    return out


def _location(facts: TableFacts) -> list[Finding]:
    table = facts.table
    out = []
    location = table.sd.location if table.sd else None
    if not location:
        if not facts.fmt.storage_handler:
            out.append(Finding("warning", "NO_LOCATION", "The table has no storage location"))
        return out
    db = facts.database
    if (table.tableType or "").upper() == "MANAGED_TABLE" and db is not None:
        roots = [r for r in (db.locationUri, getattr(db, "managedLocationUri", None)) if r]
        if roots and not any(shape.is_under(location, r) for r in roots):
            out.append(
                Finding(
                    "info",
                    "MANAGED_OUTSIDE_DATABASE",
                    "Managed table stored outside its database's directory",
                    {"location": location, "database_locations": roots},
                )
            )
    outside = [
        p
        for p in facts.sample
        if p.sd and p.sd.location and not shape.is_under(p.sd.location, location)
    ]
    if outside:
        out.append(
            Finding(
                "info",
                "PARTITIONS_OUTSIDE_TABLE_LOCATION",
                f"{len(outside)} of {len(facts.sample)} sampled partitions live outside the table "
                "location (fine if intended, but tools that clean up by table directory miss them)",
                {"table_location": location, "examples": [p.sd.location for p in outside[:5]]},
            )
        )
    return out


def _formats(facts: TableFacts) -> list[Finding]:
    if facts.fmt.table_format != "hive" or facts.fmt.spark_provider:
        # Lakehouse tables and Spark datasource tables carry placeholder
        # Hive formats; their real format lives elsewhere.
        return []
    out = []
    table = facts.table
    problem = format_mismatch(table.sd)
    if problem:
        out.append(
            Finding(
                "critical",
                "FORMAT_SERDE_MISMATCH",
                f"{problem}; reads will fail or return garbage",
                {
                    "input_format": table.sd.inputFormat,
                    "output_format": table.sd.outputFormat,
                    "serde": getattr(table.sd.serdeInfo, "serializationLib", None),
                },
            )
        )
    bad, mixed = [], []
    table_formats = _format_key(table.sd)
    for part in facts.sample:
        problem = format_mismatch(part.sd)
        if problem:
            bad.append({"values": part.values, "problem": problem})
        elif part.sd and _format_key(part.sd) != table_formats:
            mixed.append(part.values)
    if bad:
        out.append(
            Finding(
                "critical",
                "PARTITION_FORMAT_SERDE_MISMATCH",
                f"{len(bad)} sampled partitions have an InputFormat/OutputFormat/SerDe mismatch",
                {"examples": bad[:5]},
            )
        )
    if mixed:
        out.append(
            Finding(
                "info",
                "PARTITION_FORMATS_DIFFER",
                f"{len(mixed)} sampled partitions use a different format or SerDe than the table "
                "(Hive allows it; check every engine that reads the table does too)",
                {"examples": mixed[:5]},
            )
        )
    return out


def _format_key(sd) -> tuple:
    if sd is None:
        return ()
    return (sd.inputFormat, sd.outputFormat, getattr(sd.serdeInfo, "serializationLib", None))


def _lakehouse(facts: TableFacts) -> list[Finding]:
    kind = facts.fmt.table_format
    table = facts.table
    lp = lower_params(table.parameters)
    out = []
    if kind == "iceberg":
        location = table.sd.location if table.sd else None
        metadata = lp.get("metadata_location")
        if not metadata:
            out.append(
                Finding(
                    "critical",
                    "ICEBERG_NO_METADATA_LOCATION",
                    "Iceberg table without metadata_location: no engine can load it",
                )
            )
        else:
            evidence = {"metadata_location": metadata, "location": location}
            if not metadata.endswith(".metadata.json"):
                out.append(
                    Finding(
                        "warning",
                        "ICEBERG_METADATA_LOCATION_SUSPICIOUS",
                        "metadata_location does not point at a *.metadata.json file",
                        evidence,
                    )
                )
            if location and not shape.is_under(metadata, location):
                out.append(
                    Finding(
                        "warning",
                        "ICEBERG_METADATA_OUTSIDE_LOCATION",
                        "metadata_location is not under the table location: the table was "
                        "registered from or moved to another place, or write.metadata.path is set",
                        evidence,
                    )
                )
            elif location and _scheme(metadata) != _scheme(location):
                out.append(
                    Finding(
                        "warning",
                        "ICEBERG_LOCATION_SCHEME_MISMATCH",
                        "metadata_location and the table location use different URI schemes "
                        "(e.g. s3 vs s3a); engines configured for one may not read the other",
                        evidence,
                    )
                )
            previous = lp.get("previous_metadata_location")
            if previous and previous == metadata:
                out.append(
                    Finding(
                        "warning",
                        "ICEBERG_METADATA_NOT_ADVANCING",
                        "previous_metadata_location equals metadata_location; a commit did not "
                        "write a new metadata file",
                        evidence,
                    )
                )
        if table.partitionKeys:
            out.append(
                Finding(
                    "warning",
                    "ICEBERG_HIVE_PARTITION_KEYS",
                    "Iceberg table has Hive partition keys; Iceberg tracks partitions itself and "
                    "engines ignore or reject these",
                    {"partition_keys": [k.name for k in table.partitionKeys]},
                )
            )
        if not facts.fmt.storage_handler:
            out.append(
                Finding(
                    "info",
                    "ICEBERG_NO_STORAGE_HANDLER",
                    "No storage_handler parameter: Spark, Trino and Flink read it through their "
                    "Iceberg catalogs, but Hive itself cannot query it",
                )
            )
    elif kind in ("delta", "hudi"):
        message = (
            f"{kind.capitalize()} table: the metastore only holds a pointer; the transaction log "
            "on storage is the source of truth for schema, files and statistics"
        )
        out.append(Finding("info", f"{kind.upper()}_TABLE", message))
    if facts.fmt.spark_provider and is_spark_placeholder_schema(
        table.sd.cols if table.sd else None
    ):
        out.append(
            Finding(
                "info",
                "SPARK_PLACEHOLDER_SCHEMA",
                "The metastore schema is Spark's placeholder `col array<string>`; the real schema "
                "is in the spark.sql.sources.schema parameters and only Spark understands it",
            )
        )
    return out


def _scheme(uri: str) -> str:
    return (shape.normalise_location(uri) or "").split(":", 1)[0]


def _partition_count(facts: TableFacts, t: Thresholds) -> list[Finding]:
    table = facts.table
    if not table.partitionKeys or facts.partition_count is None:
        return []
    count = facts.partition_count
    shown = f"{count:,}" if facts.partition_count_exact else f"at least {count:,}"
    evidence = {"partition_count": count, "exact": facts.partition_count_exact}
    if count == 0:
        return [
            Finding(
                "info",
                "NO_PARTITIONS",
                "Partitioned table with no partitions registered; if data exists on storage, "
                "register it (MSCK REPAIR TABLE or ALTER TABLE ... ADD PARTITION)",
                evidence,
            )
        ]
    if count >= t.partitions_critical:
        severity = "critical"
    elif count >= t.partitions_warning:
        severity = "warning"
    else:
        return []
    return [
        Finding(
            severity,
            "TOO_MANY_PARTITIONS",
            f"{shown} partitions: queries without a partition filter, and planning in general, "
            "will be slow; consider coarser partitioning or a table format that tracks files "
            "itself",
            evidence,
        )
    ]


def _has_basic_stats(params: dict[str, str] | None) -> bool:
    stats = shape.basic_stats(params)
    return "numRows" in stats or "spark.sql.statistics.numRows" in stats


def _stats(facts: TableFacts, t: Thresholds) -> list[Finding]:
    if facts.fmt.table_format in ("iceberg", "delta", "hudi"):
        return []  # these keep their statistics in their own metadata
    table = facts.table
    out = []
    if not table.partitionKeys:
        params = table.parameters or {}
        stats = shape.basic_stats(params)
        accuracy = shape.stats_accuracy(params)
        if not _has_basic_stats(params):
            out.append(
                Finding(
                    "warning",
                    "STATS_MISSING",
                    "No row count in the table statistics; cost-based optimisers will guess "
                    "(run ANALYZE TABLE ... COMPUTE STATISTICS)",
                    {"basic_stats": stats},
                )
            )
        elif accuracy is not None and str(accuracy.get("BASIC_STATS", "")).lower() != "true":
            out.append(
                Finding(
                    "warning",
                    "STATS_INACCURATE",
                    "COLUMN_STATS_ACCURATE does not mark the basic statistics as accurate; data "
                    "changed since they were computed",
                    {"COLUMN_STATS_ACCURATE": accuracy},
                )
            )
        if stats.get("numRows") == 0 and stats.get("totalSize", 0) > 0:
            out.append(
                Finding(
                    "warning",
                    "STATS_STALE",
                    "Statistics say 0 rows but the table has data files; the files were probably "
                    "written outside Hive",
                    {"basic_stats": stats},
                )
            )
        if facts.column_stats is not None:
            out += _column_stats(facts, t)
        return out

    sample = facts.sample
    if not sample:
        return out
    missing = [p for p in sample if not _has_basic_stats(p.parameters)]
    if missing:
        severity = "warning" if len(missing) * 2 >= len(sample) else "info"
        out.append(
            Finding(
                severity,
                "PARTITION_STATS_MISSING",
                f"{len(missing)} of {len(sample)} sampled partitions ({facts.sample_basis}) "
                "have no row count",
                {"examples": [p.values for p in missing[:5]]},
            )
        )
    inaccurate = [
        p
        for p in sample
        if _has_basic_stats(p.parameters)
        and (acc := shape.stats_accuracy(p.parameters)) is not None
        and str(acc.get("BASIC_STATS", "")).lower() != "true"
    ]
    if inaccurate:
        out.append(
            Finding(
                "warning",
                "PARTITION_STATS_INACCURATE",
                f"{len(inaccurate)} of {len(sample)} sampled partitions have statistics marked "
                "inaccurate",
                {"examples": [p.values for p in inaccurate[:5]]},
            )
        )
    return out


def _column_stats(facts: TableFacts, t: Thresholds) -> list[Finding]:
    table = facts.table
    columns = [c.name for c in (table.sd.cols if table.sd else []) or []]
    with_stats = {o.colName.lower() for o in facts.column_stats or []}
    out = []
    if not with_stats:
        out.append(
            Finding(
                "warning",
                "COLUMN_STATS_MISSING",
                "No column statistics; optimisers cannot estimate selectivity or join sizes "
                "(run ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS)",
                {"columns": len(columns)},
            )
        )
        return out
    without = [c for c in columns if c.lower() not in with_stats]
    if without:
        out.append(
            Finding(
                "info",
                "COLUMN_STATS_PARTIAL",
                f"{len(without)} of {len(columns)} columns have no statistics",
                {"columns": without[:20]},
            )
        )
    ddl_time = shape.to_int((table.parameters or {}).get("transient_lastDdlTime"))
    last = facts.column_stats_last_analyzed
    if last and ddl_time and ddl_time - last > t.stale_stats_days * DAY:
        out.append(
            Finding(
                "warning",
                "COLUMN_STATS_STALE",
                f"Column statistics were computed {(ddl_time - last) // DAY} days before the "
                "table last changed",
                {"last_analyzed": shape.iso(last), "last_ddl": shape.iso(ddl_time)},
            )
        )
    return out


def _small_files(facts: TableFacts, t: Thresholds) -> list[Finding]:
    if facts.fmt.table_format in ("iceberg", "delta", "hudi"):
        return []
    table = facts.table
    if not table.partitionKeys:
        units = [("table", table.parameters)]
    else:
        units = [(p.values, p.parameters) for p in facts.sample]
    files = size = 0
    small_units = []
    empty_units = []
    for label, params in units:
        stats = shape.basic_stats(params)
        n, s = stats.get("numFiles"), stats.get("totalSize")
        if n is None or s is None:
            continue
        if n == 0:
            empty_units.append(label)
            continue
        files += n
        size += s
        if n >= t.small_file_min_files and s / n < t.small_file_bytes:
            small_units.append(label)
    out = []
    if files >= t.small_file_min_files and size / files < t.small_file_bytes:
        avg = size / files
        scope = "the table" if not table.partitionKeys else f"{len(units)} sampled partitions"
        severity = "critical" if avg < t.tiny_file_bytes and files >= 1000 else "warning"
        out.append(
            Finding(
                severity,
                "SMALL_FILES",
                f"{files:,} files averaging {avg / MIB:.2f} MiB across {scope}; compact them "
                f"(target files of 128 MiB or more)",
                {
                    "files": files,
                    "total_bytes": size,
                    "average_file_bytes": int(avg),
                    "units_below_threshold": len(small_units),
                },
            )
        )
    if empty_units and table.partitionKeys:
        out.append(
            Finding(
                "info",
                "EMPTY_PARTITIONS",
                f"{len(empty_units)} sampled partitions report numFiles=0",
                {"examples": empty_units[:5]},
            )
        )
    return out
