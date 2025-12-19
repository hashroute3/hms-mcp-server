"""The tool implementations. Each method opens one metastore session and returns a dict."""

from __future__ import annotations

import logging

from . import shape
from .client import (
    APPLICATION_ERRORS,
    I16_MAX,
    Metastore,
    MetastoreError,
    NotFoundError,
    qualify_db,
)
from .config import Settings
from .diagnose import SEVERITY_ORDER, TableFacts, Thresholds, diagnose
from .formats import detect_format, engine_hints, lower_params
from .thrift_gen.hive_metastore.ttypes import (
    GetCatalogRequest,
    GetTableRequest,
    GetTablesRequest,
    TableStatsRequest,
)

log = logging.getLogger(__name__)

TABLE_TYPES = ("MANAGED_TABLE", "EXTERNAL_TABLE", "VIRTUAL_VIEW", "MATERIALIZED_VIEW")
# Partition parameters worth showing in a listing; the rest are in get_partition.
_PARTITION_SUMMARY_PARAMS = shape.STAT_PARAMS + ("COLUMN_STATS_ACCURATE", "transient_lastDdlTime")
_BATCH = 100
MAX_COLUMN_STATS = 200


class MetastoreTools:
    def __init__(self, settings: Settings, metastore: Metastore | None = None, thresholds=None):
        self.settings = settings
        self.hms = metastore or Metastore(settings)
        self.thresholds = thresholds or Thresholds()

    # -- helpers -----------------------------------------------------------

    def _catalog(self, catalog: str | None) -> str | None:
        return catalog or self.settings.default_catalog

    def _limit(self, limit: int | None, default: int = 100) -> int:
        if limit is None:
            limit = default
        if limit < 1:
            raise MetastoreError("limit must be at least 1")
        return min(limit, self.settings.max_results)

    @staticmethod
    def _offset(offset: int | None) -> int:
        if offset is not None and offset < 0:
            raise MetastoreError("offset must not be negative")
        return offset or 0

    @staticmethod
    def _bounded(items: list, limit: int) -> tuple[list, bool]:
        return items[:limit], len(items) > limit

    def _table(self, c, database: str, table: str, catalog: str | None):
        req = GetTableRequest(dbName=database, tblName=table, catName=catalog)
        return c.get_table_req(req).table

    def _count_partitions(
        self, c, database: str, table: str, catalog: str | None
    ) -> tuple[int, bool]:
        """Return (count, exact). An empty filter counts every partition in one call."""
        db = qualify_db(database, catalog)
        try:
            return int(c.get_num_partitions_by_filter(db, table, "")), True
        except APPLICATION_ERRORS as exc:  # older metastores reject the empty filter
            log.debug("get_num_partitions_by_filter failed, falling back to names: %s", exc)
        names = c.get_partition_names(db, table, I16_MAX)
        return len(names), len(names) < I16_MAX

    def _partition_names(
        self, c, database: str, table: str, catalog: str | None, need: int, count: int
    ):
        """At least the first `need` partition names (all of them if need is None)."""
        db = qualify_db(database, catalog)
        if need is not None and need <= I16_MAX:
            return c.get_partition_names(db, table, need)
        if count > self.settings.max_partition_names:
            raise MetastoreError(
                f"{database}.{table} has {count:,} partitions, more than HMS_MAX_PARTITION_NAMES "
                f"({self.settings.max_partition_names:,}); narrow the request with a filter"
            )
        return c.get_partition_names(db, table, -1)

    def _partitions_by_names(
        self, c, database: str, table: str, catalog: str | None, names: list[str]
    ):
        db = qualify_db(database, catalog)
        found = []
        for i in range(0, len(names), _BATCH):
            found += c.get_partitions_by_names(db, table, names[i : i + _BATCH])
        order = {name: i for i, name in enumerate(names)}
        return found, order

    def _recent_partitions(self, c, database, table, catalog, keys, count, sample: int):
        """The `sample` partitions with the greatest names (newest, for date-like keys)."""
        if count == 0 or sample == 0:
            return [], "no partitions"
        if count <= self.settings.max_partition_names:
            names = c.get_partition_names(qualify_db(database, catalog), table, -1)
            chosen = list(reversed(names[-sample:]))
            basis = f"the {len(chosen)} with the greatest names, newest first for date-like keys"
        else:
            names = c.get_partition_names(qualify_db(database, catalog), table, sample)
            chosen = names[:sample]
            basis = (
                f"the {len(chosen)} with the smallest names: the table has too many partitions to "
                "list them all (HMS_MAX_PARTITION_NAMES)"
            )
        parts, _ = self._partitions_by_names(c, database, table, catalog, chosen)
        rank = {name: i for i, name in enumerate(chosen)}
        parts.sort(key=lambda p: rank.get(shape.partition_name(keys, p.values), 0))
        return parts, basis

    def _partition_summary(self, table, part, name: str | None = None) -> dict:
        params = part.parameters or {}
        out = {
            "name": name or shape.partition_name(table.partitionKeys, part.values),
            "values": list(part.values or []),
            "location": part.sd.location if part.sd else None,
            "created": shape.iso(part.createTime),
            "parameters": {k: params[k] for k in _PARTITION_SUMMARY_PARAMS if k in params},
        }
        if (
            part.sd
            and table.sd
            and (
                part.sd.inputFormat != table.sd.inputFormat
                or getattr(part.sd.serdeInfo, "serializationLib", None)
                != getattr(table.sd.serdeInfo, "serializationLib", None)
            )
        ):
            out["input_format"] = part.sd.inputFormat
            out["serde"] = getattr(part.sd.serdeInfo, "serializationLib", None)
        return out

    def _table_ref(self, database: str, table: str, catalog: str | None) -> dict:
        ref = {"database": database, "table": table}
        if catalog:
            ref["catalog"] = catalog
        return ref

    # -- tools -------------------------------------------------------------

    def get_metastore_info(self) -> dict:
        with self.hms.session() as c:
            try:
                version = c.getVersion()
            except APPLICATION_ERRORS as exc:
                version = None
                log.debug("getVersion failed: %s", exc)
            try:
                catalogs = list(c.get_catalogs().names or [])
            except APPLICATION_ERRORS as exc:  # Hive 2 has no catalogs
                catalogs = None
                log.debug("get_catalogs failed: %s", exc)
            databases = c.get_all_databases()
        return {
            "server_version": version,
            "catalogs": catalogs,
            "database_count": len(databases),
            "settings": self.settings.describe(),
        }

    def list_catalogs(self) -> dict:
        with self.hms.session() as c:
            names = sorted(c.get_catalogs().names or [])
            shown, truncated = self._bounded(names, self.settings.max_results)
            catalogs = []
            for name in shown[:50]:
                try:
                    cat = c.get_catalog(GetCatalogRequest(name=name)).catalog
                    catalogs.append(
                        {
                            "name": cat.name,
                            "description": cat.description,
                            "location": cat.locationUri,
                        }
                    )
                except APPLICATION_ERRORS:
                    catalogs.append({"name": name})
            catalogs += [{"name": name} for name in shown[50:]]
        return {"catalogs": catalogs, "count": len(names), "truncated": truncated}

    def list_databases(
        self, pattern: str = "*", catalog: str | None = None, limit: int | None = None
    ) -> dict:
        catalog = self._catalog(catalog)
        limit = self._limit(limit, self.settings.max_results)
        with self.hms.session() as c:
            names = sorted(c.get_databases(qualify_db(pattern or "*", catalog)))
        shown, truncated = self._bounded(names, limit)
        return {"databases": shown, "count": len(names), "truncated": truncated}

    def get_database(self, database: str, catalog: str | None = None) -> dict:
        catalog = self._catalog(catalog)
        with self.hms.session() as c:
            db = c.get_database(qualify_db(database, catalog))
        params, truncated = shape.clip_params(db.parameters)
        out = {
            "name": db.name,
            "catalog": db.catalogName,
            "description": shape.clip(db.description),
            "location": db.locationUri,
            "managed_location": db.managedLocationUri,
            "owner": db.ownerName,
            "created": shape.iso(db.createTime),
            "type": None if db.type is None else {1: "NATIVE", 2: "REMOTE"}.get(db.type, db.type),
            "connector": db.connector_name,
            "remote_database": db.remote_dbname,
            "parameters": params,
        }
        if truncated:
            out["parameters_truncated"] = True
        return {k: v for k, v in out.items() if v not in (None, {})} | {"name": db.name}

    def list_tables(
        self,
        database: str,
        pattern: str = "*",
        table_type: str | None = None,
        catalog: str | None = None,
        limit: int | None = None,
    ) -> dict:
        catalog = self._catalog(catalog)
        limit = self._limit(limit, self.settings.max_results)
        types = None
        if table_type:
            table_type = table_type.upper()
            if table_type not in TABLE_TYPES:
                raise MetastoreError(f"table_type must be one of {', '.join(TABLE_TYPES)}")
            types = [table_type]
        with self.hms.session() as c:
            # Fails with NoSuchObjectException for a missing database, where
            # get_table_meta would quietly return nothing.
            c.get_database(qualify_db(database, catalog))
            metas = c.get_table_meta(qualify_db(database, catalog), pattern or "*", types)
        metas.sort(key=lambda m: m.tableName)
        shown, truncated = self._bounded(metas, limit)
        tables = []
        for m in shown:
            item = {"name": m.tableName, "type": m.tableType}
            if m.comments:
                item["comment"] = shape.clip(m.comments, 300)
            tables.append(item)
        return {"database": database, "tables": tables, "count": len(metas), "truncated": truncated}

    def get_table(self, database: str, table: str, catalog: str | None = None) -> dict:
        catalog = self._catalog(catalog)
        with self.hms.session() as c:
            t = self._table(c, database, table, catalog)
        return self._describe_table(t, catalog)

    def _describe_table(self, t, catalog: str | None) -> dict:
        fmt = detect_format(t)
        cols = (t.sd.cols if t.sd else None) or []
        params, truncated = shape.clip_params(t.parameters)
        shown_cols, cols_truncated = self._bounded(cols, self.settings.max_results)
        out = {
            "database": t.dbName,
            "table": t.tableName,
            "catalog": t.catName,
            "type": t.tableType,
            "owner": t.owner,
            "created": shape.iso(t.createTime),
            "last_access": shape.iso(t.lastAccessTime),
            "format": fmt.as_dict(),
            "columns": [shape.field(f) for f in shown_cols],
            "column_count": len(cols),
            "partition_keys": [shape.field(f) for f in t.partitionKeys or []],
            "storage": shape.storage(t.sd),
            "parameters": params,
            "basic_stats": shape.basic_stats(t.parameters),
            "engines": engine_hints(t.parameters),
        }
        if cols_truncated:
            out["columns_truncated"] = True
        if truncated:
            out["parameters_truncated"] = True
        if t.viewOriginalText or t.viewExpandedText:
            out["view_original_text"] = shape.clip(t.viewOriginalText)
            out["view_expanded_text"] = shape.clip(t.viewExpandedText)
        if t.temporary:
            out["temporary"] = True
        if t.rewriteEnabled:
            out["rewrite_enabled"] = True
        lp = lower_params(t.parameters)
        if fmt.table_format == "iceberg":
            out["iceberg"] = {
                "metadata_location": lp.get("metadata_location"),
                "previous_metadata_location": lp.get("previous_metadata_location"),
                "format_version": lp.get("format-version"),
                "current_snapshot_id": lp.get("current-snapshot-id"),
            }
        return {k: v for k, v in out.items() if v is not None}

    def list_partitions(
        self,
        database: str,
        table: str,
        filter: str | None = None,
        offset: int | None = 0,
        limit: int | None = None,
        catalog: str | None = None,
    ) -> dict:
        catalog = self._catalog(catalog)
        offset = self._offset(offset)
        limit = self._limit(limit, 100)
        db = qualify_db(database, catalog)
        with self.hms.session() as c:
            t = self._table(c, database, table, catalog)
            if not t.partitionKeys:
                raise MetastoreError(f"{database}.{table} is not partitioned")
            wanted = offset + limit + 1  # one extra, to know whether there is a next page
            if filter:
                if wanted > I16_MAX:
                    raise MetastoreError(
                        f"offset + limit must stay below {I16_MAX} when a filter is given"
                    )
                parts = c.get_partitions_by_filter(db, table, filter, wanted)
                rows = [(shape.partition_name(t.partitionKeys, p.values), p) for p in parts]
                rows.sort(key=lambda r: r[0])
                page = rows[offset : offset + limit]
                has_more = len(rows) > offset + limit
            else:
                count = None
                if wanted > I16_MAX:
                    count, _ = self._count_partitions(c, database, table, catalog)
                names = self._partition_names(c, database, table, catalog, wanted, count or 0)
                page_names = names[offset : offset + limit]
                has_more = len(names) > offset + limit
                parts, order = self._partitions_by_names(c, database, table, catalog, page_names)
                parts.sort(
                    key=lambda p: order.get(shape.partition_name(t.partitionKeys, p.values), 0)
                )
                page = [(shape.partition_name(t.partitionKeys, p.values), p) for p in parts]
        out = {
            **self._table_ref(database, table, catalog),
            "partition_keys": [k.name for k in t.partitionKeys],
            "partitions": [self._partition_summary(t, p, name) for name, p in page],
            "offset": offset,
            "limit": limit,
            "has_more": has_more,
        }
        if filter:
            out["filter"] = filter
        if has_more:
            out["next_offset"] = offset + limit
        return out

    def get_partition(
        self, database: str, table: str, partition: str, catalog: str | None = None
    ) -> dict:
        catalog = self._catalog(catalog)
        with self.hms.session() as c:
            t = self._table(c, database, table, catalog)
            if not t.partitionKeys:
                raise MetastoreError(f"{database}.{table} is not partitioned")
            p = c.get_partition_by_name(qualify_db(database, catalog), table, partition)
        params, truncated = shape.clip_params(p.parameters)
        out = {
            **self._table_ref(database, table, catalog),
            "name": shape.partition_name(t.partitionKeys, p.values),
            "values": dict(zip([k.name for k in t.partitionKeys], p.values or [], strict=False)),
            "created": shape.iso(p.createTime),
            "last_access": shape.iso(p.lastAccessTime),
            "storage": shape.storage(p.sd),
            "parameters": params,
            "basic_stats": shape.basic_stats(p.parameters),
        }
        accuracy = shape.stats_accuracy(p.parameters)
        if accuracy is not None:
            out["stats_accuracy"] = accuracy
        if truncated:
            out["parameters_truncated"] = True
        if p.sd and t.sd and [f.name for f in p.sd.cols or []] != [f.name for f in t.sd.cols or []]:
            out["columns"] = [
                shape.field(f) for f in (p.sd.cols or [])[: self.settings.max_results]
            ]
            out["schema_differs_from_table"] = True
        return out

    def get_partition_stats(
        self, database: str, table: str, recent: int = 10, catalog: str | None = None
    ) -> dict:
        catalog = self._catalog(catalog)
        recent = min(self._limit(recent, 10), 500)
        with self.hms.session() as c:
            t = self._table(c, database, table, catalog)
            if not t.partitionKeys:
                raise MetastoreError(f"{database}.{table} is not partitioned")
            count, exact = self._count_partitions(c, database, table, catalog)
            parts, basis = self._recent_partitions(
                c, database, table, catalog, t.partitionKeys, count, recent
            )
        files = size = rows = 0
        with_stats = 0
        for p in parts:
            stats = shape.basic_stats(p.parameters)
            files += stats.get("numFiles", 0)
            size += stats.get("totalSize", 0)
            if "numRows" in stats:
                rows += max(stats["numRows"], 0)
                with_stats += 1
        sample = {
            "partitions": len(parts),
            "basis": basis,
            "files": files,
            "total_bytes": size,
            "rows": rows if with_stats else None,
            "partitions_with_row_counts": with_stats,
            "average_file_bytes": int(size / files) if files else None,
        }
        return {
            **self._table_ref(database, table, catalog),
            "partition_keys": [k.name for k in t.partitionKeys],
            "partition_count": count,
            "partition_count_exact": exact,
            "recent_partitions": [self._partition_summary(t, p) for p in parts],
            "recent_totals": sample,
        }

    def get_table_statistics(
        self,
        database: str,
        table: str,
        columns: list[str] | None = None,
        catalog: str | None = None,
    ) -> dict:
        catalog = self._catalog(catalog)
        with self.hms.session() as c:
            t = self._table(c, database, table, catalog)
            all_cols = [f.name for f in (t.sd.cols if t.sd else None) or []]
            if columns:
                lookup = {name.lower(): name for name in all_cols}
                unknown = [col for col in columns if col.lower() not in lookup]
                if unknown:
                    raise NotFoundError(f"{database}.{table} has no column(s) {', '.join(unknown)}")
                wanted = [lookup[col.lower()] for col in columns]
            else:
                wanted = all_cols
            wanted_shown = wanted[:MAX_COLUMN_STATS]
            objs = []
            if wanted_shown:
                result = c.get_table_statistics_req(
                    TableStatsRequest(
                        dbName=database, tblName=table, colNames=wanted_shown, catName=catalog
                    )
                )
                objs = result.tableStats or []
        have = {o.colName.lower() for o in objs}
        out = {
            **self._table_ref(database, table, catalog),
            "partitioned": bool(t.partitionKeys),
            "basic_stats": shape.basic_stats(t.parameters),
            "stats_accuracy": shape.stats_accuracy(t.parameters),
            "column_stats": [shape.column_stats(o) for o in objs],
            "columns_without_stats": [col for col in wanted_shown if col.lower() not in have],
        }
        if len(wanted) > MAX_COLUMN_STATS:
            out["columns_truncated"] = True
        if t.partitionKeys:
            out["note"] = (
                "Hive keeps statistics of partitioned tables per partition; see "
                "get_partition_stats and get_partition"
            )
        return out

    def list_functions(
        self,
        database: str | None = None,
        pattern: str = "*",
        catalog: str | None = None,
        limit: int | None = None,
    ) -> dict:
        catalog = self._catalog(catalog)
        limit = self._limit(limit, 50)
        with self.hms.session() as c:
            if database:
                names = sorted(c.get_functions(qualify_db(database, catalog), pattern or "*"))
                shown, truncated = self._bounded(names, limit)
                funcs = [c.get_function(qualify_db(database, catalog), name) for name in shown]
                total = len(names)
            else:
                match = shape.compile_pattern(pattern)
                every = c.get_all_functions().functions or []
                every = [
                    f
                    for f in every
                    if match(f.functionName) and (not catalog or (f.catName or "hive") == catalog)
                ]
                every.sort(key=lambda f: (f.dbName or "", f.functionName))
                funcs, truncated = self._bounded(every, limit)
                total = len(every)
        types = {1: "JAVA"}
        resource_types = {1: "JAR", 2: "FILE", 3: "ARCHIVE"}
        items = [
            {
                "database": f.dbName,
                "name": f.functionName,
                "class": f.className,
                "owner": f.ownerName,
                "type": types.get(f.functionType, f.functionType),
                "created": shape.iso(f.createTime),
                "resources": [
                    {"type": resource_types.get(r.resourceType, r.resourceType), "uri": r.uri}
                    for r in f.resourceUris or []
                ],
            }
            for f in funcs
        ]
        return {"functions": items, "count": total, "truncated": truncated}

    def get_table_lineage_lite(
        self, database: str, table: str, catalog: str | None = None, partition_sample: int = 50
    ) -> dict:
        catalog = self._catalog(catalog)
        sample_size = min(self._limit(partition_sample, 50), 500)
        with self.hms.session() as c:
            t = self._table(c, database, table, catalog)
            count = exact = None
            parts: list = []
            basis = None
            if t.partitionKeys:
                count, exact = self._count_partitions(c, database, table, catalog)
                parts, basis = self._recent_partitions(
                    c, database, table, catalog, t.partitionKeys, count, sample_size
                )
        fmt = detect_format(t)
        location = t.sd.location if t.sd else None
        lp = lower_params(t.parameters)
        out: dict = {
            **self._table_ref(database, table, catalog),
            "type": t.tableType,
            "format": fmt.as_dict(),
            "location": shape.location_parts(location),
            "storage": {k: v for k, v in shape.storage(t.sd).items() if k != "serde_parameters"},
            "engines": engine_hints(t.parameters),
        }
        if fmt.table_format == "iceberg":
            out["metadata_location"] = shape.location_parts(lp.get("metadata_location"))
        if fmt.table_format == "view":
            out["upstream_tables"] = shape.view_references(t.viewExpandedText or t.viewOriginalText)
            out["view_original_text"] = shape.clip(t.viewOriginalText, 2000)
        if t.partitionKeys:
            under = [p for p in parts if p.sd and shape.is_under(p.sd.location, location)]
            outside = [p for p in parts if p.sd and p.sd.location and p not in under]
            roots = sorted(
                {
                    f"{lp_['scheme']}://{lp_['authority'] or ''}"
                    for p in parts
                    if (lp_ := shape.location_parts(p.sd.location if p.sd else None))
                }
            )
            out["partitions"] = {
                "count": count,
                "count_exact": exact,
                "sampled": len(parts),
                "sample_basis": basis,
                "under_table_location": len(under),
                "outside_table_location": len(outside),
                "outside_examples": [p.sd.location for p in outside[:5]],
                "storage_roots": roots[:20],
            }
        return out

    def find_tables(
        self,
        name: str | None = None,
        column: str | None = None,
        database_pattern: str = "*",
        table_type: str | None = None,
        catalog: str | None = None,
        limit: int | None = None,
        max_tables_scanned: int = 500,
    ) -> dict:
        if not name and not column:
            raise MetastoreError("give a table name, a column name, or both")
        catalog = self._catalog(catalog)
        limit = self._limit(limit, 50)
        max_scan = max(1, min(max_tables_scanned, 5000))
        types = None
        if table_type:
            table_type = table_type.upper()
            if table_type not in TABLE_TYPES:
                raise MetastoreError(f"table_type must be one of {', '.join(TABLE_TYPES)}")
            types = [table_type]
        tbl_pattern = shape.contains_pattern(name) if name else "*"
        with self.hms.session() as c:
            metas = c.get_table_meta(
                qualify_db(database_pattern or "*", catalog), tbl_pattern, types
            )
            metas.sort(key=lambda m: (m.dbName, m.tableName))
            if not column:
                shown, truncated = self._bounded(metas, limit)
                return {
                    "matches": [
                        {"database": m.dbName, "table": m.tableName, "type": m.tableType}
                        for m in shown
                    ],
                    "count": len(metas),
                    "truncated": truncated,
                }
            col_match = shape.compile_pattern(shape.contains_pattern(column))
            to_scan = metas[:max_scan]
            by_db: dict[str, list[str]] = {}
            for m in to_scan:
                by_db.setdefault(m.dbName, []).append(m.tableName)
            matches = []
            for db, names in by_db.items():
                for i in range(0, len(names), _BATCH):
                    req = GetTablesRequest(
                        dbName=db, tblNames=names[i : i + _BATCH], catName=catalog
                    )
                    for t in c.get_table_objects_by_name_req(req).tables or []:
                        cols = list((t.sd.cols if t.sd else None) or []) + list(
                            t.partitionKeys or []
                        )
                        hits = [{"name": f.name, "type": f.type} for f in cols if col_match(f.name)]
                        if hits:
                            matches.append(
                                {
                                    "database": t.dbName,
                                    "table": t.tableName,
                                    "type": t.tableType,
                                    "columns": hits[:20],
                                }
                            )
        matches.sort(key=lambda m: (m["database"], m["table"]))
        shown, truncated = self._bounded(matches, limit)
        return {
            "matches": shown,
            "count": len(matches),
            "truncated": truncated,
            "tables_considered": len(metas),
            "tables_scanned": len(to_scan),
            "scan_truncated": len(metas) > len(to_scan),
        }

    def diagnose_table(
        self, database: str, table: str, catalog: str | None = None, partition_sample: int = 100
    ) -> dict:
        catalog = self._catalog(catalog)
        sample_size = min(self._limit(partition_sample, 100), 1000)
        notes = []
        with self.hms.session() as c:
            t = self._table(c, database, table, catalog)
            fmt = detect_format(t)
            facts = TableFacts(table=t, fmt=fmt)
            try:
                facts.database = c.get_database(qualify_db(t.dbName or database, catalog))
            except APPLICATION_ERRORS as exc:
                notes.append(f"could not read the database: {exc}")
            if t.partitionKeys and fmt.table_format != "view":
                facts.partition_count, facts.partition_count_exact = self._count_partitions(
                    c, database, table, catalog
                )
                facts.sample, facts.sample_basis = self._recent_partitions(
                    c, database, table, catalog, t.partitionKeys, facts.partition_count, sample_size
                )
            elif fmt.table_format == "hive" and not t.partitionKeys:
                cols = [f.name for f in (t.sd.cols if t.sd else None) or []][:MAX_COLUMN_STATS]
                if cols:
                    try:
                        result = c.get_table_statistics_req(
                            TableStatsRequest(
                                dbName=database, tblName=table, colNames=cols, catName=catalog
                            )
                        )
                        facts.column_stats = result.tableStats or []
                        if facts.column_stats:
                            first = facts.column_stats[0].colName
                            full = c.get_table_column_statistics(
                                qualify_db(database, catalog), table, first
                            )
                            facts.column_stats_last_analyzed = full.statsDesc.lastAnalyzed
                    except APPLICATION_ERRORS as exc:
                        notes.append(f"could not read column statistics: {exc}")
        findings = diagnose(facts, self.thresholds)
        summary = {level: 0 for level in SEVERITY_ORDER}
        for f in findings:
            summary[f.severity] += 1
        out = {
            **self._table_ref(database, table, catalog),
            "type": t.tableType,
            "format": fmt.table_format,
            "file_format": fmt.file_format,
            "summary": summary,
            "findings": [f.as_dict() for f in findings],
        }
        if t.partitionKeys:
            out["partition_count"] = facts.partition_count
            out["partitions_sampled"] = len(facts.sample)
            out["sample_basis"] = facts.sample_basis
        if notes:
            out["notes"] = notes
        return out
