"""An in-memory stand-in for the generated ThriftHiveMetastore.Client.

It implements only the calls the server makes, with the metastore's own
exceptions for missing objects, so the tools and the error translation in
client.Metastore run unchanged on top of it.
"""

from __future__ import annotations

import copy
import re

from hive_metastore_mcp.client import Metastore
from hive_metastore_mcp.config import Endpoint, Settings
from hive_metastore_mcp.shape import compile_pattern, partition_name
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import (
    BooleanColumnStatsData,
    Catalog,
    ColumnStatistics,
    ColumnStatisticsData,
    ColumnStatisticsDesc,
    ColumnStatisticsObj,
    Database,
    FieldSchema,
    Function,
    GetAllFunctionsResponse,
    GetCatalogResponse,
    GetCatalogsResponse,
    GetTableResult,
    GetTablesResult,
    LongColumnStatsData,
    MetaException,
    NoSuchObjectException,
    Partition,
    ResourceUri,
    SerDeInfo,
    StorageDescriptor,
    StringColumnStatsData,
    Table,
    TableMeta,
    TableStatsResult,
)

PARQUET = (
    "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
    "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
)
ORC = (
    "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
    "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
    "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
)
TEXT = (
    "org.apache.hadoop.mapred.TextInputFormat",
    "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
    "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
)


def sd(location=None, formats=PARQUET, cols=None):
    return StorageDescriptor(
        cols=cols if cols is not None else [FieldSchema("id", "bigint", "the id")],
        location=location,
        inputFormat=formats[0],
        outputFormat=formats[1],
        compressed=False,
        numBuckets=-1,
        serdeInfo=SerDeInfo(serializationLib=formats[2], parameters={"serialization.format": "1"}),
        bucketCols=[],
        sortCols=[],
        parameters={},
    )


def table(
    db,
    name,
    *,
    cols=None,
    keys=(),
    table_type="MANAGED_TABLE",
    params=None,
    formats=PARQUET,
    location="default",
    view_text=None,
):
    if location == "default":
        location = f"file:/warehouse/{db}.db/{name}"
    return Table(
        tableName=name,
        dbName=db,
        owner="hive",
        createTime=1_700_000_000,
        lastAccessTime=0,
        sd=sd(location, formats, cols),
        partitionKeys=[FieldSchema(k, "string", None) for k in keys],
        parameters=dict(params or {}),
        tableType=table_type,
        viewOriginalText=view_text,
        viewExpandedText=view_text,
        catName="hive",
    )


def partition(tbl, values, params=None, location=None, formats=None):
    psd = copy.deepcopy(tbl.sd)
    name = partition_name(tbl.partitionKeys, values)
    psd.location = location or f"{tbl.sd.location}/{name}"
    if formats:
        psd.inputFormat, psd.outputFormat = formats[0], formats[1]
        psd.serdeInfo.serializationLib = formats[2]
    return Partition(
        values=list(values),
        dbName=tbl.dbName,
        tableName=tbl.tableName,
        createTime=1_700_000_100,
        lastAccessTime=0,
        sd=psd,
        parameters=dict(params or {}),
        catName="hive",
    )


def _strip_catalog(name: str) -> tuple[str | None, str]:
    match = re.fullmatch(r"@([^#]+)#(.*)", name)
    return (match.group(1), match.group(2)) if match else (None, name)


class FakeClient:
    """Implements the subset of ThriftHiveMetastore.Iface the tools use."""

    def __init__(self):
        self.catalogs = {"hive": Catalog("hive", "Default catalog", "file:/warehouse")}
        self.databases: dict[str, Database] = {}
        self.tables: dict[tuple[str, str], Table] = {}
        self.partitions: dict[tuple[str, str], list[Partition]] = {}
        self.functions: list[Function] = []
        self.column_stats: dict[tuple[str, str], list[ColumnStatisticsObj]] = {}
        self.last_analyzed: dict[tuple[str, str], int] = {}
        self.calls: list[tuple] = []
        self.fail_with: dict[str, Exception] = {}
        self.version = "4.0.1"

    # -- seeding -------------------------------------------------------------
    def add_db(self, name, **kw):
        self.databases[name] = Database(
            name=name,
            description=kw.get("description"),
            locationUri=kw.get("location", f"file:/warehouse/{name}.db"),
            parameters=kw.get("params", {}),
            ownerName="hive",
            catalogName="hive",
            createTime=1_700_000_000,
            type=1,
        )

    def add_table(self, tbl, partitions=()):
        self.tables[(tbl.dbName, tbl.tableName)] = tbl
        if tbl.partitionKeys:
            self.partitions[(tbl.dbName, tbl.tableName)] = list(partitions)

    # -- helpers -----------------------------------------------------------
    def _record(self, name, *args):
        self.calls.append((name, *args))
        if name in self.fail_with:
            raise self.fail_with[name]

    def _db(self, name):
        _, name = _strip_catalog(name)
        if name not in self.databases:
            raise NoSuchObjectException(message=f"database hive.{name} not found")
        return name

    def _tbl(self, db, name):
        db = self._db(db)
        key = (db, name)
        if key not in self.tables:
            raise NoSuchObjectException(message=f"hive.{db}.{name} table not found")
        return self.tables[key]

    def _parts(self, db, name):
        tbl = self._tbl(db, name)
        parts = self.partitions.get((tbl.dbName, tbl.tableName), [])
        return tbl, sorted(parts, key=lambda p: partition_name(tbl.partitionKeys, p.values))

    # -- Thrift calls ------------------------------------------------------
    def getVersion(self):
        self._record("getVersion")
        return self.version

    def get_catalogs(self):
        self._record("get_catalogs")
        return GetCatalogsResponse(names=list(self.catalogs))

    def get_catalog(self, req):
        self._record("get_catalog", req.name)
        if req.name not in self.catalogs:
            raise NoSuchObjectException(message=f"catalog {req.name} not found")
        return GetCatalogResponse(catalog=self.catalogs[req.name])

    def get_all_databases(self):
        self._record("get_all_databases")
        return list(self.databases)

    def get_databases(self, pattern):
        self._record("get_databases", pattern)
        _, pattern = _strip_catalog(pattern)
        match = compile_pattern(pattern)
        return [d for d in self.databases if match(d)]

    def get_database(self, name):
        self._record("get_database", name)
        return self.databases[self._db(name)]

    def get_table_meta(self, db_patterns, tbl_patterns, tbl_types):
        self._record("get_table_meta", db_patterns, tbl_patterns, tbl_types)
        _, db_patterns = _strip_catalog(db_patterns)
        db_match, tbl_match = compile_pattern(db_patterns), compile_pattern(tbl_patterns)
        return [
            TableMeta(
                dbName=t.dbName,
                tableName=t.tableName,
                tableType=t.tableType,
                comments=t.parameters.get("comment"),
                catName="hive",
            )
            for t in self.tables.values()
            if db_match(t.dbName)
            and tbl_match(t.tableName)
            and (not tbl_types or t.tableType in tbl_types)
        ]

    def get_table_req(self, req):
        self._record("get_table_req", req.dbName, req.tblName, req.catName)
        return GetTableResult(table=copy.deepcopy(self._tbl(req.dbName, req.tblName)))

    def get_table_objects_by_name_req(self, req):
        self._record("get_table_objects_by_name_req", req.dbName, tuple(req.tblNames))
        db = self._db(req.dbName)
        return GetTablesResult(
            tables=[self.tables[(db, n)] for n in req.tblNames if (db, n) in self.tables]
        )

    def get_num_partitions_by_filter(self, db, tbl, filter):
        self._record("get_num_partitions_by_filter", db, tbl, filter)
        _, parts = self._parts(db, tbl)
        return len(parts)

    def get_partition_names(self, db, tbl, max_parts):
        self._record("get_partition_names", db, tbl, max_parts)
        assert -1 <= max_parts <= 32767, "max_parts is a Thrift i16"
        t, parts = self._parts(db, tbl)
        names = [partition_name(t.partitionKeys, p.values) for p in parts]
        return names if max_parts < 0 else names[:max_parts]

    def get_partitions_by_names(self, db, tbl, names):
        self._record("get_partitions_by_names", db, tbl, tuple(names))
        t, parts = self._parts(db, tbl)
        wanted = set(names)
        return [p for p in parts if partition_name(t.partitionKeys, p.values) in wanted]

    def get_partitions_by_filter(self, db, tbl, filter, max_parts):
        """Understands `key = "v"`, `key > "v"`, `key >= "v"` and AND, which is enough here."""
        self._record("get_partitions_by_filter", db, tbl, filter, max_parts)
        assert -1 <= max_parts <= 32767
        t, parts = self._parts(db, tbl)
        keys = [k.name for k in t.partitionKeys]
        conds = []
        for clause in re.split(r"(?i)\s+and\s+", filter):
            m = re.fullmatch(r'\s*(\w+)\s*(=|>=|>|<=|<)\s*"([^"]*)"\s*', clause)
            if not m or m.group(1) not in keys:
                raise MetaException(message=f"Error parsing partition filter: {filter}")
            conds.append((keys.index(m.group(1)), m.group(2), m.group(3)))
        ops = {
            "=": lambda a, b: a == b,
            ">": lambda a, b: a > b,
            ">=": lambda a, b: a >= b,
            "<": lambda a, b: a < b,
            "<=": lambda a, b: a <= b,
        }
        out = [p for p in parts if all(ops[op](p.values[i], v) for i, op, v in conds)]
        return out if max_parts < 0 else out[:max_parts]

    def get_partition_by_name(self, db, tbl, name):
        self._record("get_partition_by_name", db, tbl, name)
        t, parts = self._parts(db, tbl)
        for p in parts:
            if partition_name(t.partitionKeys, p.values) == name:
                return p
        raise NoSuchObjectException(message=f"partition {name} not found")

    def get_table_statistics_req(self, req):
        self._record("get_table_statistics_req", req.dbName, req.tblName, tuple(req.colNames))
        t = self._tbl(req.dbName, req.tblName)
        stats = self.column_stats.get((t.dbName, t.tableName), [])
        wanted = {c.lower() for c in req.colNames}
        return TableStatsResult(tableStats=[o for o in stats if o.colName.lower() in wanted])

    def get_table_column_statistics(self, db, tbl, col):
        self._record("get_table_column_statistics", db, tbl, col)
        t = self._tbl(db, tbl)
        objs = [o for o in self.column_stats.get((t.dbName, t.tableName), []) if o.colName == col]
        if not objs:
            raise NoSuchObjectException(message=f"no stats for {col}")
        desc = ColumnStatisticsDesc(
            isTblLevel=True,
            dbName=t.dbName,
            tableName=t.tableName,
            lastAnalyzed=self.last_analyzed.get((t.dbName, t.tableName), 1_700_000_000),
        )
        return ColumnStatistics(statsDesc=desc, statsObj=objs)

    def get_functions(self, db, pattern):
        self._record("get_functions", db, pattern)
        db = self._db(db)
        match = compile_pattern(pattern)
        return [f.functionName for f in self.functions if f.dbName == db and match(f.functionName)]

    def get_function(self, db, name):
        self._record("get_function", db, name)
        db = self._db(db)
        for f in self.functions:
            if f.dbName == db and f.functionName == name:
                return f
        raise NoSuchObjectException(message=f"function {db}.{name} not found")

    def get_all_functions(self):
        self._record("get_all_functions")
        return GetAllFunctionsResponse(functions=list(self.functions))


class FakeMetastore(Metastore):
    """A Metastore whose connections go to a FakeClient, keeping the real error translation."""

    def __init__(self, client: FakeClient, settings: Settings | None = None):
        super().__init__(settings or Settings())
        self.client = client
        self.sessions = 0

    def _connect(self):
        self.sessions += 1
        return Endpoint("fake", 9083), _NullTransport(), self.client


class _NullTransport:
    def close(self):
        pass


def long_stats(col, low, high, nulls=0, ndv=10):
    return ColumnStatisticsObj(
        colName=col,
        colType="bigint",
        statsData=ColumnStatisticsData(
            longStats=LongColumnStatsData(lowValue=low, highValue=high, numNulls=nulls, numDVs=ndv)
        ),
    )


def string_stats(col, max_len=10, avg_len=4.5, nulls=0, ndv=5):
    return ColumnStatisticsObj(
        colName=col,
        colType="string",
        statsData=ColumnStatisticsData(
            stringStats=StringColumnStatsData(
                maxColLen=max_len, avgColLen=avg_len, numNulls=nulls, numDVs=ndv
            )
        ),
    )


def bool_stats(col, trues=3, falses=2, nulls=1):
    return ColumnStatisticsObj(
        colName=col,
        colType="boolean",
        statsData=ColumnStatisticsData(
            booleanStats=BooleanColumnStatsData(numTrues=trues, numFalses=falses, numNulls=nulls)
        ),
    )


def function(db, name, cls, jar=None):
    return Function(
        functionName=name,
        dbName=db,
        className=cls,
        ownerName="hive",
        ownerType=1,
        createTime=1_700_000_000,
        functionType=1,
        resourceUris=[ResourceUri(resourceType=1, uri=jar)] if jar else [],
        catName="hive",
    )
