"""Seeds a live metastore through the Thrift API for the live tests.

Everything lives in databases prefixed mcp_live_, dropped and recreated on
each run. This is the only code in the repository that writes to a
metastore, and it only runs in the live tests.
"""

from __future__ import annotations

import copy

from hive_metastore_mcp.client import Metastore
from hive_metastore_mcp.config import Settings
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import (
    ColumnStatistics,
    ColumnStatisticsData,
    ColumnStatisticsDesc,
    ColumnStatisticsObj,
    Database,
    FieldSchema,
    Function,
    GetTableRequest,
    LongColumnStatsData,
    Partition,
    ResourceUri,
    SerDeInfo,
    StorageDescriptor,
    StringColumnStatsData,
    Table,
)

SALES = "mcp_live_sales"
ANALYTICS = "mcp_live_analytics"
MIB = 1024 * 1024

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

ORDER_DAYS = ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]


def _sd(cols, formats, location=None):
    return StorageDescriptor(
        cols=cols,
        location=location,
        inputFormat=formats[0],
        outputFormat=formats[1],
        compressed=False,
        numBuckets=-1,
        serdeInfo=SerDeInfo(
            name=None, serializationLib=formats[2], parameters={"serialization.format": "1"}
        ),
        bucketCols=[],
        sortCols=[],
        parameters={},
    )


def _table(
    db, name, cols, formats=PARQUET, keys=(), table_type="MANAGED_TABLE", params=None, location=None
):
    return Table(
        tableName=name,
        dbName=db,
        owner="mcp_live",
        createTime=0,
        lastAccessTime=0,
        retention=0,
        sd=_sd(cols, formats, location),
        partitionKeys=[FieldSchema(k, "string", None) for k in keys],
        parameters=dict(params or {}),
        tableType=table_type,
    )


def seed(uri: str) -> dict:
    """Create the fixture objects; return facts the tests compare against."""
    settings = Settings.from_env({"HMS_URI": uri, "HMS_TIMEOUT": "60"})
    with Metastore(settings).session() as c:
        existing = set(c.get_all_databases())
        for db in (SALES, ANALYTICS):
            if db in existing:  # Hive 3.1 answers a missing database with an NPE
                c.drop_database(db, True, True)
        c.create_database(
            Database(
                name=SALES,
                description="Sales data for the live tests",
                parameters={"owner_team": "revenue"},
            )
        )
        c.create_database(Database(name=ANALYTICS, description="Derived data", parameters={}))
        sales_location = c.get_database(SALES).locationUri

        # A partitioned table: two keys, five days in region=eu plus one
        # archived partition stored outside the table directory.
        orders = _table(
            SALES,
            "orders",
            [
                FieldSchema("order_id", "bigint", "Order id"),
                FieldSchema("customer_id", "bigint", None),
                FieldSchema("amount", "double", None),
            ],
            keys=("ds", "region"),
            params={"comment": "All orders"},
        )
        c.create_table(orders)
        orders = c.get_table_req(GetTableRequest(dbName=SALES, tblName="orders")).table
        parts = []
        for i, day in enumerate(ORDER_DAYS):
            psd = copy.deepcopy(orders.sd)
            psd.location = f"{orders.sd.location}/ds={day}/region=eu"
            params = {"numFiles": "2", "totalSize": str(256 * MIB), "numRows": str(1000 * (i + 1))}
            if day == "2024-01-03":
                params = {"numFiles": "2", "totalSize": str(256 * MIB)}  # no row count
            parts.append(
                Partition(
                    values=[day, "eu"], dbName=SALES, tableName="orders", sd=psd, parameters=params
                )
            )
        archived = copy.deepcopy(orders.sd)
        archived.location = f"{sales_location}/orders_archive/ds=2023-12-31/region=eu"
        parts.append(
            Partition(
                values=["2023-12-31", "eu"],
                dbName=SALES,
                tableName="orders",
                sd=archived,
                parameters={"numFiles": "1", "totalSize": str(128 * MIB), "numRows": "10"},
            )
        )
        c.add_partitions(parts)

        # An unpartitioned ORC table with basic and column statistics.
        c.create_table(
            _table(
                SALES,
                "customers",
                [FieldSchema("customer_id", "bigint", None), FieldSchema("name", "string", None)],
                formats=ORC,
                params={
                    "numRows": "500",
                    "numFiles": "1",
                    "totalSize": str(200 * MIB),
                    "COLUMN_STATS_ACCURATE": '{"BASIC_STATS":"true"}',
                },
            )
        )
        stats = ColumnStatistics(
            statsDesc=ColumnStatisticsDesc(isTblLevel=True, dbName=SALES, tableName="customers"),
            statsObj=[
                ColumnStatisticsObj(
                    colName="customer_id",
                    colType="bigint",
                    statsData=ColumnStatisticsData(
                        longStats=LongColumnStatsData(
                            lowValue=1, highValue=500, numNulls=0, numDVs=500
                        )
                    ),
                ),
                ColumnStatisticsObj(
                    colName="name",
                    colType="string",
                    statsData=ColumnStatisticsData(
                        stringStats=StringColumnStatsData(
                            maxColLen=32, avgColLen=11.5, numNulls=3, numDVs=480
                        )
                    ),
                ),
            ],
            engine="hive",
        )
        c.update_table_column_statistics(stats)

        # An external text table full of tiny files.
        c.create_table(
            _table(
                SALES,
                "raw_events",
                [FieldSchema("line", "string", None)],
                formats=TEXT,
                table_type="EXTERNAL_TABLE",
                location=f"{sales_location}/landing/raw_events",
                params={"EXTERNAL": "TRUE", "numFiles": "5000", "totalSize": str(5000 * 2048)},
            )
        )

        # Iceberg-style registrations, as Spark or Trino would leave them.
        ice_location = f"{sales_location}/ice_orders"
        c.create_table(
            _table(
                SALES,
                "ice_orders",
                [FieldSchema("order_id", "bigint", None)],
                formats=(
                    "org.apache.hadoop.mapred.FileInputFormat",
                    "org.apache.hadoop.mapred.FileOutputFormat",
                    "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                ),
                table_type="EXTERNAL_TABLE",
                location=ice_location,
                params={
                    "EXTERNAL": "TRUE",
                    "table_type": "ICEBERG",
                    "metadata_location": f"{ice_location}/metadata/00002-aa.metadata.json",
                    "previous_metadata_location": f"{ice_location}/metadata/00001-aa.metadata.json",
                    "format-version": "2",
                },
            )
        )
        c.create_table(
            _table(
                SALES,
                "ice_moved",
                [FieldSchema("order_id", "bigint", None)],
                table_type="EXTERNAL_TABLE",
                location=f"{sales_location}/ice_moved",
                params={
                    "EXTERNAL": "TRUE",
                    "table_type": "ICEBERG",
                    "metadata_location": "s3://old-bucket/ice_moved/metadata/00009-bb.metadata.json",
                },
            )
        )

        # A Parquet table whose SerDe does not match its formats.
        c.create_table(
            _table(
                SALES,
                "bad_serde",
                [FieldSchema("id", "bigint", None)],
                formats=(PARQUET[0], PARQUET[1], TEXT[2]),
                params={"numRows": "1", "numFiles": "1", "totalSize": str(64 * MIB)},
            )
        )

        # A view over orders and customers.
        view_sql = (
            f"SELECT `o`.`order_id`, `c`.`name` FROM `{SALES}`.`orders` `o` "
            f"JOIN `{SALES}`.`customers` `c` ON `o`.`customer_id` = `c`.`customer_id`"
        )
        view = _table(
            SALES,
            "orders_v",
            [FieldSchema("order_id", "bigint", None), FieldSchema("name", "string", None)],
            formats=(None, None, None),
            table_type="VIRTUAL_VIEW",
        )
        view.viewOriginalText = view_sql
        view.viewExpandedText = view_sql
        c.create_table(view)

        c.create_table(
            _table(
                ANALYTICS,
                "daily_revenue",
                [
                    FieldSchema("customer_id", "bigint", None),
                    FieldSchema("revenue", "double", None),
                ],
                params={"spark.sql.create.version": "3.5.1"},
            )
        )

        c.create_function(
            Function(
                functionName="my_upper",
                dbName=SALES,
                className="com.example.hive.Upper",
                ownerName="mcp_live",
                ownerType=1,
                createTime=0,
                functionType=1,
                resourceUris=[ResourceUri(resourceType=1, uri="file:///opt/udf/upper.jar")],
            )
        )
        version = c.getVersion()
    return {"sales_location": sales_location, "version": version}
