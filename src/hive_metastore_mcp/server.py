"""The MCP server: tool definitions, descriptions and annotations."""

from __future__ import annotations

import functools
from typing import Annotated, Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from . import __version__
from .client import Metastore, MetastoreError
from .config import Settings
from .tools import MetastoreTools

INSTRUCTIONS = """\
Read-only access to a Hive Metastore (HMS), the catalog shared by Spark, Trino,
Hive, Impala and Flink. Start with list_databases and list_tables, use
get_table for a schema, find_tables to search by table or column name, and
diagnose_table to find partitioning, statistics, small-file and format
problems. Name patterns use the metastore syntax: '*' matches anything and '|'
separates alternatives. Every list is bounded; check 'truncated' or
'has_more' and page with offset where offered. Nothing here can change the
metastore.
"""

READ_ONLY = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=False,
)

Database = Annotated[str, Field(description="Database name")]
TableName = Annotated[str, Field(description="Table name")]
Catalog = Annotated[
    str | None,
    Field(description="Catalog (Hive 3+). Defaults to HMS_CATALOG, else the metastore default"),
]
Limit = Annotated[
    int | None, Field(description="Most items to return (capped by HMS_MAX_RESULTS)", ge=1)
]
Pattern = Annotated[
    str, Field(description="Metastore name pattern: '*' wildcard, '|' between alternatives")
]
TableType = Annotated[
    str | None,
    Field(description="MANAGED_TABLE, EXTERNAL_TABLE, VIRTUAL_VIEW or MATERIALIZED_VIEW"),
]


def _guard(fn):
    """Report anticipated failures as tool errors the model can read."""

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except MetastoreError as exc:
            raise ToolError(str(exc)) from exc

    return wrapper


def build_server(settings: Settings | None = None, metastore: Metastore | None = None) -> MCPServer:
    settings = settings or Settings.from_env()
    tools = MetastoreTools(settings, metastore)
    mcp = MCPServer(
        name="hive-metastore",
        title="Hive Metastore",
        description="Read-only tools for exploring and diagnosing a Hive Metastore",
        instructions=INSTRUCTIONS,
        version=__version__,
    )

    def tool(title: str):
        def register(fn):
            return mcp.tool(title=title, annotations=READ_ONLY)(_guard(fn))

        return register

    @tool("Metastore info")
    def get_metastore_info() -> dict[str, Any]:
        """Check the connection: server version, catalogs, database count and this server's
        settings (endpoints, timeout, limits)."""
        return tools.get_metastore_info()

    @tool("List catalogs")
    def list_catalogs() -> dict[str, Any]:
        """List the metastore's catalogs (Hive 3+) with their descriptions and locations."""
        return tools.list_catalogs()

    @tool("List databases")
    def list_databases(
        pattern: Pattern = "*", catalog: Catalog = None, limit: Limit = None
    ) -> dict[str, Any]:
        """List database names matching a pattern, sorted."""
        return tools.list_databases(pattern, catalog, limit)

    @tool("Get database")
    def get_database(database: Database, catalog: Catalog = None) -> dict[str, Any]:
        """Describe a database: location, managed location, owner, parameters, and for
        Hive 4 remote databases the data connector."""
        return tools.get_database(database, catalog)

    @tool("List tables")
    def list_tables(
        database: Database,
        pattern: Pattern = "*",
        table_type: TableType = None,
        catalog: Catalog = None,
        limit: Limit = None,
    ) -> dict[str, Any]:
        """List tables in a database with their types and comments, optionally filtered by
        name pattern and table type."""
        return tools.list_tables(database, pattern, table_type, catalog, limit)

    @tool("Get table")
    def get_table(database: Database, table: TableName, catalog: Catalog = None) -> dict[str, Any]:
        """Describe a table: columns, partition keys, location, InputFormat/OutputFormat/SerDe,
        parameters, basic statistics, view text, and the detected format (Iceberg, Delta,
        Hudi or plain Hive files, with the evidence for it)."""
        return tools.get_table(database, table, catalog)

    @tool("List partitions")
    def list_partitions(
        database: Database,
        table: TableName,
        filter: Annotated[
            str | None,
            Field(
                description=(
                    'Partition filter on partition keys, e.g. ds >= "2024-01-01" AND '
                    'region = "eu" (string literals in double quotes)'
                )
            ),
        ] = None,
        offset: Annotated[int, Field(description="Partitions to skip, for paging", ge=0)] = 0,
        limit: Limit = None,
        catalog: Catalog = None,
    ) -> dict[str, Any]:
        """List a page of a table's partitions in partition-name order, with location,
        creation time and statistics parameters. Use next_offset to fetch the next page."""
        return tools.list_partitions(database, table, filter, offset, limit, catalog)

    @tool("Get partition")
    def get_partition(
        database: Database,
        table: TableName,
        partition: Annotated[str, Field(description="Partition name, e.g. ds=2024-01-01/hr=00")],
        catalog: Catalog = None,
    ) -> dict[str, Any]:
        """Describe one partition: values, storage, all parameters and statistics, and its
        schema if it differs from the table's."""
        return tools.get_partition(database, table, partition, catalog)

    @tool("Partition statistics")
    def get_partition_stats(
        database: Database,
        table: TableName,
        recent: Annotated[
            int, Field(description="How many of the newest partitions to summarise", ge=1, le=500)
        ] = 10,
        catalog: Catalog = None,
    ) -> dict[str, Any]:
        """Count a table's partitions and summarise the most recent ones (greatest partition
        names): files, bytes, rows and average file size."""
        return tools.get_partition_stats(database, table, recent, catalog)

    @tool("Table and column statistics")
    def get_table_statistics(
        database: Database,
        table: TableName,
        columns: Annotated[
            list[str] | None, Field(description="Columns to fetch statistics for (default all)")
        ] = None,
        catalog: Catalog = None,
    ) -> dict[str, Any]:
        """Table-level statistics (rows, files, size, accuracy flags) and per-column
        statistics (nulls, distinct values, min/max, lengths)."""
        return tools.get_table_statistics(database, table, columns, catalog)

    @tool("List functions")
    def list_functions(
        database: Annotated[
            str | None, Field(description="Database to list; omit to search all databases")
        ] = None,
        pattern: Pattern = "*",
        catalog: Catalog = None,
        limit: Limit = None,
    ) -> dict[str, Any]:
        """List permanent user-defined functions with their classes and resource URIs."""
        return tools.list_functions(database, pattern, catalog, limit)

    @tool("Table lineage (lite)")
    def get_table_lineage_lite(
        database: Database,
        table: TableName,
        catalog: Catalog = None,
        partition_sample: Annotated[
            int, Field(description="Recent partitions to inspect for locations", ge=1, le=500)
        ] = 50,
    ) -> dict[str, Any]:
        """Where a table's data lives and how it is written: location and storage root,
        format, Iceberg metadata file, engines that wrote it, where partitions live, and for
        a view the tables it reads."""
        return tools.get_table_lineage_lite(database, table, catalog, partition_sample)

    @tool("Find tables")
    def find_tables(
        name: Annotated[
            str | None,
            Field(description="Table name or pattern; a plain word matches as a substring"),
        ] = None,
        column: Annotated[
            str | None,
            Field(description="Column name or pattern; a plain word matches as a substring"),
        ] = None,
        database_pattern: Annotated[
            str, Field(description="Databases to search (metastore pattern)")
        ] = "*",
        table_type: TableType = None,
        catalog: Catalog = None,
        limit: Limit = None,
        max_tables_scanned: Annotated[
            int,
            Field(description="Most tables to open when searching by column", ge=1, le=5000),
        ] = 500,
    ) -> dict[str, Any]:
        """Search tables across databases by table name, by column name, or both. A column
        search opens table definitions, so it scans at most max_tables_scanned tables and
        reports whether it stopped early."""
        return tools.find_tables(
            name, column, database_pattern, table_type, catalog, limit, max_tables_scanned
        )

    @tool("Diagnose table")
    def diagnose_table(
        database: Database,
        table: TableName,
        catalog: Catalog = None,
        partition_sample: Annotated[
            int, Field(description="Recent partitions to inspect", ge=1, le=1000)
        ] = 100,
    ) -> dict[str, Any]:
        """Check a table for common problems and explain each one: too many partitions,
        missing, inaccurate or stale statistics, small files, InputFormat/OutputFormat/SerDe
        mismatches, managed versus external semantics, partitions outside the table
        location, and Iceberg tables with a missing or unexpected metadata_location.
        Findings are ordered critical, warning, info."""
        return tools.diagnose_table(database, table, catalog, partition_sample)

    return mcp
