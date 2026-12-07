# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[semantic versioning](https://semver.org/).

## [Unreleased]

### Added

- CI runs the MCP conformance suite (`scripts/conformance.sh`).
- Releases also publish `server.json` to the MCP Registry.

## [0.1.0] - 2026-12-06

### Added

- Read-only MCP server for the Hive Metastore over Thrift, with stdio and
  streamable HTTP transports.
- Tools: `get_metastore_info`, `list_catalogs`, `list_databases`,
  `get_database`, `list_tables`, `get_table`, `list_partitions`,
  `get_partition`, `get_partition_stats`, `get_table_statistics`,
  `list_functions`, `get_table_lineage_lite`, `find_tables` and
  `diagnose_table`.
- Format detection for Iceberg, Delta Lake, Hudi, Spark datasource tables and
  plain Hive files.
- Configuration through `HMS_URI` (with failover across several URIs),
  `HMS_TIMEOUT`, `HMS_TRANSPORT`, `HMS_PROTOCOL`, `HMS_CATALOG`,
  `HMS_MAX_RESULTS` and `HMS_MAX_PARTITION_NAMES`.
- Thrift bindings generated from the Hive 4.2.1 IDL; live-tested against
  Hive 3.1.3, 4.0.1 and 4.2.1.
