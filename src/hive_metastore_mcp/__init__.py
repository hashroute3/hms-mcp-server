"""A read-only MCP server for the Apache Hive Metastore."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("hive-metastore-mcp")
except PackageNotFoundError:  # running from a source tree without installing
    __version__ = "0.0.0"

__all__ = ["__version__"]
