"""Command-line entry point: hive-metastore-mcp [--transport stdio|streamable-http]."""

from __future__ import annotations

import argparse
import logging
import sys

from . import __version__
from .config import ConfigError, Settings
from .server import build_server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="hive-metastore-mcp",
        description="A read-only MCP server for the Apache Hive Metastore.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument(
        "--transport",
        choices=("stdio", "streamable-http"),
        default="stdio",
        help="MCP transport (default: stdio)",
    )
    parser.add_argument(
        "--host", default="127.0.0.1", help="Bind address for streamable-http (default: 127.0.0.1)"
    )
    parser.add_argument(
        "--port", type=int, default=8000, help="Port for streamable-http (default: 8000)"
    )
    parser.add_argument("--uri", help="Metastore URI(s); overrides HMS_URI")
    parser.add_argument(
        "--timeout", type=float, help="Socket timeout in seconds; overrides HMS_TIMEOUT"
    )
    parser.add_argument(
        "--log-level",
        default="WARNING",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Log level for messages on stderr (default: WARNING)",
    )
    args = parser.parse_args(argv)

    # stdout carries the MCP protocol in stdio mode, so logs go to stderr.
    logging.basicConfig(
        level=args.log_level,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        settings = Settings.from_env(endpoints=args.uri, timeout=args.timeout)
    except ConfigError as exc:
        parser.error(str(exc))
    logging.getLogger("hive_metastore_mcp").info("Settings: %s", settings.describe())

    server = build_server(settings)
    if args.transport == "stdio":
        server.run("stdio")
    else:
        server.run("streamable-http", host=args.host, port=args.port)
    return 0


if __name__ == "__main__":
    sys.exit(main())
