"""Settings, read from the environment (and overridable from the command line)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import urlsplit

DEFAULT_URI = "thrift://localhost:9083"
DEFAULT_PORT = 9083


class ConfigError(ValueError):
    """A setting has a value the server cannot use."""


@dataclass(frozen=True)
class Endpoint:
    host: str
    port: int

    def __str__(self) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"{host}:{self.port}"


@dataclass(frozen=True)
class Settings:
    """Everything the server needs to reach the metastore and bound its output."""

    endpoints: tuple[Endpoint, ...] = field(default_factory=lambda: parse_uris(DEFAULT_URI))
    #: Socket connect and read timeout, in seconds.
    timeout: float = 30.0
    #: "buffered" (the metastore default) or "framed"
    #: (hive.metastore.thrift.framed.transport.enabled=true).
    transport: str = "buffered"
    #: "binary" (the metastore default) or "compact"
    #: (hive.metastore.thrift.compact.protocol.enabled=true).
    protocol: str = "binary"
    #: Catalog used when a tool call does not name one. None means the
    #: metastore's default catalog (normally "hive").
    default_catalog: str | None = None
    #: Hard ceiling on any list a tool returns, whatever limit the caller asks for.
    max_results: int = 1000
    #: The most partition names the server will pull into memory for one call
    #: (needed to find the newest partitions of a table, or to page past the
    #: first 32767). Larger tables are sampled from the start instead.
    max_partition_names: int = 100_000

    def describe(self) -> dict[str, object]:
        """A credential-free summary, safe to log or return to a client."""
        return {
            "uris": [f"thrift://{e}" for e in self.endpoints],
            "timeout_seconds": self.timeout,
            "transport": self.transport,
            "protocol": self.protocol,
            "default_catalog": self.default_catalog,
            "max_results": self.max_results,
            "max_partition_names": self.max_partition_names,
        }

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, **overrides: object) -> Settings:
        env = os.environ if env is None else env
        values: dict[str, object] = {
            "endpoints": parse_uris(env.get("HMS_URI") or DEFAULT_URI),
            "timeout": _number(env, "HMS_TIMEOUT", 30.0, float),
            "transport": _choice(env, "HMS_TRANSPORT", "buffered", ("buffered", "framed")),
            "protocol": _choice(env, "HMS_PROTOCOL", "binary", ("binary", "compact")),
            "default_catalog": env.get("HMS_CATALOG") or None,
            "max_results": _number(env, "HMS_MAX_RESULTS", 1000, int),
            "max_partition_names": _number(env, "HMS_MAX_PARTITION_NAMES", 100_000, int),
        }
        values.update({k: v for k, v in overrides.items() if v is not None})
        if isinstance(values["endpoints"], str):
            values["endpoints"] = parse_uris(values["endpoints"])
        return cls(**values)  # type: ignore[arg-type]


def parse_uris(value: str) -> tuple[Endpoint, ...]:
    """Parse a hive.metastore.uris style list: thrift://a:9083,thrift://b:9083.

    The endpoints are tried in order, as the Hive client does. User info in a
    URI is rejected rather than silently dropped: the metastore Thrift
    protocol has no place for it, and echoing it back would leak it.
    """
    endpoints = []
    for raw in value.split(","):
        raw = raw.strip()
        if not raw:
            continue
        if "://" not in raw:
            raw = f"thrift://{raw}"
        parts = urlsplit(raw)
        if parts.scheme != "thrift":
            raise ConfigError(f"HMS_URI entries must use thrift://, got {parts.scheme}://")
        if "@" in parts.netloc:
            raise ConfigError("HMS_URI must not contain credentials")
        if not parts.hostname:
            raise ConfigError("HMS_URI entry has no host")
        try:
            port = parts.port or DEFAULT_PORT
        except ValueError as exc:
            raise ConfigError(f"HMS_URI has an invalid port: {exc}") from None
        endpoints.append(Endpoint(parts.hostname, port))
    if not endpoints:
        raise ConfigError("HMS_URI is empty")
    return tuple(endpoints)


def _number(env: Mapping[str, str], name: str, default, kind):
    raw = env.get(name)
    if raw in (None, ""):
        return default
    try:
        value = kind(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from None
    if value <= 0:
        raise ConfigError(f"{name} must be positive, got {raw!r}")
    return value


def _choice(env: Mapping[str, str], name: str, default: str, allowed: tuple[str, ...]) -> str:
    value = (env.get(name) or default).strip().lower()
    if value not in allowed:
        raise ConfigError(f"{name} must be one of {', '.join(allowed)}, got {value!r}")
    return value
