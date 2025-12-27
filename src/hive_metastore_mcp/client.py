"""A thin connection layer over the generated Thrift client.

Each tool call opens its own connection and closes it when done. The
metastore is happy with short-lived connections (every Hive CLI does this),
it keeps tool calls independent of each other when they run on worker
threads, and a metastore restart never leaves a stale socket behind.
"""

from __future__ import annotations

import logging
import socket
from collections.abc import Iterator
from contextlib import contextmanager

from thrift.protocol import TBinaryProtocol, TCompactProtocol
from thrift.Thrift import TApplicationException, TException
from thrift.transport import TSocket, TTransport

from .config import Endpoint, Settings
from .thrift_gen.hive_metastore import ThriftHiveMetastore
from .thrift_gen.hive_metastore.ttypes import (
    ConfigValSecurityException,
    InvalidInputException,
    InvalidObjectException,
    InvalidOperationException,
    MetaException,
    NoSuchObjectException,
    UnknownDBException,
    UnknownTableException,
)

log = logging.getLogger(__name__)

# max_parts and similar limits are Thrift i16 values.
I16_MAX = 32767


class MetastoreError(Exception):
    """A failure to report to the caller. The message is safe to show."""


class NotFoundError(MetastoreError):
    pass


class UnreachableError(MetastoreError):
    pass


class MetastoreTimeoutError(UnreachableError):
    pass


class UnsupportedError(MetastoreError):
    """The metastore is too old for the call (the Thrift method does not exist)."""


# Errors the metastore raises on purpose. After one of these the connection is
# still usable, so a tool may catch them for an optional lookup and carry on;
# transport errors, by contrast, leave the socket in an unknown state.
APPLICATION_ERRORS = (
    TApplicationException,
    MetaException,
    NoSuchObjectException,
    UnknownDBException,
    UnknownTableException,
    InvalidObjectException,
    InvalidOperationException,
    InvalidInputException,
    ConfigValSecurityException,
)


def qualify_db(name: str, catalog: str | None) -> str:
    """Prefix a database name (or pattern) with a catalog, the way Hive 3+ clients do.

    The metastore parses "@<catalog>#<db>" in every call that takes a database
    name, which is how the pre-catalog Thrift methods reach other catalogs.
    Without a catalog the name goes through unchanged, so Hive 2 metastores
    keep working.
    """
    if not catalog:
        return name
    return f"@{catalog}#{name}"


class Metastore:
    """Opens connections to the first reachable endpoint in the settings."""

    def __init__(self, settings: Settings):
        self.settings = settings

    def _open(
        self, endpoint: Endpoint
    ) -> tuple[TTransport.TTransportBase, ThriftHiveMetastore.Client]:
        sock = TSocket.TSocket(endpoint.host, endpoint.port)
        sock.setTimeout(self.settings.timeout * 1000)
        if self.settings.transport == "framed":
            transport = TTransport.TFramedTransport(sock)
        else:
            transport = TTransport.TBufferedTransport(sock)
        if self.settings.protocol == "compact":
            protocol = TCompactProtocol.TCompactProtocol(transport)
        else:
            protocol = TBinaryProtocol.TBinaryProtocol(transport)
        transport.open()
        return transport, ThriftHiveMetastore.Client(protocol)

    def _connect(self) -> tuple[Endpoint, TTransport.TTransportBase, ThriftHiveMetastore.Client]:
        errors = []
        for endpoint in self.settings.endpoints:
            try:
                transport, client = self._open(endpoint)
            except (TTransport.TTransportException, OSError) as exc:
                log.warning("Could not connect to metastore %s: %s", endpoint, _reason(exc))
                errors.append(f"{endpoint} ({_reason(exc)})")
                continue
            log.debug("Connected to metastore %s", endpoint)
            return endpoint, transport, client
        raise UnreachableError("Could not connect to the metastore at " + ", ".join(errors))

    @contextmanager
    def session(self) -> Iterator[ThriftHiveMetastore.Client]:
        """Yield a connected client; translate Thrift failures into MetastoreError."""
        endpoint, transport, client = self._connect()
        try:
            yield client
        except MetastoreError:
            raise
        except Exception as exc:
            raise translate(exc, endpoint, self.settings.timeout) from exc
        finally:
            try:
                transport.close()
            except Exception:  # closing a broken socket must not mask the real error
                pass


def translate(exc: Exception, endpoint: Endpoint, timeout: float) -> Exception:
    """Map a Thrift or socket exception onto a MetastoreError with a useful message."""
    if isinstance(exc, (NoSuchObjectException, UnknownDBException, UnknownTableException)):
        message = _message(exc)
        # Some metastores (Hive 3.1 for databases) send only the bare name.
        if "not found" not in message.lower() and "does not exist" not in message.lower():
            message = f"Not found: {message}" if message else "Not found"
        return NotFoundError(message)
    if isinstance(exc, TApplicationException):
        if exc.type == TApplicationException.UNKNOWN_METHOD:
            return UnsupportedError(
                f"The metastore at {endpoint} does not support this call ({exc.message}); "
                "it is probably older than Hive 3"
            )
        return MetastoreError(f"Metastore application error: {exc.message}")
    if isinstance(exc, (MetaException, InvalidObjectException, InvalidOperationException)):
        return MetastoreError(f"Metastore error: {_message(exc)}")
    if isinstance(exc, (InvalidInputException, ConfigValSecurityException)):
        return MetastoreError(f"Metastore rejected the request: {_message(exc)}")
    if isinstance(exc, socket.timeout) or (
        isinstance(exc, TTransport.TTransportException)
        and exc.type == TTransport.TTransportException.TIMED_OUT
    ):
        return MetastoreTimeoutError(
            f"The metastore at {endpoint} did not answer within {timeout:g}s (HMS_TIMEOUT)"
        )
    if isinstance(exc, (TTransport.TTransportException, OSError)):
        return UnreachableError(
            f"Lost the connection to the metastore at {endpoint}: {_reason(exc)}"
        )
    if isinstance(exc, TException):
        return MetastoreError(f"Metastore error: {_message(exc) or type(exc).__name__}")
    return exc


def _message(exc: BaseException) -> str:
    return str(getattr(exc, "message", None) or exc)


def _reason(exc: BaseException) -> str:
    if isinstance(exc, TTransport.TTransportException):
        inner = getattr(exc, "inner", None)
        if isinstance(inner, ConnectionRefusedError):
            return "connection refused"
        if (
            isinstance(inner, socket.timeout)
            or exc.type == TTransport.TTransportException.TIMED_OUT
        ):
            return "timed out"
        if exc.type == TTransport.TTransportException.END_OF_FILE:
            return "the server closed the connection"
        if inner is not None:
            return str(inner) or type(inner).__name__
    if isinstance(exc, ConnectionRefusedError):
        return "connection refused"
    if isinstance(exc, socket.timeout):
        return "timed out"
    return _message(exc) or type(exc).__name__
