"""Connection handling and error translation, against real sockets where it matters."""

from __future__ import annotations

import socket
import threading

import pytest
from thrift.Thrift import TApplicationException
from thrift.transport.TTransport import TTransportException

from hive_metastore_mcp.client import (
    Metastore,
    MetastoreError,
    MetastoreTimeoutError,
    NotFoundError,
    UnreachableError,
    UnsupportedError,
    qualify_db,
    translate,
)
from hive_metastore_mcp.config import Endpoint, Settings
from hive_metastore_mcp.server import build_server
from hive_metastore_mcp.thrift_gen.hive_metastore.ttypes import (
    InvalidInputException,
    MetaException,
    NoSuchObjectException,
    UnknownDBException,
)

from conftest import err
from fakes import FakeClient, FakeMetastore

EP = Endpoint("hms", 9083)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class SilentServer:
    """Accepts connections and then never answers (or hangs up at once)."""

    def __init__(self, hang_up: bool = False):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(5)
        self.port = self.sock.getsockname()[1]
        self.hang_up = hang_up
        self.conns = []
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            if self.hang_up:
                conn.close()
            else:
                self.conns.append(conn)

    def close(self):
        for c in self.conns:
            c.close()
        self.sock.close()


def test_qualify_db():
    assert qualify_db("sales", None) == "sales"
    assert qualify_db("sales", "spark") == "@spark#sales"


@pytest.mark.parametrize(
    "exc, kind, text",
    [
        (NoSuchObjectException(message="t not found"), NotFoundError, "t not found"),
        (UnknownDBException(message="db does not exist"), NotFoundError, "db does not exist"),
        (
            NoSuchObjectException(message="mcp_live_missing"),
            NotFoundError,
            "Not found: mcp_live_missing",
        ),
        (MetaException(message="boom"), MetastoreError, "Metastore error: boom"),
        (InvalidInputException(message="bad"), MetastoreError, "rejected the request: bad"),
        (
            TApplicationException(TApplicationException.UNKNOWN_METHOD, "Invalid method name"),
            UnsupportedError,
            "older than Hive 3",
        ),
        (
            TApplicationException(TApplicationException.INTERNAL_ERROR, "oops"),
            MetastoreError,
            "oops",
        ),
        (
            TTransportException(TTransportException.TIMED_OUT, "timed out"),
            MetastoreTimeoutError,
            "within 5s",
        ),
        (TimeoutError("timed out"), MetastoreTimeoutError, "HMS_TIMEOUT"),
        (
            TTransportException(TTransportException.END_OF_FILE, "TSocket read 0 bytes"),
            UnreachableError,
            "closed the connection",
        ),
        (ConnectionResetError("reset"), UnreachableError, "Lost the connection"),
    ],
)
def test_translate(exc, kind, text):
    out = translate(exc, EP, 5)
    assert isinstance(out, kind)
    assert text in str(out)


def test_translate_leaves_programming_errors_alone():
    exc = KeyError("x")
    assert translate(exc, EP, 5) is exc


def test_connection_refused_is_reported_per_endpoint():
    a, b = free_port(), free_port()
    hms = Metastore(
        Settings.from_env({"HMS_URI": f"thrift://127.0.0.1:{a},thrift://127.0.0.1:{b}"})
    )
    with pytest.raises(UnreachableError) as info:
        with hms.session():
            pass
    message = str(info.value)
    assert f"127.0.0.1:{a} (connection refused)" in message
    assert f"127.0.0.1:{b} (connection refused)" in message


def test_failover_to_the_next_endpoint():
    server = SilentServer()
    try:
        dead = free_port()
        uris = f"thrift://127.0.0.1:{dead},thrift://127.0.0.1:{server.port}"
        hms = Metastore(Settings.from_env({"HMS_URI": uris, "HMS_TIMEOUT": "1"}))
        endpoint, transport, _ = hms._connect()
        transport.close()
        assert endpoint == Endpoint("127.0.0.1", server.port)
    finally:
        server.close()


def test_a_silent_metastore_times_out():
    server = SilentServer()
    try:
        settings = Settings.from_env(
            {"HMS_URI": f"thrift://127.0.0.1:{server.port}", "HMS_TIMEOUT": "0.3"}
        )
        with pytest.raises(MetastoreTimeoutError, match="did not answer within 0.3s"):
            with Metastore(settings).session() as c:
                c.get_all_databases()
    finally:
        server.close()


def test_a_metastore_that_hangs_up():
    server = SilentServer(hang_up=True)
    try:
        settings = Settings.from_env({"HMS_URI": f"thrift://127.0.0.1:{server.port}"})
        with pytest.raises(UnreachableError):
            with Metastore(settings).session() as c:
                c.get_all_databases()
    finally:
        server.close()


def test_tool_reports_connection_refused():
    settings = Settings.from_env({"HMS_URI": f"thrift://127.0.0.1:{free_port()}"})
    msg = err(build_server(settings), "list_databases")
    assert "Could not connect to the metastore" in msg and "connection refused" in msg


def test_tool_reports_timeout():
    server = SilentServer()
    try:
        settings = Settings.from_env(
            {"HMS_URI": f"thrift://127.0.0.1:{server.port}", "HMS_TIMEOUT": "0.3"}
        )
        assert "did not answer within 0.3s" in err(build_server(settings), "get_metastore_info")
    finally:
        server.close()


def test_tool_reports_old_metastore():
    fake = FakeClient()
    fake.fail_with["get_catalogs"] = TApplicationException(
        TApplicationException.UNKNOWN_METHOD, "Invalid method name: 'get_catalogs'"
    )
    server = build_server(Settings(), FakeMetastore(fake))
    assert "older than Hive 3" in err(server, "list_catalogs")


def test_framed_and_compact_settings_build_a_client():
    server = SilentServer()
    try:
        settings = Settings.from_env(
            {
                "HMS_URI": f"thrift://127.0.0.1:{server.port}",
                "HMS_TRANSPORT": "framed",
                "HMS_PROTOCOL": "compact",
            }
        )
        _, transport, client = Metastore(settings)._connect()
        assert type(transport).__name__ == "TFramedTransport"
        assert type(client._iprot).__name__ == "TCompactProtocol"
        transport.close()
    finally:
        server.close()
