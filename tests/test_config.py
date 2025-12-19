import pytest

from hive_metastore_mcp.config import ConfigError, Endpoint, Settings, parse_uris


def test_parse_single_and_multiple_uris():
    assert parse_uris("thrift://hms:9083") == (Endpoint("hms", 9083),)
    assert parse_uris(" thrift://a:1 , b:2,thrift://c ") == (
        Endpoint("a", 1),
        Endpoint("b", 2),
        Endpoint("c", 9083),
    )


def test_ipv6_endpoint_is_bracketed():
    (endpoint,) = parse_uris("thrift://[::1]:9083")
    assert str(endpoint) == "[::1]:9083"


@pytest.mark.parametrize(
    "value, message",
    [
        ("http://hms:9083", "thrift://"),
        ("thrift://user:secret@hms:9083", "credentials"),
        ("thrift://hms:notaport", "invalid port"),
        (" , ", "empty"),
    ],
)
def test_bad_uris(value, message):
    with pytest.raises(ConfigError, match=message) as info:
        parse_uris(value)
    assert "secret" not in str(info.value)


def test_from_env_defaults():
    s = Settings.from_env({})
    assert s.endpoints == (Endpoint("localhost", 9083),)
    assert (s.timeout, s.transport, s.protocol, s.max_results) == (30.0, "buffered", "binary", 1000)


def test_from_env_values_and_overrides():
    env = {
        "HMS_URI": "thrift://a:1",
        "HMS_TIMEOUT": "2.5",
        "HMS_TRANSPORT": "FRAMED",
        "HMS_PROTOCOL": "compact",
        "HMS_CATALOG": "spark",
        "HMS_MAX_RESULTS": "10",
        "HMS_MAX_PARTITION_NAMES": "50",
    }
    s = Settings.from_env(env)
    assert s.timeout == 2.5 and s.transport == "framed" and s.protocol == "compact"
    assert s.default_catalog == "spark" and s.max_results == 10 and s.max_partition_names == 50
    s = Settings.from_env(env, endpoints="thrift://b:2", timeout=None)
    assert s.endpoints == (Endpoint("b", 2),) and s.timeout == 2.5


@pytest.mark.parametrize(
    "env",
    [
        {"HMS_TIMEOUT": "soon"},
        {"HMS_TIMEOUT": "0"},
        {"HMS_TRANSPORT": "http"},
        {"HMS_PROTOCOL": "json"},
        {"HMS_MAX_RESULTS": "-1"},
    ],
)
def test_from_env_rejects_bad_values(env):
    with pytest.raises(ConfigError):
        Settings.from_env(env)


def test_describe_is_credential_free():
    d = Settings.from_env({"HMS_URI": "thrift://a:1,thrift://b:2"}).describe()
    assert d["uris"] == ["thrift://a:1", "thrift://b:2"]
