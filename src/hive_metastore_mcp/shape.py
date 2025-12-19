"""Turn Thrift structs into bounded, JSON-friendly dicts."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from decimal import Decimal
from fnmatch import fnmatchcase
from urllib.parse import urlsplit

MAX_TEXT = 4000
MAX_PARAM_VALUE = 1000
MAX_PARAMS = 200

# Parameters that carry basic statistics, as written by Hive and Impala.
STAT_PARAMS = ("numFiles", "numRows", "totalSize", "rawDataSize", "numFilesErasureCoded")
# Spark keeps its own copy of table statistics.
SPARK_STAT_PARAMS = ("spark.sql.statistics.numRows", "spark.sql.statistics.totalSize")


def iso(epoch_seconds: int | None) -> str | None:
    """Metastore timestamps are seconds since the epoch; 0 means unset."""
    if not epoch_seconds or epoch_seconds <= 0:
        return None
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def clip(text: str | None, limit: int = MAX_TEXT) -> str | None:
    if text is None or len(text) <= limit:
        return text
    return text[:limit] + f"... [{len(text) - limit} more characters]"


def clip_params(
    params: dict[str, str] | None, max_keys: int = MAX_PARAMS, max_value: int = MAX_PARAM_VALUE
) -> tuple[dict[str, str], bool]:
    """Sorted parameters with long values shortened. Returns (params, truncated)."""
    items = sorted((params or {}).items())
    truncated = len(items) > max_keys
    out = {}
    for key, value in items[:max_keys]:
        clipped = clip(value, max_value)
        truncated = truncated or clipped != value
        out[key] = clipped
    return out, truncated


def to_int(value: str | None) -> int | None:
    try:
        return int(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def basic_stats(params: dict[str, str] | None) -> dict[str, int]:
    params = params or {}
    stats = {}
    for key in STAT_PARAMS + SPARK_STAT_PARAMS:
        value = to_int(params.get(key))
        if value is not None:
            stats[key] = value
    return stats


def stats_accuracy(params: dict[str, str] | None) -> dict | None:
    """Parse COLUMN_STATS_ACCURATE, e.g. {"BASIC_STATS":"true","COLUMN_STATS":{"id":"true"}}."""
    raw = (params or {}).get("COLUMN_STATS_ACCURATE")
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = raw
    if isinstance(parsed, dict):
        return parsed
    # Hive 1.x wrote a bare "true".
    return {"BASIC_STATS": str(parsed).strip().lower()}


def field(f) -> dict:
    out = {"name": f.name, "type": f.type}
    if f.comment:
        out["comment"] = clip(f.comment, 500)
    return out


def storage(sd) -> dict:
    if sd is None:
        return {}
    serde = sd.serdeInfo
    out = {
        "location": sd.location,
        "input_format": sd.inputFormat,
        "output_format": sd.outputFormat,
        "serde": getattr(serde, "serializationLib", None),
        "compressed": sd.compressed,
    }
    serde_params, truncated = clip_params(getattr(serde, "parameters", None), 50, 500)
    if serde_params:
        out["serde_parameters"] = serde_params
    if truncated:
        out["serde_parameters_truncated"] = True
    if sd.numBuckets and sd.numBuckets > 0:
        out["num_buckets"] = sd.numBuckets
        out["bucket_columns"] = list(sd.bucketCols or [])
    if sd.sortCols:
        out["sort_columns"] = [
            {"column": o.col, "order": "ASC" if o.order == 1 else "DESC"} for o in sd.sortCols
        ]
    if sd.storedAsSubDirectories:
        out["stored_as_subdirectories"] = True
    return out


def escape_path_name(value: str) -> str:
    """Hive's FileUtils.escapePathName, used to build partition names."""
    if value is None or value == "":
        return "__HIVE_DEFAULT_PARTITION__"
    out = []
    for ch in value:
        if ord(ch) < 0x20 or ch in "\"#%'*/:=?\\\x7f{[]^":
            out.append(f"%{ord(ch):02X}")
        else:
            out.append(ch)
    return "".join(out)


def partition_name(keys, values) -> str:
    return "/".join(
        f"{escape_path_name(k.name)}={escape_path_name(v)}"
        for k, v in zip(keys, values, strict=False)
    )


def location_parts(uri: str | None) -> dict | None:
    if not uri:
        return None
    parts = urlsplit(uri)
    return {
        "uri": uri,
        "scheme": parts.scheme or None,
        "authority": parts.netloc or None,
        "path": parts.path,
    }


_S3_SCHEMES = {"s3a": "s3", "s3n": "s3"}


def normalise_location(uri: str | None) -> str | None:
    """Comparable form of a location: s3a/s3n folded into s3, no trailing slash."""
    if not uri:
        return None
    parts = urlsplit(uri)
    scheme = _S3_SCHEMES.get(parts.scheme, parts.scheme)
    path = parts.path.rstrip("/") or "/"
    if scheme == "file" and not parts.netloc:
        return f"file:{path}"
    return f"{scheme}://{parts.netloc}{path}"


def is_under(child: str | None, parent: str | None) -> bool:
    c, p = normalise_location(child), normalise_location(parent)
    if not c or not p:
        return False
    return c == p or c.startswith(p.rstrip("/") + "/")


def compile_pattern(pattern: str | None):
    """A Hive metastore pattern ("*" wildcards, "|" alternatives) as a case-insensitive matcher."""
    if not pattern or pattern == "*":
        return lambda name: True
    alternatives = [p.strip().lower() for p in pattern.split("|") if p.strip()]
    return lambda name: any(fnmatchcase(name.lower(), alt) for alt in alternatives)


def contains_pattern(text: str) -> str:
    """Turn a plain search word into a substring pattern; leave real patterns alone."""
    if any(ch in text for ch in "*|"):
        return text
    return f"*{text}*"


def _decimal(value) -> str | None:
    if value is None or value.unscaled is None:
        return None
    unscaled = int.from_bytes(value.unscaled, "big", signed=True)
    return str(Decimal(unscaled).scaleb(-(value.scale or 0)))


def _date(value) -> str | None:
    if value is None or value.daysSinceEpoch is None:
        return None
    return datetime.fromtimestamp(value.daysSinceEpoch * 86400, tz=timezone.utc).date().isoformat()


def _timestamp(value) -> str | None:
    if value is None or value.secondsSinceEpoch is None:
        return None
    return iso(value.secondsSinceEpoch)


def column_stats(obj) -> dict:
    """One ColumnStatisticsObj as a flat dict (bit vectors and histograms left out)."""
    out: dict[str, object] = {"column": obj.colName, "type": obj.colType}
    data = obj.statsData
    if data is None:
        return out
    for kind in (
        "booleanStats",
        "longStats",
        "doubleStats",
        "stringStats",
        "binaryStats",
        "decimalStats",
        "dateStats",
        "timestampStats",
    ):
        stats = getattr(data, kind, None)
        if stats is None:
            continue
        out["stats_type"] = kind.removesuffix("Stats")
        for name in ("numNulls", "numDVs", "numTrues", "numFalses", "maxColLen", "avgColLen"):
            value = getattr(stats, name, None)
            if value is not None:
                out[_snake(name)] = value
        low, high = getattr(stats, "lowValue", None), getattr(stats, "highValue", None)
        if kind == "decimalStats":
            low, high = _decimal(low), _decimal(high)
        elif kind == "dateStats":
            low, high = _date(low), _date(high)
        elif kind == "timestampStats":
            low, high = _timestamp(low), _timestamp(high)
        if low is not None:
            out["low_value"] = low
        if high is not None:
            out["high_value"] = high
        break
    return out


def _snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


_IDENT = r"`(?:[^`]|``)+`"
_TABLE_REF = re.compile(rf"\s*({_IDENT})\s*\.\s*({_IDENT})(?!\s*\.)")
_AFTER_FROM = re.compile(r"(?i)\b(?:from|join)\b")
_NEXT_IN_LIST = re.compile(rf"(?i)\s*(?:(?:as\s+)?{_IDENT})?\s*,")


def view_references(expanded_text: str | None) -> list[str]:
    """Tables a view reads, from the `db`.`table` names Hive writes into its expanded text.

    Hive expands a view to fully qualified, back-quoted names, so each FROM or
    JOIN is followed by `db`.`table`, and a comma join continues the list.
    Column references (`table`.`column`) never follow FROM or JOIN.
    """
    if not expanded_text:
        return []
    refs: list[str] = []
    for keyword in _AFTER_FROM.finditer(expanded_text):
        pos = keyword.end()
        while match := _TABLE_REF.match(expanded_text, pos):
            ref = f"{match.group(1)[1:-1]}.{match.group(2)[1:-1]}"
            if ref not in refs:
                refs.append(ref)
            more = _NEXT_IN_LIST.match(expanded_text, match.end())
            if not more:
                break
            pos = more.end()
    return refs
