"""Log line parser for Common and Combined Log Format.

Handles both CLF:
    ip - - [date] "method path proto" status bytes
and Combined:
    ip - - [date] "method path proto" status bytes "referer" "user_agent"

Exposes a pure-Python `parse_log_line` and a PySpark `make_parser_udf` wrapper.
"""

from __future__ import annotations

import re
from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql.udf import UserDefinedFunction

from spark.schemas import PARSED_EVENT_SCHEMA

# Strftime format matching e.g. `01/Jul/1995:00:00:01 -0400`.
_LOG_DATE_FORMAT = "%d/%b/%Y:%H:%M:%S %z"

# Single regex that covers CLF and Combined. The referer/user_agent tail is
# optional so one pattern handles both variants. Whitespace is strict between
# known positional fields, but we allow either `-` or a numeric size for bytes.
_LOG_LINE_RE = re.compile(
    r"""
    ^
    (?P<ip>\S+)                       # client IP / host
    \s+\S+\s+\S+\s+                   # ident, authuser (ignored)
    \[(?P<ts>[^\]]+)\]                # [date]
    \s+
    "(?P<method>[A-Z]+)               # request line start
     \s+(?P<endpoint>[^"\s]+)         # path — no spaces, no quotes
     (?:\s+(?P<protocol>[^"]+))?      # protocol (optional on malformed lines)
    "
    \s+
    (?P<status>\d{3})                 # 3-digit status
    \s+
    (?P<bytes>-|\d+)                  # bytes or `-`
    (?:                               # optional Combined suffix
        \s+"(?P<referer>[^"]*)"
        \s+"(?P<user_agent>[^"]*)"
    )?
    \s*$
    """,
    re.VERBOSE,
)


def parse_log_line(line: str) -> dict | None:
    """Parse a single CLF/Combined log line into a dict.

    Returns None for anything unparseable. Never raises on bad input — the
    streaming job filters on the resulting column being non-null.

    The returned dict matches `PARSED_EVENT_SCHEMA` field-for-field. Bytes of
    `-` are coerced to 0 per the contract. Timestamp is a timezone-aware
    `datetime`; Spark will convert it to a UTC-stored `TimestampType`.
    """
    if not line:
        return None

    try:
        match = _LOG_LINE_RE.match(line.rstrip("\n\r"))
    except (TypeError, ValueError):
        return None
    if match is None:
        return None

    raw_bytes = match.group("bytes")
    try:
        nbytes = 0 if raw_bytes == "-" else int(raw_bytes)
    except ValueError:
        return None

    try:
        ts = datetime.strptime(match.group("ts"), _LOG_DATE_FORMAT)
    except ValueError:
        return None

    try:
        status = int(match.group("status"))
    except ValueError:
        return None

    return {
        "ip": match.group("ip"),
        "timestamp": ts,
        "method": match.group("method"),
        "endpoint": match.group("endpoint"),
        "protocol": match.group("protocol"),
        "status": status,
        "bytes": nbytes,
        "user_agent": match.group("user_agent"),
        "referer": match.group("referer"),
        "raw": line,
    }


def _parser_udf_impl(line: str | None) -> dict | None:
    """UDF body — tolerant wrapper around `parse_log_line` for Spark."""
    if line is None:
        return None
    try:
        return parse_log_line(line)
    except Exception:  # pragma: no cover — defensive, UDFs must not raise
        return None


def make_parser_udf() -> UserDefinedFunction:
    """Return a PySpark UDF that parses a raw log line into a struct.

    Return type matches `PARSED_EVENT_SCHEMA` so `parser_udf(col)` yields a
    struct column that can be exploded via `.select('p.*')`.
    """
    return F.udf(_parser_udf_impl, returnType=PARSED_EVENT_SCHEMA)


# Re-export for convenience — tests can import the raw regex to verify it.
__all__ = ["parse_log_line", "make_parser_udf", "PARSED_EVENT_SCHEMA"]
