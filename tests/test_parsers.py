"""Unit tests for `spark.parsers.parse_log_line` and the parser UDF.

Tests cover both pure-Python parsing (fast) and the UDF path through a local
SparkSession (`local[2]`). UDF tests are skipped if PySpark/Java aren't
available so local iteration doesn't require a JVM.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from spark.parsers import parse_log_line


# ---------------------------------------------------------------------------
# Sample log lines
# ---------------------------------------------------------------------------

CLF_LINE = (
    '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] '
    '"GET /history/apollo/ HTTP/1.0" 200 6245'
)

COMBINED_LINE = (
    '203.0.113.7 - - [15/Aug/1995:13:45:07 -0400] '
    '"POST /cgi-bin/login HTTP/1.0" 302 0 '
    '"http://nasa.example/login" "Mozilla/2.0 (X11; SunOS)"'
)

BYTES_DASH_LINE = (
    'unicomp6.unicomp.net - - [01/Jul/1995:00:00:06 -0400] '
    '"GET /shuttle/countdown/ HTTP/1.0" 200 -'
)

MALFORMED_LINES: list[str] = [
    "",
    "not a log line at all",
    "199.72.81.55 - - noopeningbracket",
    '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET"',
    '199.72.81.55 - - [not a date] "GET / HTTP/1.0" 200 10',
    '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET / HTTP/1.0" abc 10',
]


# ---------------------------------------------------------------------------
# Pure-python cases
# ---------------------------------------------------------------------------


class TestParseLogLine:
    def test_clf_line_all_fields(self) -> None:
        row = parse_log_line(CLF_LINE)
        assert row is not None
        assert row["ip"] == "199.72.81.55"
        assert row["method"] == "GET"
        assert row["endpoint"] == "/history/apollo/"
        assert row["protocol"] == "HTTP/1.0"
        assert row["status"] == 200
        assert row["bytes"] == 6245
        assert row["user_agent"] is None
        assert row["referer"] is None
        assert row["raw"] == CLF_LINE

    def test_combined_line_populates_referer_and_user_agent(self) -> None:
        row = parse_log_line(COMBINED_LINE)
        assert row is not None
        assert row["ip"] == "203.0.113.7"
        assert row["method"] == "POST"
        assert row["endpoint"] == "/cgi-bin/login"
        assert row["status"] == 302
        assert row["bytes"] == 0
        assert row["referer"] == "http://nasa.example/login"
        assert row["user_agent"] == "Mozilla/2.0 (X11; SunOS)"

    def test_bytes_dash_becomes_zero(self) -> None:
        row = parse_log_line(BYTES_DASH_LINE)
        assert row is not None
        assert row["bytes"] == 0
        assert row["status"] == 200
        assert row["endpoint"] == "/shuttle/countdown/"

    def test_timestamp_parsed_as_correct_utc_instant(self) -> None:
        row = parse_log_line(CLF_LINE)
        assert row is not None
        ts = row["timestamp"]
        assert isinstance(ts, datetime)
        # 00:00:01 -0400 == 04:00:01 UTC on the same date.
        assert ts.utcoffset() is not None
        expected_utc = datetime(1995, 7, 1, 4, 0, 1, tzinfo=timezone.utc)
        assert ts.astimezone(timezone.utc) == expected_utc

    @pytest.mark.parametrize("line", MALFORMED_LINES)
    def test_malformed_returns_none(self, line: str) -> None:
        assert parse_log_line(line) is None

    def test_none_input_returns_none(self) -> None:
        # Type-checker would flag this, but defensiveness matters for UDFs.
        assert parse_log_line(None) is None  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Spark UDF path
# ---------------------------------------------------------------------------

pyspark = pytest.importorskip(
    "pyspark", reason="PySpark not installed; skipping UDF tests."
)


@pytest.fixture(scope="module")
def spark():  # type: ignore[no-untyped-def]
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("loglens-tests-parsers")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


class TestParserUdf:
    def test_udf_parses_clf_and_combined(self, spark) -> None:  # type: ignore[no-untyped-def]
        from pyspark.sql import functions as F

        from spark.parsers import make_parser_udf

        df = spark.createDataFrame(
            [(CLF_LINE,), (COMBINED_LINE,), ("garbage",)],
            ["line"],
        )
        parser_udf = make_parser_udf()
        parsed = (
            df.withColumn("p", parser_udf(F.col("line")))
            .filter(F.col("p").isNotNull())
            .select("p.*")
        )
        rows = {r["ip"]: r for r in parsed.collect()}
        assert set(rows) == {"199.72.81.55", "203.0.113.7"}
        assert rows["199.72.81.55"]["method"] == "GET"
        assert rows["203.0.113.7"]["user_agent"].startswith("Mozilla/2.0")
        assert rows["203.0.113.7"]["bytes"] == 0
