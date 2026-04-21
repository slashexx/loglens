"""Unit tests for producer helpers (no live Kafka)."""

from __future__ import annotations

import importlib
import sys
import types
from pathlib import Path
from typing import Iterator
from unittest import mock

import pytest


# --- test-environment shim ---------------------------------------------------
# Make `producer.producer` importable without a real Kafka client installed.
# We register a minimal stub for `confluent_kafka` so importing the module
# works in CI and pre-commit without the binary wheel.

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

if "confluent_kafka" not in sys.modules:
    ck = types.ModuleType("confluent_kafka")

    class _StubProducer:  # pragma: no cover - replaced per-test via mock
        def __init__(self, *_a, **_kw) -> None: ...
        def produce(self, *_a, **_kw) -> None: ...
        def poll(self, *_a, **_kw) -> None: ...
        def flush(self, *_a, **_kw) -> int: return 0

    ck.Producer = _StubProducer  # type: ignore[attr-defined]
    sys.modules["confluent_kafka"] = ck

if "requests" not in sys.modules:
    # `requests` is only used by the WebHDFS source; tests never exercise it.
    req = types.ModuleType("requests")

    def _missing(*_a, **_kw):  # pragma: no cover
        raise RuntimeError("requests stub: not callable in unit tests")

    req.get = _missing  # type: ignore[attr-defined]
    sys.modules["requests"] = req

producer_module = importlib.import_module("producer.producer")


# --- IP extraction -----------------------------------------------------------

@pytest.mark.parametrize(
    "line,expected",
    [
        # CLF
        ('127.0.0.1 - - [10/Oct/2000:13:55:36 -0700] "GET / HTTP/1.0" 200 2326',
         "127.0.0.1"),
        # Combined (extra trailing quoted fields)
        ('10.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /a HTTP/1.1" 200 2 '
         '"-" "Mozilla/5.0"', "10.0.0.1"),
        # Hostname rather than IP (NASA dataset frequently has these)
        ('piweba3y.prodigy.com - - [01/Jul/1995:00:00:01 -0400] "GET / HTTP/1.0" 200 7',
         "piweba3y.prodigy.com"),
    ],
)
def test_extract_ip_happy_paths(line: str, expected: str) -> None:
    assert producer_module.extract_ip(line) == expected


@pytest.mark.parametrize("line", ["", "   ", "\n", "\t"])
def test_extract_ip_returns_none_for_blank(line: str) -> None:
    assert producer_module.extract_ip(line) is None


def test_extract_ip_malformed_returns_token_not_none() -> None:
    # A malformed-but-non-empty line still has *some* leading token. Our contract
    # says we return None only for blank input; garbage-in -> garbage-key is
    # acceptable upstream since Spark parsers handle malformed lines.
    assert producer_module.extract_ip("???not-a-log-line???") == "???not-a-log-line???"


# --- rate-limit timing -------------------------------------------------------

def test_rate_limiter_calls_sleep_with_expected_interval() -> None:
    limiter = producer_module.RateLimiter(rate=100.0)
    with mock.patch.object(producer_module.time, "sleep") as sleeper:
        limiter.wait()
        limiter.wait()
    assert sleeper.call_count == 2
    for call in sleeper.call_args_list:
        assert call.args[0] == pytest.approx(0.01, rel=1e-6)


def test_rate_limiter_disabled_when_rate_non_positive() -> None:
    limiter = producer_module.RateLimiter(rate=0.0)
    with mock.patch.object(producer_module.time, "sleep") as sleeper:
        limiter.wait()
    sleeper.assert_not_called()


def test_produce_stream_respects_max_events() -> None:
    def gen() -> Iterator[str]:
        for i in range(10):
            yield f"10.0.0.{i} - - [x] \"GET / HTTP/1.0\" 200 0"

    fake_producer = mock.MagicMock()
    limiter = producer_module.RateLimiter(rate=0.0)  # no sleep

    produced = producer_module.produce_stream(
        fake_producer, "raw-logs", gen(), limiter, max_events=3
    )
    assert produced == 3
    assert fake_producer.produce.call_count == 3
    # Message key must be bytes (the extracted IP)
    first_call_kwargs = fake_producer.produce.call_args_list[0].kwargs
    assert first_call_kwargs["key"] == b"10.0.0.0"


# --- burst synthetic line ----------------------------------------------------

def test_synthesize_burst_line_shape() -> None:
    line = producer_module.synthesize_burst_line("1.2.3.4", now_epoch=0)
    # Epoch 0 == 1970-01-01 00:00:00 UTC
    assert line.startswith("1.2.3.4 - - [01/Jan/1970:00:00:00 +0000] ")
    assert '"GET /admin HTTP/1.0" 404 0' in line
    # Parsers should be able to re-extract the IP from our own synthetic line.
    assert producer_module.extract_ip(line) == "1.2.3.4"
