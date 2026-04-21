"""Kafka producer for loglens.

Reads raw log lines from a local file or HDFS (WebHDFS) and produces them to the
`raw-logs` Kafka topic with the source IP as message key. Rate-limited via a
token bucket; supports an optional "burst IP" synthetic traffic overlay.

See docs/CONTRACTS.md §1 and §10 for the wire contract.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import signal
import sys
import threading
import time
from dataclasses import dataclass
from typing import Iterable, Iterator, Optional

import requests
from confluent_kafka import Producer

LOG = logging.getLogger("producer")

# Matches the leading whitespace-delimited token of a CLF/combined access-log
# line — the remote host (typically an IPv4 or hostname). We do not validate
# the IP format here; downstream schema will coerce as needed.
_IP_RE = re.compile(r"^(\S+)")

# Default WebHDFS REST endpoints.
_WEBHDFS_LIST_OP = "LISTSTATUS"
_WEBHDFS_OPEN_OP = "OPEN"


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested)
# ---------------------------------------------------------------------------

def extract_ip(line: str) -> Optional[str]:
    """Return the leading host token from an access-log line, or None.

    Handles CLF and combined formats; returns None for blank/whitespace-only
    lines where no host token is present.
    """
    if not line:
        return None
    m = _IP_RE.match(line)
    if m is None:
        return None
    token = m.group(1)
    return token or None


def synthesize_burst_line(burst_ip: str, now_epoch: Optional[float] = None) -> str:
    """Build a synthetic combined-log line attributed to `burst_ip`.

    Used by the burst overlay thread to emit a suspicious-looking request
    (GET /admin -> 404) at high rate. Shape mirrors NASA/Apache CLF so
    downstream parsers accept it without special-casing.
    """
    ts = now_epoch if now_epoch is not None else time.time()
    # Format: `10/Oct/2000:13:55:36 +0000` — standard CLF date.
    formatted = time.strftime("%d/%b/%Y:%H:%M:%S +0000", time.gmtime(ts))
    return f'{burst_ip} - - [{formatted}] "GET /admin HTTP/1.0" 404 0'


# ---------------------------------------------------------------------------
# Rate limiter
# ---------------------------------------------------------------------------

@dataclass
class RateLimiter:
    """Simple sleep-based pacer at `rate` events/sec. rate<=0 disables it."""

    rate: float

    def wait(self) -> None:
        if self.rate <= 0:
            return
        # sleep(1/rate) is injected via module-level `time.sleep` so tests can
        # patch it.
        time.sleep(1.0 / self.rate)


# ---------------------------------------------------------------------------
# Source iteration
# ---------------------------------------------------------------------------

def iter_file(path: str) -> Iterator[str]:
    """Yield stripped non-empty lines from a local file."""
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            line = raw.rstrip("\r\n")
            if line:
                yield line


def iter_webhdfs(webhdfs_url: str, raw_path: str) -> Iterator[str]:
    """Yield lines from the first non-empty file under WebHDFS `raw_path`.

    Uses LISTSTATUS then OPEN. Raises RuntimeError if no non-empty file is
    found (caller logs and exits).
    """
    list_url = f"{webhdfs_url.rstrip('/')}/webhdfs/v1{raw_path}?op={_WEBHDFS_LIST_OP}"
    LOG.info("listing WebHDFS path: %s", list_url)
    resp = requests.get(list_url, timeout=30)
    resp.raise_for_status()
    entries = resp.json().get("FileStatuses", {}).get("FileStatus", [])
    target = next(
        (e for e in entries if e.get("type") == "FILE" and int(e.get("length", 0)) > 0),
        None,
    )
    if target is None:
        raise RuntimeError(f"no non-empty file found under WebHDFS path {raw_path}")

    name = target["pathSuffix"]
    open_url = (
        f"{webhdfs_url.rstrip('/')}/webhdfs/v1{raw_path.rstrip('/')}/{name}"
        f"?op={_WEBHDFS_OPEN_OP}"
    )
    LOG.info("opening WebHDFS file: %s", open_url)
    with requests.get(open_url, stream=True, timeout=60) as r:
        r.raise_for_status()
        for raw in r.iter_lines(decode_unicode=True):
            if raw:
                yield raw


def resolve_source(args: argparse.Namespace) -> Iterator[str]:
    """Select the source per brief precedence: --file > WebHDFS > fail."""
    if args.file:
        LOG.info("source: local file %s", args.file)
        return iter_file(args.file)

    webhdfs = os.environ.get("HDFS_WEBHDFS")
    raw_path = os.environ.get("HDFS_RAW_PATH", "/logs/raw")
    if webhdfs:
        LOG.info("source: WebHDFS %s%s", webhdfs, raw_path)
        return iter_webhdfs(webhdfs, raw_path)

    raise SystemExit(
        "no source: pass --file or set HDFS_WEBHDFS (and HDFS_RAW_PATH)."
    )


# ---------------------------------------------------------------------------
# Burst overlay
# ---------------------------------------------------------------------------

class BurstOverlay:
    """Daemon thread producing synthetic lines for a single IP at a fixed rate."""

    def __init__(
        self,
        producer: Producer,
        topic: str,
        burst_ip: str,
        burst_rate: float,
        stop_event: threading.Event,
    ) -> None:
        self._producer = producer
        self._topic = topic
        self._ip = burst_ip
        self._rate = burst_rate
        self._stop = stop_event
        self._thread = threading.Thread(
            target=self._run, name="burst-overlay", daemon=True
        )
        self.produced = 0

    def start(self) -> None:
        if self._rate <= 0:
            LOG.info("burst overlay disabled (rate<=0)")
            return
        LOG.info("burst overlay: ip=%s rate=%.1f/s", self._ip, self._rate)
        self._thread.start()

    def _run(self) -> None:
        sleep_s = 1.0 / self._rate
        while not self._stop.is_set():
            line = synthesize_burst_line(self._ip)
            try:
                self._producer.produce(
                    self._topic, key=self._ip.encode("utf-8"), value=line.encode("utf-8")
                )
                self.produced += 1
                # Poll with 0 to service delivery callbacks without blocking.
                self._producer.poll(0)
            except BufferError:
                # Local queue full — back off briefly.
                self._producer.poll(0.1)
            time.sleep(sleep_s)


# ---------------------------------------------------------------------------
# Main produce loop
# ---------------------------------------------------------------------------

def produce_stream(
    producer: Producer,
    topic: str,
    source: Iterable[str],
    limiter: RateLimiter,
    max_events: Optional[int] = None,
    poll_every: int = 500,
) -> int:
    """Produce every line from `source` to `topic`, keyed by extracted IP.

    Returns the number of messages enqueued.
    """
    count = 0
    for line in source:
        if max_events is not None and count >= max_events:
            break
        ip = extract_ip(line) or "unknown"
        try:
            producer.produce(topic, key=ip.encode("utf-8"), value=line.encode("utf-8"))
        except BufferError:
            producer.poll(0.2)
            producer.produce(topic, key=ip.encode("utf-8"), value=line.encode("utf-8"))
        count += 1
        if count % poll_every == 0:
            producer.poll(0)
        if count % 10_000 == 0:
            LOG.info("progress: %d events produced", count)
        limiter.wait()
    return count


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="loglens Kafka producer")
    p.add_argument("--file", help="local log file; overrides WebHDFS source")
    p.add_argument("--max", type=int, default=None, help="stop after N events")
    p.add_argument("--burst-ip", default=None, help="synthetic-traffic source IP")
    p.add_argument(
        "--burst-rate",
        type=float,
        default=10.0,
        help="synthetic events/sec when --burst-ip set (default 10)",
    )
    return p.parse_args(argv)


def _configure_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def main(argv: Optional[list[str]] = None) -> int:
    _configure_logging()
    args = _parse_args(argv)

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.environ.get("KAFKA_TOPIC", "raw-logs")
    rate = float(os.environ.get("RATE_EVENTS_PER_SEC", "200"))

    # Startup banner — single allowed print-like log at INFO level.
    LOG.info(
        "loglens-producer starting: bootstrap=%s topic=%s rate=%.1f/s max=%s burst_ip=%s",
        bootstrap, topic, rate, args.max, args.burst_ip,
    )

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "client.id": "loglens-producer",
            "linger.ms": 10,
            "compression.type": "lz4",
            "enable.idempotence": False,
        }
    )

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame) -> None:  # type: ignore[no-untyped-def]
        LOG.info("signal %d received — draining", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    burst: Optional[BurstOverlay] = None
    if args.burst_ip:
        burst = BurstOverlay(producer, topic, args.burst_ip, args.burst_rate, stop_event)
        burst.start()

    try:
        source = resolve_source(args)
        limiter = RateLimiter(rate=rate)
        produced = produce_stream(
            producer, topic, source, limiter, max_events=args.max
        )
    except Exception as exc:
        LOG.exception("fatal: %s", exc)
        stop_event.set()
        producer.flush(10)
        return 1
    finally:
        stop_event.set()

    remaining = producer.flush(30)
    burst_count = burst.produced if burst else 0
    LOG.info(
        "done: produced=%d burst=%d unflushed=%d",
        produced, burst_count, remaining,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
