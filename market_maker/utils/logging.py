"""
utils/logging.py — Non-blocking logging and latency metrics.

Hot path rules:
  - All logging goes through QueueHandler → background QueueListener
  - Never call print() or sync logging on the hot path
  - Latency metrics computed in a separate periodic task
"""
from __future__ import annotations

import asyncio
import logging
import logging.handlers
import statistics
import sys
import time
from typing import Optional


def setup_async_logging(level: str = "INFO", log_file: Optional[str] = None) -> None:
    """
    Configure root logger with QueueHandler + QueueListener for non-blocking logging.
    Must be called once at startup before any logger is used.
    """
    import queue

    log_queue = queue.Queue(-1)  # unbounded

    # Handlers that the listener will dispatch to
    handlers: list[logging.Handler] = []

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(logging.Formatter(
        "%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    ))
    handlers.append(console)

    if log_file:
        fh = logging.FileHandler(log_file)
        fh.setFormatter(logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        handlers.append(fh)

    # QueueListener runs in a background thread — drains the queue
    listener = logging.handlers.QueueListener(log_queue, *handlers, respect_handler_level=True)
    listener.start()

    # Root logger uses QueueHandler — all log calls are non-blocking
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    root.handlers.clear()
    root.addHandler(logging.handlers.QueueHandler(log_queue))

    # Store listener reference so it can be stopped at shutdown
    _listeners.append(listener)


_listeners: list[logging.handlers.QueueListener] = []


def shutdown_logging() -> None:
    for listener in _listeners:
        listener.stop()
    _listeners.clear()


class LatencyTracker:
    """
    Collects latency samples and reports percentiles periodically.
    Samples are added from the order manager; reporting runs as an async task.
    """

    def __init__(self, name: str = "critical_path") -> None:
        self.name = name
        self._cancel_samples: list[float] = []
        self._place_samples: list[float] = []
        self._logger = logging.getLogger(f"latency.{name}")

    def record_cancel(self, latency_s: float) -> None:
        self._cancel_samples.append(latency_s)

    def record_place(self, latency_s: float) -> None:
        self._place_samples.append(latency_s)

    def ingest(self, cancel_lats: list[float], place_lats: list[float]) -> None:
        """Bulk ingest from order manager."""
        self._cancel_samples.extend(cancel_lats)
        self._place_samples.extend(place_lats)

    def report_and_reset(self) -> dict:
        """Compute percentiles, log them, and reset accumulators."""
        result = {}
        for label, samples in [("cancel", self._cancel_samples),
                                ("place", self._place_samples)]:
            if not samples:
                result[label] = {"count": 0}
                continue

            ms_samples = [s * 1000 for s in samples]  # convert to ms
            p50 = statistics.median(ms_samples)
            p95 = _percentile(ms_samples, 0.95)
            p99 = _percentile(ms_samples, 0.99)

            result[label] = {
                "count": len(samples),
                "p50_ms": round(p50, 2),
                "p95_ms": round(p95, 2),
                "p99_ms": round(p99, 2),
            }

            self._logger.info(
                "%s %s: n=%d p50=%.2fms p95=%.2fms p99=%.2fms",
                self.name, label, len(samples), p50, p95, p99,
            )

        self._cancel_samples = []
        self._place_samples = []
        return result


def _percentile(data: list[float], pct: float) -> float:
    """Simple percentile without numpy dependency."""
    if not data:
        return 0.0
    sorted_data = sorted(data)
    idx = pct * (len(sorted_data) - 1)
    lower = int(idx)
    upper = min(lower + 1, len(sorted_data) - 1)
    frac = idx - lower
    return sorted_data[lower] * (1 - frac) + sorted_data[upper] * frac
