"""
utils/logging.py — Non-blocking logging and latency metrics.

Hot path rules:
  - All logging goes through QueueHandler → background QueueListener
  - Never call print() or sync logging on the hot path
  - Latency metrics computed in a separate periodic task
"""
from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
import logging
import logging.handlers
import math
import statistics
import sys
import threading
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


@dataclass(frozen=True)
class CancelToBBOEvent:
    token_id: str
    moved_side: str
    cancel_ts_ns: int
    bbo_ts_ns: int
    delta_ns: int
    old_best_bid: float
    old_best_ask: float
    new_best_bid: float
    new_best_ask: float


class CancelToBBODebugTracker:
    """
    Debug-only tracker for measuring local elapsed time between:
      1. cancel signal emission from the decision loop
      2. next Polymarket best bid / best ask move for the same token

    Thread-safe: cancel signals originate on the main asyncio loop, while
    orderbook moves are detected on the Polymarket WS thread.
    """

    def __init__(
        self,
        name: str = "cancel_to_bbo",
        verbose_events: bool = False,
        max_samples: int = 2000,
    ) -> None:
        self.name = name
        self._verbose_events = verbose_events
        self._logger = logging.getLogger(f"latency.{name}")
        self._lock = threading.Lock()
        self._pending_cancel_by_token: dict[str, int] = {}
        self._matched_events: deque[CancelToBBOEvent] = deque(maxlen=max_samples)
        self._overwritten_signals = 0
        self._unmatched_bbo_moves = 0

    def record_cancel_signal(self, token_id: str, ts_ns: Optional[int] = None) -> None:
        if not token_id:
            return
        if ts_ns is None:
            ts_ns = time.monotonic_ns()

        with self._lock:
            if token_id in self._pending_cancel_by_token:
                self._overwritten_signals += 1
            self._pending_cancel_by_token[token_id] = ts_ns

    def record_bbo_move(
        self,
        token_id: str,
        old_best_bid: float,
        old_best_ask: float,
        new_best_bid: float,
        new_best_ask: float,
        ts_ns: Optional[int] = None,
    ) -> None:
        moved_side = _bbo_moved_side(
            old_best_bid, old_best_ask, new_best_bid, new_best_ask
        )
        if not token_id or moved_side is None:
            return

        if ts_ns is None:
            ts_ns = time.monotonic_ns()

        with self._lock:
            cancel_ts_ns = self._pending_cancel_by_token.pop(token_id, None)
            if cancel_ts_ns is None:
                self._unmatched_bbo_moves += 1
                return

            event = CancelToBBOEvent(
                token_id=token_id,
                moved_side=moved_side,
                cancel_ts_ns=cancel_ts_ns,
                bbo_ts_ns=ts_ns,
                delta_ns=ts_ns - cancel_ts_ns,
                old_best_bid=old_best_bid,
                old_best_ask=old_best_ask,
                new_best_bid=new_best_bid,
                new_best_ask=new_best_ask,
            )
            self._matched_events.append(event)

        if self._verbose_events:
            self._logger.debug(
                "cancel_to_bbo token=%.8s... side=%s delta_us=%.1f "
                "bid=%s->%s ask=%s->%s",
                token_id,
                moved_side,
                event.delta_ns / 1000.0,
                _fmt_price(old_best_bid),
                _fmt_price(new_best_bid),
                _fmt_price(old_best_ask),
                _fmt_price(new_best_ask),
            )

    def report_and_reset(self) -> dict:
        with self._lock:
            events = list(self._matched_events)
            self._matched_events.clear()
            pending = len(self._pending_cancel_by_token)
            overwritten = self._overwritten_signals
            unmatched = self._unmatched_bbo_moves
            self._overwritten_signals = 0
            self._unmatched_bbo_moves = 0

        if not events:
            self._logger.info(
                "%s: n=0 pending=%d overwritten=%d unmatched_bbo_moves=%d",
                self.name,
                pending,
                overwritten,
                unmatched,
            )
            return {
                "count": 0,
                "pending": pending,
                "overwritten": overwritten,
                "unmatched_bbo_moves": unmatched,
            }

        delta_us = [event.delta_ns / 1000.0 for event in events]
        p50_us = statistics.median(delta_us)
        p95_us = _percentile(delta_us, 0.95)
        p99_us = _percentile(delta_us, 0.99)

        result = {
            "count": len(events),
            "min_us": round(min(delta_us), 2),
            "p50_us": round(p50_us, 2),
            "p95_us": round(p95_us, 2),
            "p99_us": round(p99_us, 2),
            "max_us": round(max(delta_us), 2),
            "pending": pending,
            "overwritten": overwritten,
            "unmatched_bbo_moves": unmatched,
        }

        self._logger.info(
            "%s: n=%d min=%.2fus p50=%.2fus p95=%.2fus p99=%.2fus max=%.2fus "
            "pending=%d overwritten=%d unmatched_bbo_moves=%d",
            self.name,
            len(events),
            min(delta_us),
            p50_us,
            p95_us,
            p99_us,
            max(delta_us),
            pending,
            overwritten,
            unmatched,
        )
        return result


def _bbo_moved_side(
    old_best_bid: float,
    old_best_ask: float,
    new_best_bid: float,
    new_best_ask: float,
) -> Optional[str]:
    if math.isnan(old_best_bid) and math.isnan(old_best_ask):
        return None
    bid_changed = _price_changed(old_best_bid, new_best_bid)
    ask_changed = _price_changed(old_best_ask, new_best_ask)
    if bid_changed and ask_changed:
        return "both"
    if bid_changed:
        return "bid"
    if ask_changed:
        return "ask"
    return None


def _price_changed(old: float, new: float) -> bool:
    if math.isnan(old) and math.isnan(new):
        return False
    if math.isnan(old) != math.isnan(new):
        return True
    return old != new


def _fmt_price(value: float) -> str:
    if math.isnan(value):
        return "nan"
    return f"{value:.4f}"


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
