"""
benchmarks/bench_latency.py — Latency benchmark for the critical path.

Drives synthetic fair-value updates through the decision logic
(quoter + order dispatch) and measures in-process latency:
  - fv_update → cancel_dispatched
  - fv_update → place_dispatched

Excludes network latency — measures only in-memory computation + queue dispatch.

Usage:
    python -m benchmarks.bench_latency [--iterations 10000]
"""
from __future__ import annotations

import asyncio
import math
import statistics
import time
import argparse
import sys
import os

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from market_maker.strategy.quoter import Quoter, DesiredQuote
from market_maker.config.loader import StrategyConfig, SignalConfig
from market_maker.execution.order_manager import OrderManager
from market_maker.utils.logging import _percentile


class FakeClob:
    async def create_and_post_limit_order(self, **kw):
        return {"id": "bench"}
    async def cancel_order(self, oid):
        return {}
    async def cancel_orders(self, oids):
        return {}


def bench_quoter(iterations: int) -> dict:
    """Benchmark pure quote computation (no async, no I/O)."""
    quoter = Quoter(
        strategy_config=StrategyConfig(base_spread=0.01, order_size=5.0),
        signal_configs=[SignalConfig(type="constant_spread")],
    )

    latencies = []

    for i in range(iterations):
        fv = 0.30 + (i % 400) * 0.001  # sweep 0.30 → 0.70
        t0 = time.monotonic()

        decision = quoter.compute_quotes(
            fair_value=fv,
            sigma=0.5,
            spot=50000.0,
            seconds_to_expiry=300,
            yes_token_id="YES_TOKEN",
            no_token_id="NO_TOKEN",
            tick_size=0.01,
        )

        elapsed = time.monotonic() - t0
        latencies.append(elapsed)

    ms = [l * 1_000_000 for l in latencies]  # microseconds
    return {
        "name": "quoter_compute",
        "iterations": iterations,
        "p50_us": round(_percentile(ms, 0.50), 2),
        "p95_us": round(_percentile(ms, 0.95), 2),
        "p99_us": round(_percentile(ms, 0.99), 2),
        "max_us": round(max(ms), 2),
    }


def bench_dispatch(iterations: int) -> dict:
    """Benchmark cancel dispatch + order dispatch (queue put, no network)."""
    mgr = OrderManager(clob=FakeClob(), dry_run=True)

    cancel_latencies = []
    place_latencies = []

    for i in range(iterations):
        fv_ts = time.monotonic()

        # Dispatch cancel
        mgr.dispatch_cancels(["order1", "order2"], fv_ts)
        cancel_done = time.monotonic()
        cancel_latencies.append(cancel_done - fv_ts)

        # Dispatch place
        quotes = [
            DesiredQuote(token_id="YES", side="BUY", price=0.49, size=5.0),
            DesiredQuote(token_id="NO", side="BUY", price=0.49, size=5.0),
        ]
        mgr.dispatch_orders(quotes, "0.01", False, fv_ts)
        place_done = time.monotonic()
        place_latencies.append(place_done - fv_ts)

        # Drain queues to prevent full
        while not mgr._cancel_queue.empty():
            try:
                mgr._cancel_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        while not mgr._place_queue.empty():
            try:
                mgr._place_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

    cancel_us = [l * 1_000_000 for l in cancel_latencies]
    place_us = [l * 1_000_000 for l in place_latencies]

    return {
        "cancel_dispatch": {
            "iterations": iterations,
            "p50_us": round(_percentile(cancel_us, 0.50), 2),
            "p95_us": round(_percentile(cancel_us, 0.95), 2),
            "p99_us": round(_percentile(cancel_us, 0.99), 2),
            "max_us": round(max(cancel_us), 2),
        },
        "place_dispatch": {
            "iterations": iterations,
            "p50_us": round(_percentile(place_us, 0.50), 2),
            "p95_us": round(_percentile(place_us, 0.95), 2),
            "p99_us": round(_percentile(place_us, 0.99), 2),
            "max_us": round(max(place_us), 2),
        },
    }


def bench_full_decision(iterations: int) -> dict:
    """
    Benchmark full decision path: fv_update → quoter → cancel dispatch → place dispatch.
    This is the complete in-process critical path excluding network.
    """
    quoter = Quoter(
        strategy_config=StrategyConfig(base_spread=0.01, order_size=5.0),
        signal_configs=[SignalConfig(type="constant_spread")],
    )
    mgr = OrderManager(clob=FakeClob(), dry_run=True)

    latencies = []

    for i in range(iterations):
        fv = 0.30 + (i % 400) * 0.001
        fv_ts = time.monotonic()

        # Step 1: Cancel dispatch
        mgr.dispatch_cancels(["order1", "order2"], fv_ts)

        # Step 2: Compute quotes
        decision = quoter.compute_quotes(
            fair_value=fv,
            sigma=0.5,
            spot=50000.0,
            seconds_to_expiry=300,
            yes_token_id="YES_TOKEN",
            no_token_id="NO_TOKEN",
            tick_size=0.01,
        )

        # Step 3: Place dispatch
        if decision.quotes:
            mgr.dispatch_orders(decision.quotes, "0.01", False, fv_ts)

        elapsed = time.monotonic() - fv_ts
        latencies.append(elapsed)

        # Drain queues
        while not mgr._cancel_queue.empty():
            try:
                mgr._cancel_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        while not mgr._place_queue.empty():
            try:
                mgr._place_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

    us = [l * 1_000_000 for l in latencies]
    ms = [l * 1000 for l in latencies]

    return {
        "name": "full_decision_path",
        "iterations": iterations,
        "p50_us": round(_percentile(us, 0.50), 2),
        "p95_us": round(_percentile(us, 0.95), 2),
        "p99_us": round(_percentile(us, 0.99), 2),
        "p99_ms": round(_percentile(ms, 0.99), 4),
        "max_us": round(max(us), 2),
    }


def main():
    parser = argparse.ArgumentParser(description="Latency benchmark")
    parser.add_argument("--iterations", "-n", type=int, default=10000)
    args = parser.parse_args()
    n = args.iterations

    print(f"Running benchmarks with {n} iterations...\n")

    # Warmup
    bench_quoter(100)
    bench_dispatch(100)

    # Quoter
    result = bench_quoter(n)
    print(f"Quoter compute:")
    print(f"  p50={result['p50_us']:.1f}µs  p95={result['p95_us']:.1f}µs  "
          f"p99={result['p99_us']:.1f}µs  max={result['max_us']:.1f}µs")

    # Dispatch
    result = bench_dispatch(n)
    for label in ("cancel_dispatch", "place_dispatch"):
        r = result[label]
        print(f"\n{label}:")
        print(f"  p50={r['p50_us']:.1f}µs  p95={r['p95_us']:.1f}µs  "
              f"p99={r['p99_us']:.1f}µs  max={r['max_us']:.1f}µs")

    # Full path
    result = bench_full_decision(n)
    print(f"\nFull decision path (fv_update → cancel_dispatched → place_dispatched):")
    print(f"  p50={result['p50_us']:.1f}µs  p95={result['p95_us']:.1f}µs  "
          f"p99={result['p99_us']:.1f}µs (p99={result['p99_ms']:.4f}ms)  "
          f"max={result['max_us']:.1f}µs")

    # Assert target
    if result["p99_ms"] < 1.0:
        print(f"\n✓ PASS: p99 {result['p99_ms']:.4f}ms < 1ms target")
    else:
        print(f"\n✗ FAIL: p99 {result['p99_ms']:.4f}ms >= 1ms target")
        sys.exit(1)


if __name__ == "__main__":
    main()
