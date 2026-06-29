"""
Tests for order-diffing logic (desired vs live) and dispatch behavior.
"""
import asyncio
import time
import pytest

from market_maker.execution.order_manager import OrderManager, OrderIntent, CancelIntent
from market_maker.strategy.quoter import DesiredQuote


class FakeClob:
    """Fake CLOB client for testing."""
    def __init__(self):
        self.placed = []
        self.cancelled = []

    async def create_and_post_limit_order(self, **kwargs):
        self.placed.append(kwargs)
        return {"id": "test-order-id"}

    async def cancel_order(self, order_id):
        self.cancelled.append(order_id)
        return {"canceled": order_id}

    async def cancel_orders(self, order_ids):
        self.cancelled.extend(order_ids)
        return {"canceled": order_ids}


class FakeCancelToBBOTracker:
    def __init__(self):
        self.signals = []

    def record_cancel_signal(self, token_id, ts_ns=None):
        self.signals.append((token_id, ts_ns))


class TestOrderManager:
    @pytest.fixture
    def manager(self):
        clob = FakeClob()
        mgr = OrderManager(clob=clob, dry_run=True)
        return mgr, clob

    def test_dispatch_cancels_non_blocking(self, manager):
        mgr, _ = manager
        ts = time.monotonic()
        mgr.dispatch_cancels(["order1", "order2"], ts)
        # Should not block — just puts on queue
        assert mgr._cancel_queue.qsize() == 1

    def test_dispatch_orders_non_blocking(self, manager):
        mgr, _ = manager
        ts = time.monotonic()
        quotes = [
            DesiredQuote(token_id="YES", side="BUY", price=0.49, size=5.0),
            DesiredQuote(token_id="NO", side="BUY", price=0.49, size=5.0),
        ]
        mgr.dispatch_orders(quotes, "0.01", False, ts)
        assert mgr._place_queue.qsize() == 2

    def test_dispatch_cancel_empty_list(self, manager):
        mgr, _ = manager
        ts = time.monotonic()
        mgr.dispatch_cancels([], ts)
        assert mgr._cancel_queue.qsize() == 0

    def test_dispatch_cancel_records_token_signals_after_queueing(self):
        clob = FakeClob()
        tracker = FakeCancelToBBOTracker()
        mgr = OrderManager(clob=clob, dry_run=True, cancel_to_bbo_debug=tracker)

        mgr.dispatch_cancels(
            ["order1", "order2"],
            time.monotonic(),
            token_ids=["YES", "NO", "YES"],
        )

        assert mgr._cancel_queue.qsize() == 1
        assert {token_id for token_id, _ in tracker.signals} == {"YES", "NO"}
        assert all(ts_ns is not None for _, ts_ns in tracker.signals)

    def test_dispatch_cancel_does_not_record_signal_when_queue_full(self):
        clob = FakeClob()
        tracker = FakeCancelToBBOTracker()
        mgr = OrderManager(clob=clob, dry_run=True, cancel_to_bbo_debug=tracker)
        mgr._cancel_queue = asyncio.Queue(maxsize=1)

        mgr.dispatch_cancels(["order1"], time.monotonic(), token_ids=["YES"])
        mgr.dispatch_cancels(["order2"], time.monotonic(), token_ids=["NO"])

        assert mgr._cancel_queue.qsize() == 1
        assert [token_id for token_id, _ in tracker.signals] == ["YES"]

    def test_latency_tracking(self, manager):
        mgr, _ = manager
        ts = time.monotonic() - 0.005  # 5ms ago
        mgr.dispatch_cancels(["o1"], ts)
        mgr.dispatch_orders(
            [DesiredQuote(token_id="Y", side="BUY", price=0.5, size=5.0)],
            "0.01", False, ts,
        )
        # Latencies not recorded until sender processes them
        cancel_lats, place_lats = mgr.get_and_reset_latencies()
        assert len(cancel_lats) == 0  # not yet processed


@pytest.mark.asyncio
class TestOrderManagerAsync:
    async def test_dry_run_sender_processes(self):
        clob = FakeClob()
        mgr = OrderManager(clob=clob, dry_run=True)
        await mgr.start()

        ts = time.monotonic()
        mgr.dispatch_cancels(["order1"], ts)
        mgr.dispatch_orders(
            [DesiredQuote(token_id="Y", side="BUY", price=0.5, size=5.0)],
            "0.01", False, ts,
        )

        # Give sender tasks time to process
        await asyncio.sleep(0.1)

        # Dry run — nothing should hit the fake clob
        assert len(clob.placed) == 0
        assert len(clob.cancelled) == 0

        await mgr.stop()

    async def test_live_sender_processes(self):
        clob = FakeClob()
        mgr = OrderManager(clob=clob, dry_run=False)
        await mgr.start()

        ts = time.monotonic()
        mgr.dispatch_cancels(["order1", "order2"], ts)
        mgr.dispatch_orders(
            [DesiredQuote(token_id="Y", side="BUY", price=0.5, size=5.0)],
            "0.01", False, ts,
        )

        await asyncio.sleep(0.2)

        assert len(clob.cancelled) == 2
        assert len(clob.placed) == 1
        assert clob.placed[0]["price"] == 0.5

        await mgr.stop()
