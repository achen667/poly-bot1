import asyncio
import json
import math

import pytest
import websockets

from market_maker.pricing import polymarket_feed as feed_module
from market_maker.pricing.polymarket_feed import (
    PolymarketFeed,
    _calculate_subscription_diff,
    _normalize_token_ids,
)


async def wait_until(predicate, timeout=1.0):
    started = asyncio.get_running_loop().time()
    while asyncio.get_running_loop().time() - started < timeout:
        if predicate():
            return
        await asyncio.sleep(0.001)
    raise AssertionError("condition not met before timeout")


class FakeWebSocket:
    def __init__(self):
        self.sent = []
        self.close_count = 0
        self.closed = False
        self._messages = asyncio.Queue()

    async def send(self, data):
        self.sent.append(data)

    async def recv(self):
        message = await self._messages.get()
        if message is None:
            raise websockets.exceptions.WebSocketException("closed")
        return message

    async def close(self):
        if self.closed:
            return
        self.closed = True
        self.close_count += 1
        await self._messages.put(None)

    async def receive(self, data):
        await self._messages.put(data)


class FakeConnection:
    def __init__(self, socket):
        self.socket = socket

    async def __aenter__(self):
        return self.socket

    async def __aexit__(self, exc_type, exc, tb):
        await self.socket.close()
        return False


class FakeConnector:
    def __init__(self):
        self.instances = []

    def __call__(self, url, **kwargs):
        socket = FakeWebSocket()
        self.instances.append(socket)
        return FakeConnection(socket)


class FakeCancelToBBOTracker:
    def __init__(self):
        self.moves = []

    def record_bbo_move(
        self,
        token_id,
        old_best_bid,
        old_best_ask,
        new_best_bid,
        new_best_ask,
    ):
        self.moves.append(
            (token_id, old_best_bid, old_best_ask, new_best_bid, new_best_ask)
        )


def make_feed(**kwargs):
    return PolymarketFeed(
        snapshot_enabled=False,
        heartbeat_seconds=100,
        reconnect_base_seconds=0.001,
        reconnect_max_seconds=0.001,
        **kwargs,
    )


async def run_feed(feed):
    feed._loop = asyncio.get_running_loop()
    feed._resub_event = asyncio.Event()
    task = asyncio.create_task(feed._ws_loop())
    return task


async def stop_feed(feed, task):
    feed.stop()
    await asyncio.wait_for(task, timeout=1.0)


def sent_payloads(socket):
    return [json.loads(payload) for payload in socket.sent if payload != "PING"]


def test_normalizes_token_ids_with_dedupe_and_stable_sorting():
    assert _normalize_token_ids([" 3", "2", "3", "", "1 "]) == ["1", "2", "3"]


def test_calculates_dynamic_subscription_diffs():
    assert _calculate_subscription_diff(["1", "2"], ["2", "3", "3"]) == feed_module.SubscriptionDiff(
        to_subscribe=["3"],
        to_unsubscribe=["1"],
        unchanged=["2"],
    )


@pytest.mark.asyncio
async def test_initial_subscribe_sends_each_token_once(monkeypatch):
    connector = FakeConnector()
    monkeypatch.setattr(feed_module.websockets, "connect", connector)

    feed = make_feed()
    feed.add_tokens("token-b", "token-a", "token-a")
    task = await run_feed(feed)
    await wait_until(lambda: connector.instances and connector.instances[0].sent)

    assert sent_payloads(connector.instances[0]) == [{
        "assets_ids": ["token-a", "token-b"],
        "custom_feature_enabled": True,
        "type": "market",
    }]

    await stop_feed(feed, task)


@pytest.mark.asyncio
async def test_dynamic_updates_send_only_changed_tokens(monkeypatch):
    connector = FakeConnector()
    monkeypatch.setattr(feed_module.websockets, "connect", connector)

    feed = make_feed()
    feed.add_tokens("token-a", "token-b")
    task = await run_feed(feed)
    await wait_until(lambda: connector.instances and len(connector.instances[0].sent) == 1)

    feed.remove_tokens("token-a")
    feed.add_tokens("token-c", "token-c")
    await wait_until(lambda: len(connector.instances[0].sent) == 3)

    assert sent_payloads(connector.instances[0]) == [
        {"assets_ids": ["token-a", "token-b"], "custom_feature_enabled": True, "type": "market"},
        {"assets_ids": ["token-a"], "operation": "unsubscribe"},
        {"assets_ids": ["token-c"], "custom_feature_enabled": True, "operation": "subscribe"},
    ]

    await stop_feed(feed, task)


@pytest.mark.asyncio
async def test_reconnect_restores_full_desired_token_set(monkeypatch):
    connector = FakeConnector()
    monkeypatch.setattr(feed_module.websockets, "connect", connector)

    feed = make_feed()
    feed.add_tokens("token-a", "token-b")
    task = await run_feed(feed)
    await wait_until(lambda: connector.instances and connector.instances[0].sent)

    await connector.instances[0].close()
    await wait_until(lambda: len(connector.instances) == 2 and connector.instances[1].sent)

    assert sent_payloads(connector.instances[1]) == [{
        "assets_ids": ["token-a", "token-b"],
        "custom_feature_enabled": True,
        "type": "market",
    }]

    await stop_feed(feed, task)


def test_best_bid_ask_updates_snapshot_and_mid():
    updated = []
    feed = make_feed(on_book_update=updated.append)
    feed.add_tokens("token-a")

    feed._handle_message(json.dumps({
        "event_type": "best_bid_ask",
        "asset_id": "token-a",
        "best_bid": "0.42",
        "best_ask": "0.44",
    }))

    snapshot = feed.get_snapshot("token-a")
    assert snapshot.best_bid == 0.42
    assert snapshot.best_ask == 0.44
    assert snapshot.mid == 0.43
    assert math.isclose(snapshot.spread, 0.02)
    assert updated == ["token-a"]


def test_best_bid_ask_event_notifies_cancel_to_bbo_tracker():
    tracker = FakeCancelToBBOTracker()
    feed = make_feed(cancel_to_bbo_debug=tracker)
    feed.add_tokens("token-a")

    feed._handle_message(json.dumps({
        "event_type": "best_bid_ask",
        "asset_id": "token-a",
        "best_bid": "0.42",
        "best_ask": "0.44",
    }))

    assert len(tracker.moves) == 1
    token_id, old_bid, old_ask, new_bid, new_ask = tracker.moves[0]
    assert token_id == "token-a"
    assert math.isnan(old_bid)
    assert math.isnan(old_ask)
    assert new_bid == 0.42
    assert new_ask == 0.44


def test_book_event_notifies_cancel_to_bbo_tracker():
    tracker = FakeCancelToBBOTracker()
    feed = make_feed(cancel_to_bbo_debug=tracker)
    feed.add_tokens("token-a")

    feed._handle_message(json.dumps({
        "event_type": "book",
        "asset_id": "token-a",
        "bids": [{"price": "0.41", "size": "10"}],
        "asks": [{"price": "0.45", "size": "8"}],
    }))

    assert len(tracker.moves) == 1
    assert tracker.moves[0][0] == "token-a"
    assert tracker.moves[0][3:] == (0.41, 0.45)


def test_price_change_event_notifies_cancel_to_bbo_tracker():
    tracker = FakeCancelToBBOTracker()
    feed = make_feed(cancel_to_bbo_debug=tracker)
    feed.add_tokens("token-a")
    feed._handle_message(json.dumps({
        "event_type": "book",
        "asset_id": "token-a",
        "bids": [{"price": "0.41", "size": "10"}],
        "asks": [{"price": "0.45", "size": "8"}],
    }))
    tracker.moves.clear()

    feed._handle_message(json.dumps({
        "event_type": "price_change",
        "asset_id": "token-a",
        "changes": [
            {"asset_id": "token-a", "side": "BUY", "price": "0.42", "size": "5"},
            {"asset_id": "token-a", "side": "SELL", "price": "0.44", "size": "5"},
        ],
    }))

    assert tracker.moves == [("token-a", 0.41, 0.45, 0.42, 0.44)]


@pytest.mark.asyncio
async def test_rest_snapshot_recovery_seeds_orderbook_after_connect(monkeypatch):
    connector = FakeConnector()
    monkeypatch.setattr(feed_module.websockets, "connect", connector)

    def fetch_order_book(token_id):
        assert token_id == "token-a"
        return {
            "asset_id": token_id,
            "bids": [{"price": "0.41", "size": "10"}],
            "asks": [{"price": "0.45", "size": "8"}],
        }

    feed = PolymarketFeed(
        snapshot_enabled=True,
        fetch_order_book=fetch_order_book,
        heartbeat_seconds=100,
        reconnect_base_seconds=0.001,
        reconnect_max_seconds=0.001,
    )
    feed.add_tokens("token-a")
    task = await run_feed(feed)
    await wait_until(lambda: math.isfinite(feed.get_mid("token-a")))

    snapshot = feed.get_snapshot("token-a")
    assert snapshot.best_bid == 0.41
    assert snapshot.best_ask == 0.45
    assert snapshot.mid == 0.43

    await stop_feed(feed, task)


@pytest.mark.asyncio
async def test_rest_snapshot_recovery_does_not_notify_cancel_to_bbo_tracker(monkeypatch):
    connector = FakeConnector()
    monkeypatch.setattr(feed_module.websockets, "connect", connector)
    tracker = FakeCancelToBBOTracker()

    feed = PolymarketFeed(
        snapshot_enabled=True,
        fetch_order_book=lambda token_id: {
            "asset_id": token_id,
            "bids": [{"price": "0.41", "size": "10"}],
            "asks": [{"price": "0.45", "size": "8"}],
        },
        heartbeat_seconds=100,
        reconnect_base_seconds=0.001,
        reconnect_max_seconds=0.001,
        cancel_to_bbo_debug=tracker,
    )
    feed.add_tokens("token-a")
    task = await run_feed(feed)
    await wait_until(lambda: math.isfinite(feed.get_mid("token-a")))

    assert tracker.moves == []

    await stop_feed(feed, task)


@pytest.mark.asyncio
async def test_stale_heartbeat_closes_once_and_reconnects(monkeypatch):
    connector = FakeConnector()
    monkeypatch.setattr(feed_module.websockets, "connect", connector)

    feed = PolymarketFeed(
        snapshot_enabled=False,
        heartbeat_seconds=0.001,
        stale_pong_seconds=0.0001,
        stale_message_seconds=100,
        reconnect_base_seconds=0.001,
        reconnect_max_seconds=0.001,
    )
    feed.add_tokens("token-a")
    task = await run_feed(feed)
    await wait_until(lambda: connector.instances and connector.instances[0].sent)

    await wait_until(lambda: connector.instances[0].close_count == 1)
    await wait_until(lambda: len(connector.instances) == 2)

    await stop_feed(feed, task)
