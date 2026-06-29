"""
polymarket_feed.py — Threaded Polymarket orderbook feed via WebSocket.

Single shared WS connection tracks orderbooks for all active tokens.
Runs in its own daemon thread with a dedicated asyncio event loop, so
CLOB API calls / order management on the main loop can never stall
book updates.

Pushes book updates via callback on every best_bid_ask / price_change / book event.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import math
import random
import threading
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional
from urllib.parse import urljoin

import requests
import websockets
import websockets.exceptions

from ..utils.logging import CancelToBBODebugTracker

logger = logging.getLogger(__name__)

DEFAULT_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
DEFAULT_CLOB_URL = "https://clob.polymarket.com"
MARKET_CHANNEL = "market"


@dataclass(frozen=True)
class SubscriptionDiff:
    to_subscribe: list[str]
    to_unsubscribe: list[str]
    unchanged: list[str]


@dataclass
class OrderbookSnapshot:
    token_id: str
    best_bid: float
    best_ask: float
    mid: float
    spread: float


def _normalize_token_ids(token_ids: list[str] | tuple[str, ...]) -> list[str]:
    return sorted({token_id.strip() for token_id in token_ids if token_id.strip()})


def _calculate_subscription_diff(
    subscribed_token_ids: list[str],
    desired_token_ids: list[str],
) -> SubscriptionDiff:
    subscribed = _normalize_token_ids(subscribed_token_ids)
    desired = _normalize_token_ids(desired_token_ids)
    subscribed_set = set(subscribed)
    desired_set = set(desired)
    return SubscriptionDiff(
        to_subscribe=[token_id for token_id in desired if token_id not in subscribed_set],
        to_unsubscribe=[token_id for token_id in subscribed if token_id not in desired_set],
        unchanged=[token_id for token_id in desired if token_id in subscribed_set],
    )


def _parse_price(value) -> float:
    try:
        price = float(value)
    except (TypeError, ValueError):
        return math.nan
    return price if math.isfinite(price) else math.nan


class _BookState:
    """Thread-safe L2 orderbook for one token."""
    __slots__ = ("_bids", "_asks", "_lock")

    def __init__(self) -> None:
        self._bids: dict[float, float] = {}
        self._asks: dict[float, float] = {}
        self._lock = threading.Lock()

    def _best_bid_ask_unlocked(self) -> tuple[float, float]:
        best_bid = max(self._bids) if self._bids else math.nan
        best_ask = min(self._asks) if self._asks else math.nan
        return best_bid, best_ask

    def snapshot_update(
        self, bids: list[dict], asks: list[dict]
    ) -> tuple[float, float, float, float]:
        with self._lock:
            old_best_bid, old_best_ask = self._best_bid_ask_unlocked()
            self._bids = {
                float(b["price"]): float(b["size"])
                for b in bids
                if float(b["size"]) > 0
            }
            self._asks = {
                float(a["price"]): float(a["size"])
                for a in asks
                if float(a["size"]) > 0
            }
            new_best_bid, new_best_ask = self._best_bid_ask_unlocked()
        return old_best_bid, old_best_ask, new_best_bid, new_best_ask

    def best_bid_ask_update(
        self, best_bid: float, best_ask: float
    ) -> tuple[float, float, float, float]:
        with self._lock:
            old_best_bid, old_best_ask = self._best_bid_ask_unlocked()
            if math.isfinite(best_bid):
                self._bids = {best_bid: 1.0}
            if math.isfinite(best_ask):
                self._asks = {best_ask: 1.0}
            new_best_bid, new_best_ask = self._best_bid_ask_unlocked()
        return old_best_bid, old_best_ask, new_best_bid, new_best_ask

    def apply_changes(self, changes: list[dict]) -> tuple[float, float, float, float]:
        with self._lock:
            old_best_bid, old_best_ask = self._best_bid_ask_unlocked()
            for ch in changes:
                book = self._bids if ch["side"] == "BUY" else self._asks
                price = float(ch["price"])
                size = float(ch["size"])
                if size == 0:
                    book.pop(price, None)
                else:
                    book[price] = size
            new_best_bid, new_best_ask = self._best_bid_ask_unlocked()
        return old_best_bid, old_best_ask, new_best_bid, new_best_ask

    @property
    def best_bid(self) -> float:
        with self._lock:
            return self._best_bid_ask_unlocked()[0]

    @property
    def best_ask(self) -> float:
        with self._lock:
            return self._best_bid_ask_unlocked()[1]

    @property
    def mid(self) -> float:
        with self._lock:
            bb, ba = self._best_bid_ask_unlocked()
        return (bb + ba) / 2.0 if math.isfinite(bb) and math.isfinite(ba) else math.nan

    @property
    def spread(self) -> float:
        with self._lock:
            bb, ba = self._best_bid_ask_unlocked()
        return (ba - bb) if math.isfinite(bb) and math.isfinite(ba) else math.nan


class PolymarketFeed:
    """
    Threaded Polymarket orderbook feed. Single WS connection for all tokens.
    Runs in a daemon thread — callbacks fire from that thread, never blocking
    the main asyncio event loop.
    """

    def __init__(
        self,
        ws_url: str = DEFAULT_WS_URL,
        on_book_update: Optional[Callable[[str], None]] = None,
        clob_url: str = DEFAULT_CLOB_URL,
        heartbeat_seconds: float = 10.0,
        stale_pong_seconds: float = 30.0,
        stale_message_seconds: float = 45.0,
        reconnect_base_seconds: float = 0.5,
        reconnect_max_seconds: float = 15.0,
        snapshot_enabled: bool = True,
        fetch_order_book: Optional[Callable[[str], dict | Awaitable[dict]]] = None,
        cancel_to_bbo_debug: Optional[CancelToBBODebugTracker] = None,
    ) -> None:
        self._ws_url = ws_url
        self._clob_url = clob_url
        self._on_book_update = on_book_update
        self._heartbeat_seconds = heartbeat_seconds
        self._stale_pong_seconds = stale_pong_seconds
        self._stale_message_seconds = stale_message_seconds
        self._reconnect_base_seconds = reconnect_base_seconds
        self._reconnect_max_seconds = reconnect_max_seconds
        self._snapshot_enabled = snapshot_enabled
        self._fetch_order_book = fetch_order_book or self._fetch_order_book_from_rest
        self._cancel_to_bbo_debug = cancel_to_bbo_debug

        self._token_ids: list[str] = []
        self._subscribed_token_ids: list[str] = []
        self._books: dict[str, _BookState] = {}
        self._state_lock = threading.Lock()  # guards _token_ids + _books

        self._stop_event = threading.Event()
        self._connected = threading.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ws_thread: Optional[threading.Thread] = None
        self._resub_event: Optional[asyncio.Event] = None  # created in loop thread
        self._last_message_at = 0.0
        self._last_pong_at = 0.0
        self._reconnect_attempt = 0

    # ── Lifecycle (sync, called from main thread) ─────────────────────────

    def start(self) -> None:
        if self._ws_thread and self._ws_thread.is_alive():
            return
        self._stop_event.clear()
        self._connected.clear()
        self._loop = asyncio.new_event_loop()
        self._ws_thread = threading.Thread(
            target=self._run_event_loop, name="polymarket-ws", daemon=True
        )
        self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._connected.clear()
        if self._loop and self._loop.is_running() and self._resub_event is not None:
            self._loop.call_soon_threadsafe(self._resub_event.set)

    def wait_ready(self, timeout: float = 20.0) -> bool:
        return self._connected.wait(timeout)

    # ── Token management (thread-safe) ────────────────────────────────────

    def add_tokens(self, *token_ids: str) -> None:
        changed = False
        with self._state_lock:
            next_ids = _normalize_token_ids([*self._token_ids, *token_ids])
            changed = next_ids != self._token_ids
            self._token_ids = next_ids
            for tid in next_ids:
                if tid not in self._books:
                    self._books[tid] = _BookState()
        if changed:
            self._trigger_resub()

    def remove_tokens(self, *token_ids: str) -> None:
        remove_ids = set(_normalize_token_ids(token_ids))
        if not remove_ids:
            return
        changed = False
        with self._state_lock:
            next_ids = [tid for tid in self._token_ids if tid not in remove_ids]
            changed = next_ids != self._token_ids
            self._token_ids = next_ids
            for tid in remove_ids:
                self._books.pop(tid, None)
        if changed:
            self._trigger_resub()

    def replace_tokens(self, old_ids: list[str], new_ids: list[str]) -> None:
        remove_ids = set(_normalize_token_ids(old_ids))
        add_ids = _normalize_token_ids(new_ids)
        with self._state_lock:
            kept_ids = [tid for tid in self._token_ids if tid not in remove_ids]
            self._token_ids = _normalize_token_ids([*kept_ids, *add_ids])
            for tid in remove_ids:
                self._books.pop(tid, None)
            for tid in add_ids:
                if tid not in self._books:
                    self._books[tid] = _BookState()
        self._trigger_resub()

    # ── Data access (thread-safe reads from main loop) ────────────────────

    def get_mid(self, token_id: str) -> float:
        book = self._books.get(token_id)
        return book.mid if book is not None else math.nan

    def get_snapshot(self, token_id: str) -> OrderbookSnapshot:
        book = self._books.get(token_id)
        if book is None:
            return OrderbookSnapshot(token_id, math.nan, math.nan, math.nan, math.nan)
        return OrderbookSnapshot(token_id, book.best_bid, book.best_ask, book.mid, book.spread)

    # ── Internal ──────────────────────────────────────────────────────────

    def _trigger_resub(self) -> None:
        """Signal the WS thread's event loop to sync subscriptions."""
        if self._loop is not None and self._resub_event is not None:
            self._loop.call_soon_threadsafe(self._resub_event.set)

    def _desired_token_ids(self) -> list[str]:
        with self._state_lock:
            return list(self._token_ids)

    def _run_event_loop(self) -> None:
        if self._loop is None:
            return
        asyncio.set_event_loop(self._loop)
        self._resub_event = asyncio.Event()
        try:
            self._loop.run_until_complete(self._ws_loop())
        finally:
            pending = asyncio.all_tasks(self._loop)
            for task in pending:
                task.cancel()
            if pending:
                self._loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            self._loop.close()

    async def _ws_loop(self) -> None:
        while not self._stop_event.is_set():
            desired = self._desired_token_ids()
            if not desired:
                self._connected.clear()
                self._subscribed_token_ids = []
                await self._wait_for_tokens_or_stop()
                continue

            logger.info("Connecting Polymarket WS: %s", self._ws_url)
            try:
                async with websockets.connect(
                    self._ws_url,
                    ping_interval=None,
                ) as ws:
                    await self._handle_open(ws)
                    await self._connection_loop(ws)

            except asyncio.CancelledError:
                return
            except (websockets.exceptions.ConnectionClosed,
                    websockets.exceptions.WebSocketException) as exc:
                logger.warning("Polymarket WS closed: %s", exc)
            except Exception as exc:
                logger.error("Polymarket WS error: %s", exc)

            self._connected.clear()
            self._subscribed_token_ids = []
            if self._stop_event.is_set():
                return
            await self._wait_before_reconnect()

    async def _handle_open(self, ws) -> None:
        now = time.monotonic()
        self._last_message_at = now
        self._last_pong_at = now
        self._reconnect_attempt = 0
        self._connected.set()
        logger.info("Connected to Polymarket Market WebSocket")
        await self._send_initial_subscribe(ws)
        await self._recover_order_books()

    async def _connection_loop(self, ws) -> None:
        recv_task = asyncio.create_task(ws.recv())
        sync_task = asyncio.create_task(self._resub_event.wait())
        heartbeat_task = asyncio.create_task(self._heartbeat_loop(ws))
        try:
            while not self._stop_event.is_set():
                done, _ = await asyncio.wait(
                    [recv_task, sync_task, heartbeat_task],
                    return_when=asyncio.FIRST_COMPLETED,
                )

                if heartbeat_task in done:
                    recv_task.cancel()
                    sync_task.cancel()
                    await ws.close()
                    await heartbeat_task
                    return

                if sync_task in done:
                    self._resub_event.clear()
                    await self._sync_subscription(ws)
                    sync_task = asyncio.create_task(self._resub_event.wait())

                if recv_task in done:
                    try:
                        raw = recv_task.result()
                    except (
                        websockets.exceptions.ConnectionClosed,
                        websockets.exceptions.WebSocketException,
                    ):
                        sync_task.cancel()
                        heartbeat_task.cancel()
                        raise
                    self._handle_message(raw)
                    recv_task = asyncio.create_task(ws.recv())
        finally:
            for task in (recv_task, sync_task, heartbeat_task):
                task.cancel()
            await asyncio.gather(recv_task, sync_task, heartbeat_task, return_exceptions=True)

    async def _wait_for_tokens_or_stop(self) -> None:
        if self._resub_event is None:
            await asyncio.sleep(0.5)
            return
        self._resub_event.clear()
        try:
            await asyncio.wait_for(self._resub_event.wait(), timeout=0.5)
        except asyncio.TimeoutError:
            pass

    async def _wait_before_reconnect(self) -> None:
        attempt = self._reconnect_attempt + 1
        self._reconnect_attempt = attempt
        exponential_delay = min(
            self._reconnect_base_seconds * (2 ** (attempt - 1)),
            self._reconnect_max_seconds,
        )
        jitter = random.uniform(0, max(0.001, exponential_delay * 0.2))
        delay = exponential_delay + jitter
        logger.info("Polymarket WS reconnecting in %.2fs", delay)

        started = time.monotonic()
        while not self._stop_event.is_set() and time.monotonic() - started < delay:
            await asyncio.sleep(min(0.25, delay))

    async def _heartbeat_loop(self, ws) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self._heartbeat_seconds)
            await ws.send("PING")
            now = time.monotonic()
            stale_pong = now - self._last_pong_at > self._stale_pong_seconds
            stale_message = now - self._last_message_at > self._stale_message_seconds
            if stale_pong or stale_message:
                logger.warning(
                    "Polymarket WS stale; reconnecting. stale_pong=%s stale_message=%s",
                    stale_pong,
                    stale_message,
                )
                raise websockets.exceptions.WebSocketException("stale market websocket")

    async def _send_initial_subscribe(self, ws) -> None:
        desired = self._desired_token_ids()
        if not desired:
            return
        await self._send_json(ws, {
            "assets_ids": desired,
            "type": MARKET_CHANNEL,
            "custom_feature_enabled": True,
        })
        self._subscribed_token_ids = list(desired)
        logger.info("Subscribed to market data for tokens: %s", ", ".join(desired))

    async def _sync_subscription(self, ws) -> None:
        desired = self._desired_token_ids()
        if not desired:
            await ws.close()
            return

        diff = _calculate_subscription_diff(self._subscribed_token_ids, desired)
        if diff.to_unsubscribe:
            await self._send_json(ws, {
                "assets_ids": diff.to_unsubscribe,
                "operation": "unsubscribe",
            })
            self._subscribed_token_ids = [
                token_id
                for token_id in self._subscribed_token_ids
                if token_id not in diff.to_unsubscribe
            ]
            logger.info(
                "Unsubscribed from market data for tokens: %s",
                ", ".join(diff.to_unsubscribe),
            )

        if diff.to_subscribe:
            await self._send_json(ws, {
                "assets_ids": diff.to_subscribe,
                "operation": "subscribe",
                "custom_feature_enabled": True,
            })
            self._subscribed_token_ids = _normalize_token_ids([
                *self._subscribed_token_ids,
                *diff.to_subscribe,
            ])
            logger.info(
                "Subscribed to market data for tokens: %s",
                ", ".join(diff.to_subscribe),
            )

        if not diff.to_subscribe and not diff.to_unsubscribe:
            logger.debug(
                "Market WebSocket subscription unchanged for tokens: %s",
                ", ".join(desired),
            )

    async def _send_json(self, ws, payload: dict) -> None:
        await ws.send(json.dumps(payload))

    async def _recover_order_books(self) -> None:
        if not self._snapshot_enabled:
            return
        for token_id in self._desired_token_ids():
            try:
                snapshot = await self._maybe_await(self._fetch_order_book(token_id))
                self._apply_order_book_snapshot(token_id, snapshot)
            except Exception as exc:
                logger.warning("Failed to recover order book snapshot for %s: %s", token_id, exc)

    async def _maybe_await(self, value):
        if inspect.isawaitable(value):
            return await value
        return value

    def _fetch_order_book_from_rest(self, token_id: str) -> dict:
        url = urljoin(self._clob_url.rstrip("/") + "/", "book")
        response = requests.get(url, params={"token_id": token_id}, timeout=5)
        response.raise_for_status()
        data = response.json()
        return data if isinstance(data, dict) else {}

    def _apply_order_book_snapshot(self, token_id: str, snapshot: dict) -> None:
        book = self._books.get(token_id)
        if book is None:
            return
        book.snapshot_update(snapshot.get("bids", []), snapshot.get("asks", []))
        if self._on_book_update:
            self._on_book_update(token_id)

    def _handle_message(self, raw) -> None:
        raw_message = raw.decode() if isinstance(raw, bytes) else str(raw)
        self._last_message_at = time.monotonic()
        if raw_message == "PONG":
            self._last_pong_at = self._last_message_at
            return
        if not raw_message.strip().startswith(("{", "[")):
            return

        try:
            msg = json.loads(raw_message)
        except Exception:
            return
        items = msg if isinstance(msg, list) else [msg]
        for item in items:
            if isinstance(item, dict):
                self._dispatch(item)

    def _dispatch(self, msg: dict) -> None:
        event = msg.get("event_type") or msg.get("type", "")
        asset = msg.get("asset_id", "")
        book = self._books.get(asset)

        if event == "best_bid_ask":
            if book is None:
                return
            old_best_bid, old_best_ask, new_best_bid, new_best_ask = book.best_bid_ask_update(
                _parse_price(msg.get("best_bid")),
                _parse_price(msg.get("best_ask")),
            )
            if self._cancel_to_bbo_debug is not None:
                self._cancel_to_bbo_debug.record_bbo_move(
                    asset,
                    old_best_bid,
                    old_best_ask,
                    new_best_bid,
                    new_best_ask,
                )
            if self._on_book_update:
                self._on_book_update(asset)

        elif event == "book":
            if book is None:
                return
            old_best_bid, old_best_ask, new_best_bid, new_best_ask = book.snapshot_update(
                msg.get("bids", []), msg.get("asks", [])
            )
            if self._cancel_to_bbo_debug is not None:
                self._cancel_to_bbo_debug.record_bbo_move(
                    asset,
                    old_best_bid,
                    old_best_ask,
                    new_best_bid,
                    new_best_ask,
                )
            if self._on_book_update:
                self._on_book_update(asset)

        elif event == "price_change":
            changes = msg.get("changes") or msg.get("price_changes", [])
            changes_by_asset: dict[str, list[dict]] = {}
            for ch in changes:
                ch_asset = ch.get("asset_id", asset)
                changes_by_asset.setdefault(ch_asset, []).append(ch)

            updated_assets = set()
            for ch_asset, asset_changes in changes_by_asset.items():
                ch_book = self._books.get(ch_asset)
                if ch_book is not None:
                    old_best_bid, old_best_ask, new_best_bid, new_best_ask = (
                        ch_book.apply_changes(asset_changes)
                    )
                    if self._cancel_to_bbo_debug is not None:
                        self._cancel_to_bbo_debug.record_bbo_move(
                            ch_asset,
                            old_best_bid,
                            old_best_ask,
                            new_best_bid,
                            new_best_ask,
                        )
                    updated_assets.add(ch_asset)
            if self._on_book_update:
                for updated_asset in updated_assets:
                    self._on_book_update(updated_asset)
