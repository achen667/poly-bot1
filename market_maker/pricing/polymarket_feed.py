"""
polymarket_feed.py — Threaded Polymarket orderbook feed via WebSocket.

Single shared WS connection tracks orderbooks for all active tokens.
Runs in its own daemon thread with a dedicated asyncio event loop, so
CLOB API calls / order management on the main loop can never stall
book updates.

Pushes book updates via callback on every price_change / book event.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import threading
from dataclasses import dataclass
from typing import Callable, Optional

import websockets
import websockets.exceptions

logger = logging.getLogger(__name__)

_RECONNECT_DELAY_MAX = 60
DEFAULT_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"


@dataclass
class OrderbookSnapshot:
    token_id: str
    best_bid: float
    best_ask: float
    mid: float
    spread: float


class _BookState:
    """Thread-safe L2 orderbook for one token."""
    __slots__ = ("_bids", "_asks", "_lock")

    def __init__(self) -> None:
        self._bids: dict[float, float] = {}
        self._asks: dict[float, float] = {}
        self._lock = threading.Lock()

    def snapshot_update(self, bids: list[dict], asks: list[dict]) -> None:
        with self._lock:
            self._bids = {float(b["price"]): float(b["size"]) for b in bids if float(b["size"]) > 0}
            self._asks = {float(a["price"]): float(a["size"]) for a in asks if float(a["size"]) > 0}

    def apply_changes(self, changes: list[dict]) -> None:
        with self._lock:
            for ch in changes:
                book = self._bids if ch["side"] == "BUY" else self._asks
                price = float(ch["price"])
                size = float(ch["size"])
                if size == 0:
                    book.pop(price, None)
                else:
                    book[price] = size

    @property
    def best_bid(self) -> float:
        with self._lock:
            return max(self._bids) if self._bids else math.nan

    @property
    def best_ask(self) -> float:
        with self._lock:
            return min(self._asks) if self._asks else math.nan

    @property
    def mid(self) -> float:
        with self._lock:
            bb = max(self._bids) if self._bids else math.nan
            ba = min(self._asks) if self._asks else math.nan
        return (bb + ba) / 2.0 if math.isfinite(bb) and math.isfinite(ba) else math.nan

    @property
    def spread(self) -> float:
        with self._lock:
            bb = max(self._bids) if self._bids else math.nan
            ba = min(self._asks) if self._asks else math.nan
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
    ) -> None:
        self._ws_url = ws_url
        self._on_book_update = on_book_update

        self._token_ids: set[str] = set()
        self._books: dict[str, _BookState] = {}
        self._state_lock = threading.Lock()  # guards _token_ids + _books

        self._stop_event = threading.Event()
        self._connected = threading.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ws_thread: Optional[threading.Thread] = None
        self._resub_event: Optional[asyncio.Event] = None  # created in loop thread

    # ── Lifecycle (sync, called from main thread) ─────────────────────────

    def start(self) -> None:
        self._stop_event.clear()
        self._loop = asyncio.new_event_loop()
        self._ws_thread = threading.Thread(
            target=self._run_event_loop, name="polymarket-ws", daemon=True
        )
        self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)

    def wait_ready(self, timeout: float = 20.0) -> bool:
        return self._connected.wait(timeout)

    # ── Token management (thread-safe) ────────────────────────────────────

    def add_tokens(self, *token_ids: str) -> None:
        changed = False
        with self._state_lock:
            for tid in token_ids:
                if tid not in self._token_ids:
                    self._token_ids.add(tid)
                    self._books[tid] = _BookState()
                    changed = True
        if changed:
            self._trigger_resub()

    def remove_tokens(self, *token_ids: str) -> None:
        changed = False
        with self._state_lock:
            for tid in token_ids:
                if tid in self._token_ids:
                    self._token_ids.discard(tid)
                    self._books.pop(tid, None)
                    changed = True
        if changed:
            self._trigger_resub()

    def replace_tokens(self, old_ids: list[str], new_ids: list[str]) -> None:
        with self._state_lock:
            for tid in old_ids:
                self._token_ids.discard(tid)
                self._books.pop(tid, None)
            for tid in new_ids:
                if tid not in self._token_ids:
                    self._token_ids.add(tid)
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
        """Signal the WS thread's event loop to reconnect with updated tokens."""
        if self._loop is not None and self._resub_event is not None:
            self._loop.call_soon_threadsafe(self._resub_event.set)

    def _build_sub_message(self) -> str:
        with self._state_lock:
            ids = list(self._token_ids)
        return json.dumps({"type": "market", "assets_ids": ids})

    def _run_event_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._resub_event = asyncio.Event()
        self._loop.run_until_complete(self._ws_loop())

    async def _ws_loop(self) -> None:
        delay = 1
        while not self._stop_event.is_set():
            self._resub_event.clear()

            with self._state_lock:
                has_tokens = bool(self._token_ids)
            if not has_tokens:
                await asyncio.sleep(0.5)
                continue

            logger.info("Connecting Polymarket WS: %s", self._ws_url)
            try:
                async with websockets.connect(
                    self._ws_url, ping_interval=30, ping_timeout=30
                ) as ws:
                    sub = self._build_sub_message()
                    await ws.send(sub)
                    logger.info("Subscribed %d token(s)", len(self._token_ids))
                    self._connected.set()
                    delay = 1

                    recv_task = asyncio.ensure_future(ws.recv())
                    resub_task = asyncio.ensure_future(self._resub_event.wait())

                    while not self._stop_event.is_set():
                        done, _ = await asyncio.wait(
                            [recv_task, resub_task],
                            return_when=asyncio.FIRST_COMPLETED,
                        )

                        if resub_task in done:
                            recv_task.cancel()
                            logger.info("Token list changed — reconnecting WS.")
                            break

                        if recv_task in done:
                            try:
                                raw = recv_task.result()
                                self._handle_message(raw)
                            except (
                                websockets.exceptions.ConnectionClosed,
                                websockets.exceptions.WebSocketException,
                            ):
                                resub_task.cancel()
                                raise
                            recv_task = asyncio.ensure_future(ws.recv())

            except (websockets.exceptions.ConnectionClosed,
                    websockets.exceptions.WebSocketException) as exc:
                logger.warning("Polymarket WS closed: %s", exc)
            except Exception as exc:
                logger.error("Polymarket WS error: %s", exc)

            if self._stop_event.is_set():
                return
            logger.info("Polymarket WS reconnecting in %ds", delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RECONNECT_DELAY_MAX)

    def _handle_message(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return
        items = msg if isinstance(msg, list) else [msg]
        for item in items:
            self._dispatch(item)

    def _dispatch(self, msg: dict) -> None:
        event = msg.get("event_type") or msg.get("type", "")
        asset = msg.get("asset_id", "")
        book = self._books.get(asset)

        if event == "book":
            if book is None:
                return
            book.snapshot_update(msg.get("bids", []), msg.get("asks", []))
            if self._on_book_update:
                self._on_book_update(asset)

        elif event == "price_change":
            changes = msg.get("changes") or msg.get("price_changes", [])
            updated_assets = set()
            for ch in changes:
                ch_asset = ch.get("asset_id", asset)
                ch_book = self._books.get(ch_asset)
                if ch_book is not None:
                    ch_book.apply_changes([ch])
                    updated_assets.add(ch_asset)
            if self._on_book_update:
                for a in updated_assets:
                    self._on_book_update(a)
