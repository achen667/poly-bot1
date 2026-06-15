"""
binance_feed.py — Threaded Binance 1m kline feed plus optional BBO midprice.

Architecture
------------
- On start-up, fetch the last buffer_minutes completed 1m bars via REST
  (bootstrap so GK vol is immediately available).
- Then open a persistent WebSocket to the 1m kline stream in a daemon thread
  that runs its own asyncio event loop.
- Closed bars are appended to a rolling deque.  By default, the current bar's
  close is the live spot price.  In book_mid mode, a separate bookTicker stream
  updates the live spot price from top-of-book midpoint.

The daemon thread is fully decoupled from the main asyncio event loop, so
CLOB API calls / order management can never stall price updates.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import threading
import time
from collections import deque
from typing import Callable, Optional

import pandas as pd
import requests
import websockets
import websockets.exceptions

from .vol_model_core import garman_klass_vol

logger = logging.getLogger(__name__)

BINANCE_FUTURES_MARKET_WS_URL = "wss://fstream.binance.com/market/ws"
BINANCE_FUTURES_PUBLIC_WS_URL = "wss://fstream.binance.com/public/ws"
BINANCE_FUTURES_REST_URL = "https://fapi.binance.com/fapi/v1/klines"
BINANCE_SPOT_WS_URL = "wss://stream.binance.com:9443/ws"
BINANCE_SPOT_REST_URL = "https://api.binance.com/api/v3/klines"

_RECONNECT_DELAY_MAX = 60


class BinanceFeed:
    """
    Threaded Binance kline feed. Calls on_price_update(price) from its own
    thread on every price change — never blocks the main event loop.
    """

    def __init__(
        self,
        symbol: str,
        buffer_minutes: int = 60,
        use_futures: bool = True,
        live_price_mode: str = "kline_close",
        on_price_update: Optional[Callable[[float], None]] = None,
    ) -> None:
        self.symbol = symbol.upper()
        self.buffer_minutes = buffer_minutes
        self.live_price_mode = live_price_mode or "kline_close"
        self._kline_ws_url = (
            BINANCE_FUTURES_MARKET_WS_URL if use_futures else BINANCE_SPOT_WS_URL
        )
        self._book_ws_url = (
            BINANCE_FUTURES_PUBLIC_WS_URL if use_futures else BINANCE_SPOT_WS_URL
        )
        self._rest_primary = BINANCE_FUTURES_REST_URL if use_futures else BINANCE_SPOT_REST_URL
        self._rest_fallback = BINANCE_SPOT_REST_URL

        self._bars: deque[dict] = deque(maxlen=buffer_minutes + 5)
        self._current_price: float = math.nan
        self._lock = threading.Lock()
        self._on_price_update = on_price_update

        self._stop_event = threading.Event()
        self._ready = threading.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ws_thread: Optional[threading.Thread] = None

    # ── Public API (all thread-safe, called from main event loop) ─────────

    def start(self) -> None:
        """Bootstrap via REST, then launch the WebSocket daemon thread."""
        self._bootstrap_rest()
        self._stop_event.clear()
        self._loop = asyncio.new_event_loop()
        self._ws_thread = threading.Thread(
            target=self._run_event_loop, name=f"binance-ws-{self.symbol}", daemon=True
        )
        self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)

    def wait_ready(self, timeout: float = 30.0) -> bool:
        """Block until the REST bootstrap has completed."""
        return self._ready.wait(timeout)

    @property
    def current_price(self) -> float:
        with self._lock:
            return self._current_price

    def get_gk_vol(self, window: int) -> float:
        """Annualised GK vol over the last `window` completed 1m bars."""
        with self._lock:
            bars = list(self._bars)
        if len(bars) < max(1, window // 2):
            return math.nan
        df = pd.DataFrame(bars)[["open", "high", "low", "close"]]
        return garman_klass_vol(df, window)

    def get_strike_at(self, market_start_ts: int) -> Optional[float]:
        target_ms = market_start_ts * 1000
        with self._lock:
            for bar in self._bars:
                if bar["open_time"] == target_ms:
                    return bar["open"]
        return None

    def fetch_strike_rest(self, market_start_ts: int) -> float:
        """Synchronous REST fallback to get strike price (called off hot-path)."""
        start_ms = (market_start_ts - 120) * 1000
        end_ms = (market_start_ts + 90) * 1000
        target_ms = market_start_ts * 1000

        for url in (self._rest_primary, self._rest_fallback):
            try:
                resp = requests.get(
                    url,
                    params={
                        "symbol": self.symbol, "interval": "1m",
                        "startTime": start_ms, "endTime": end_ms, "limit": 5,
                    },
                    timeout=10,
                )
                resp.raise_for_status()
                raw = resp.json()
                for row in raw:
                    if int(row[0]) == target_ms:
                        return float(row[1])
                past = [r for r in raw if int(r[0]) < target_ms]
                if past:
                    return float(past[-1][4])
            except Exception as exc:
                logger.warning("Strike REST failed (%s): %s", url, exc)

        raise RuntimeError(f"Cannot determine strike for {self.symbol} at ts={market_start_ts}")

    # ── Event loop thread ─────────────────────────────────────────────────

    def _run_event_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self._ws_loop())

    async def _ws_loop(self) -> None:
        if self.live_price_mode == "book_mid":
            await asyncio.gather(
                self._kline_ws_loop(),
                self._book_ticker_ws_loop(),
            )
            return

        await self._kline_ws_loop()

    async def _kline_ws_loop(self) -> None:
        stream = f"{self.symbol.lower()}@kline_1m"
        url = f"{self._kline_ws_url}/{stream}"
        delay = 1

        while not self._stop_event.is_set():
            logger.info("Connecting Binance WS: %s", url)
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                    delay = 1
                    async for raw in ws:
                        if self._stop_event.is_set():
                            return
                        self._handle_kline_message(raw)
            except (websockets.exceptions.ConnectionClosed,
                    websockets.exceptions.WebSocketException) as exc:
                logger.warning("Binance WS closed: %s", exc)
            except Exception as exc:
                logger.error("Binance WS error: %s", exc)

            if self._stop_event.is_set():
                return
            logger.info("Binance WS reconnecting in %ds", delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RECONNECT_DELAY_MAX)

    async def _book_ticker_ws_loop(self) -> None:
        stream = f"{self.symbol.lower()}@bookTicker"
        url = f"{self._book_ws_url}/{stream}"
        delay = 1

        while not self._stop_event.is_set():
            logger.info("Connecting Binance bookTicker WS: %s", url)
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                    delay = 1
                    async for raw in ws:
                        if self._stop_event.is_set():
                            return
                        self._handle_book_ticker_message(raw)
            except (websockets.exceptions.ConnectionClosed,
                    websockets.exceptions.WebSocketException) as exc:
                logger.warning("Binance bookTicker WS closed: %s", exc)
            except Exception as exc:
                logger.error("Binance bookTicker WS error: %s", exc)

            if self._stop_event.is_set():
                return
            logger.info("Binance bookTicker WS reconnecting in %ds", delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RECONNECT_DELAY_MAX)

    def _handle_message(self, raw: str) -> None:
        self._handle_kline_message(raw)

    def _handle_kline_message(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if msg.get("e") != "kline":
            return

        k = msg["k"]
        bar = {
            "open_time": int(k["t"]),
            "open": float(k["o"]),
            "high": float(k["h"]),
            "low": float(k["l"]),
            "close": float(k["c"]),
            "volume": float(k["v"]),
        }

        with self._lock:
            old_price = self._current_price
            if self.live_price_mode != "book_mid":
                self._current_price = bar["close"]
            if k["x"]:  # bar closed
                if not self._bars or self._bars[-1]["open_time"] != bar["open_time"]:
                    self._bars.append(bar)

        if (
            self.live_price_mode != "book_mid"
            and self._on_price_update
            and bar["close"] != old_price
        ):
            self._on_price_update(bar["close"])

    def _handle_book_ticker_message(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if msg.get("e") != "bookTicker" and not {"b", "a"}.issubset(msg):
            return

        try:
            bid = float(msg["b"])
            ask = float(msg["a"])
        except (KeyError, TypeError, ValueError):
            return
        mid = _valid_midpoint(bid, ask)
        if mid is None:
            return

        with self._lock:
            old_price = self._current_price
            self._current_price = mid

        if self._on_price_update and mid != old_price:
            self._on_price_update(mid)

    # ── REST bootstrap (synchronous, called before WS thread starts) ─────

    def _bootstrap_rest(self) -> None:
        logger.info("Bootstrapping %d 1m bars from REST", self.buffer_minutes)
        now_ms = int(time.time() * 1000)
        start_ms = now_ms - self.buffer_minutes * 60 * 1000

        raw = None
        for url in (self._rest_primary, self._rest_fallback):
            try:
                resp = requests.get(
                    url,
                    params={
                        "symbol": self.symbol, "interval": "1m",
                        "startTime": start_ms, "endTime": now_ms,
                        "limit": self.buffer_minutes + 5,
                    },
                    timeout=15,
                )
                resp.raise_for_status()
                raw = resp.json()
                logger.info("Bootstrap OK: %d bars from %s", len(raw), url)
                break
            except Exception as exc:
                logger.warning("REST bootstrap failed (%s): %s", url, exc)

        if not raw:
            logger.error("Bootstrap failed — GK vol unavailable until WS fills buffer.")
            self._ready.set()
            return

        with self._lock:
            for row in raw[:-1]:
                self._bars.append(_parse_rest_bar(row))
            self._current_price = float(raw[-1][4])

        self._ready.set()
        logger.info("Bootstrap complete. buf=%d spot=%.2f", len(self._bars), self._current_price)


def _parse_rest_bar(row: list) -> dict:
    return {
        "open_time": int(row[0]),
        "open": float(row[1]),
        "high": float(row[2]),
        "low": float(row[3]),
        "close": float(row[4]),
        "volume": float(row[5]),
    }


def _valid_midpoint(bid: float, ask: float) -> Optional[float]:
    if not (math.isfinite(bid) and math.isfinite(ask)):
        return None
    if bid <= 0 or ask <= 0 or bid > ask:
        return None
    return (bid + ask) / 2.0
