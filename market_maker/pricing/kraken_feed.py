"""
kraken_feed.py — Threaded Kraken spot/futures 1m feed plus optional BBO midprice.

Same interface as BinanceFeed: current_price, get_gk_vol, get_strike_at,
fetch_strike_rest, start, stop, wait_ready.

Spot mode uses Kraken WebSocket v2 OHLC and REST OHLC.
Futures mode uses Kraken Futures ticker WebSocket and synthesizes 1m bars from
the live ticker stream, while REST strike fallback uses recent ticker history.
In book_mid mode, live price comes from spot BBO ticker or futures book top.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import threading
import time
from collections import deque
from datetime import datetime
from typing import Callable, Optional

import pandas as pd
import requests
import websockets
import websockets.exceptions

from .vol_model_core import garman_klass_vol

logger = logging.getLogger(__name__)

KRAKEN_WS_URL = "wss://ws.kraken.com/v2"
KRAKEN_REST_URL = "https://api.kraken.com/0/public/OHLC"
KRAKEN_FUTURES_WS_URL = "wss://futures.kraken.com/ws/v1"
KRAKEN_FUTURES_HISTORY_URL = "https://futures.kraken.com/api/v3/history"

_RECONNECT_DELAY_MAX = 60


def _normalize_base(symbol: str) -> str:
    base = symbol.upper()
    for suffix in ("USDT", "USDC", "BUSD", "USD"):
        if base.endswith(suffix):
            return base[: -len(suffix)]
    return base


def _to_ws_symbol(symbol: str) -> str:
    """BTCUSDT → BTC/USD  (Kraken WS v2 format)."""
    return f"{_normalize_base(symbol)}/USD"


def _to_rest_pair(symbol: str) -> str:
    """BTCUSDT → XBTUSD  (Kraken REST v1 format)."""
    base = _normalize_base(symbol)
    return "XBTUSD" if base == "BTC" else f"{base}USD"


def _to_futures_product_id(symbol: str) -> str:
    """BTCUSDT → PI_XBTUSD  (Kraken Futures perpetual format)."""
    base = _normalize_base(symbol)
    futures_base = "XBT" if base == "BTC" else base
    return f"PI_{futures_base}USD"


def _iso_to_ms(s: str) -> int:
    """Parse Kraken ISO timestamp to ms."""
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    return int(dt.timestamp() * 1000)


def _aggregate_futures_history(history: list[dict]) -> list[dict]:
    bars_by_minute: dict[int, dict] = {}

    for row in history:
        timestamp = row.get("time") or row.get("timestamp")
        price = row.get("last")
        if price is None:
            price = row.get("markPrice")
        if timestamp is None or price is None:
            continue

        bar_time_ms = (int(timestamp) // 60000) * 60000
        price_f = float(price)
        volume = float(row.get("volume", 0.0))
        bar = bars_by_minute.get(bar_time_ms)

        if bar is None:
            bars_by_minute[bar_time_ms] = {
                "open_time": bar_time_ms,
                "open": price_f,
                "high": price_f,
                "low": price_f,
                "close": price_f,
                "volume": volume,
            }
            continue

        bar["high"] = max(bar["high"], price_f)
        bar["low"] = min(bar["low"], price_f)
        bar["close"] = price_f
        bar["volume"] = volume

    return [bars_by_minute[k] for k in sorted(bars_by_minute)]


class KrakenFeed:
    """Threaded Kraken 1m feed for spot and futures."""

    def __init__(
        self,
        symbol: str,
        buffer_minutes: int = 60,
        use_futures: bool = False,
        live_price_mode: Optional[str] = None,
        on_price_update: Optional[Callable[[float], None]] = None,
    ) -> None:
        self.symbol = symbol.upper()
        self.buffer_minutes = buffer_minutes
        self.use_futures = use_futures
        self.live_price_mode = live_price_mode or ("ticker" if use_futures else "ohlc_close")
        self._ws_symbol = _to_ws_symbol(symbol)
        self._rest_pair = _to_rest_pair(symbol)
        self._futures_product_id = _to_futures_product_id(symbol)

        self._bars: deque[dict] = deque(maxlen=buffer_minutes + 5)
        self._current_price: float = math.nan
        self._lock = threading.Lock()
        self._on_price_update = on_price_update

        self._stop_event = threading.Event()
        self._ready = threading.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ws_thread: Optional[threading.Thread] = None

        self._live_bar: Optional[dict] = None
        self._live_interval_begin: Optional[str] = None
        self._futures_bids: dict[float, float] = {}
        self._futures_asks: dict[float, float] = {}

    def start(self) -> None:
        self._bootstrap_rest()
        self._stop_event.clear()
        self._loop = asyncio.new_event_loop()
        self._ws_thread = threading.Thread(
            target=self._run_event_loop, name=f"kraken-ws-{self.symbol}", daemon=True
        )
        self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)

    def wait_ready(self, timeout: float = 30.0) -> bool:
        return self._ready.wait(timeout)

    @property
    def current_price(self) -> float:
        with self._lock:
            return self._current_price

    def get_gk_vol(self, window: int) -> float:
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
        if self.use_futures:
            target_ms = market_start_ts * 1000
            try:
                data = self._fetch_futures_history(market_start_ts)
                for row in data:
                    if row["open_time"] == target_ms:
                        return float(row["open"])
                past = [r for r in data if r["open_time"] < target_ms]
                if past:
                    return float(past[-1]["close"])
            except Exception as exc:
                logger.warning("Kraken Futures strike REST failed: %s", exc)

            raise RuntimeError(
                f"Cannot determine futures strike for {self.symbol} at ts={market_start_ts}"
            )

        since = market_start_ts - 120
        target_ms = market_start_ts * 1000

        try:
            resp = requests.get(
                KRAKEN_REST_URL,
                params={"pair": self._rest_pair, "interval": 1, "since": since},
                timeout=10,
            )
            resp.raise_for_status()
            result = resp.json()
            if result.get("error"):
                raise RuntimeError(f"Kraken API error: {result['error']}")
            data = next((v for k, v in result["result"].items() if k != "last"), None)
            if not data:
                raise RuntimeError("No OHLC data in response")
            for row in data:
                if int(row[0]) * 1000 == target_ms:
                    return float(row[1])
            past = [r for r in data if int(r[0]) * 1000 < target_ms]
            if past:
                return float(past[-1][4])
        except Exception as exc:
            logger.warning("Kraken strike REST failed: %s", exc)

        raise RuntimeError(f"Cannot determine strike for {self.symbol} at ts={market_start_ts}")

    def _run_event_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self._ws_loop())

    async def _ws_loop(self) -> None:
        delay = 1

        while not self._stop_event.is_set():
            ws_url = KRAKEN_FUTURES_WS_URL if self.use_futures else KRAKEN_WS_URL
            logger.info("Connecting Kraken WS: %s", ws_url)
            try:
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=10) as ws:
                    if self.use_futures:
                        await ws.send(json.dumps({
                            "event": "subscribe",
                            "feed": "ticker",
                            "product_ids": [self._futures_product_id],
                        }))
                        if self.live_price_mode == "book_mid":
                            await ws.send(json.dumps({
                                "event": "subscribe",
                                "feed": "book",
                                "product_ids": [self._futures_product_id],
                            }))
                    else:
                        await ws.send(json.dumps({
                            "method": "subscribe",
                            "params": {
                                "channel": "ohlc",
                                "symbol": [self._ws_symbol],
                                "interval": 1,
                            },
                        }))
                        if self.live_price_mode == "book_mid":
                            await ws.send(json.dumps({
                                "method": "subscribe",
                                "params": {
                                    "channel": "ticker",
                                    "symbol": [self._ws_symbol],
                                    "event_trigger": "bbo",
                                },
                            }))
                    delay = 1
                    async for raw in ws:
                        if self._stop_event.is_set():
                            return
                        if self.use_futures:
                            self._handle_futures_message(raw)
                        else:
                            self._handle_spot_message(raw)
            except (
                websockets.exceptions.ConnectionClosed,
                websockets.exceptions.WebSocketException,
            ) as exc:
                logger.warning("Kraken WS closed: %s", exc)
            except Exception as exc:
                logger.error("Kraken WS error: %s", exc)

            if self._stop_event.is_set():
                return
            logger.info("Kraken WS reconnecting in %ds", delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RECONNECT_DELAY_MAX)

    def _handle_spot_message(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return

        channel = msg.get("channel")
        if channel == "ticker":
            self._handle_spot_ticker_message(msg)
            return
        if channel != "ohlc":
            return
        if msg.get("type") not in ("snapshot", "update"):
            return

        data = msg.get("data")
        if not data:
            return

        d = data[0]
        interval_begin = d.get("interval_begin", "")
        bar = {
            "open_time": _iso_to_ms(interval_begin),
            "open": float(d["open"]),
            "high": float(d["high"]),
            "low": float(d["low"]),
            "close": float(d["close"]),
            "volume": float(d["volume"]),
        }

        with self._lock:
            old_price = self._current_price
            if self.live_price_mode != "book_mid":
                self._current_price = bar["close"]

            if interval_begin != self._live_interval_begin:
                if self._live_bar is not None:
                    prev = self._live_bar
                    if not self._bars or self._bars[-1]["open_time"] != prev["open_time"]:
                        self._bars.append(prev)
                self._live_interval_begin = interval_begin

            self._live_bar = bar

        if (
            self.live_price_mode != "book_mid"
            and self._on_price_update
            and bar["close"] != old_price
        ):
            self._on_price_update(bar["close"])

    def _handle_spot_ticker_message(self, msg: dict) -> None:
        if msg.get("type") not in ("snapshot", "update"):
            return
        data = msg.get("data")
        if not data:
            return

        d = data[0]
        try:
            bid = float(d["bid"])
            ask = float(d["ask"])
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

    def _handle_futures_message(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return

        feed = msg.get("feed")
        if feed in ("book_snapshot", "book"):
            self._handle_futures_book_message(msg)
            return
        if feed != "ticker":
            return
        if msg.get("product_id") != self._futures_product_id:
            return

        price = msg.get("last")
        if price is None:
            price = msg.get("markPrice")
        if price is None:
            return

        bar_time_ms = (int(msg.get("time", int(time.time() * 1000))) // 60000) * 60000
        price_f = float(price)
        volume = float(msg.get("volume", 0.0))

        with self._lock:
            old_price = self._current_price
            if self.live_price_mode != "book_mid":
                self._current_price = price_f

            if self._live_bar is None or self._live_bar["open_time"] != bar_time_ms:
                if self._live_bar is not None:
                    prev = self._live_bar
                    if not self._bars or self._bars[-1]["open_time"] != prev["open_time"]:
                        self._bars.append(prev)
                self._live_interval_begin = str(bar_time_ms)
                self._live_bar = {
                    "open_time": bar_time_ms,
                    "open": price_f,
                    "high": price_f,
                    "low": price_f,
                    "close": price_f,
                    "volume": volume,
                }
            else:
                self._live_bar["high"] = max(self._live_bar["high"], price_f)
                self._live_bar["low"] = min(self._live_bar["low"], price_f)
                self._live_bar["close"] = price_f
                self._live_bar["volume"] = volume

        if (
            self.live_price_mode != "book_mid"
            and self._on_price_update
            and price_f != old_price
        ):
            self._on_price_update(price_f)

    def _handle_futures_book_message(self, msg: dict) -> None:
        if msg.get("product_id") != self._futures_product_id:
            return

        with self._lock:
            old_price = self._current_price

            if msg.get("feed") == "book_snapshot":
                self._futures_bids = _levels_from_snapshot(msg.get("bids", []))
                self._futures_asks = _levels_from_snapshot(msg.get("asks", []))
            else:
                try:
                    side = msg["side"]
                    price = float(msg["price"])
                    qty = float(msg["qty"])
                except (KeyError, TypeError, ValueError):
                    return
                if side == "buy":
                    levels = self._futures_bids
                elif side == "sell":
                    levels = self._futures_asks
                else:
                    return
                if qty <= 0:
                    levels.pop(price, None)
                else:
                    levels[price] = qty

            bid = max(self._futures_bids) if self._futures_bids else math.nan
            ask = min(self._futures_asks) if self._futures_asks else math.nan
            mid = _valid_midpoint(bid, ask)
            if mid is None:
                return
            self._current_price = mid

        if self._on_price_update and mid != old_price:
            self._on_price_update(mid)

    def _bootstrap_rest(self) -> None:
        if self.use_futures:
            self._bootstrap_futures_rest()
            return

        logger.info("Bootstrapping %d 1m bars from Kraken REST", self.buffer_minutes)
        since = int(time.time()) - self.buffer_minutes * 60

        try:
            resp = requests.get(
                KRAKEN_REST_URL,
                params={"pair": self._rest_pair, "interval": 1, "since": since},
                timeout=15,
            )
            resp.raise_for_status()
            result = resp.json()
            if result.get("error"):
                logger.error("Kraken REST bootstrap error: %s", result["error"])
                self._ready.set()
                return

            data = next((v for k, v in result["result"].items() if k != "last"), None)
            if not data:
                logger.error("Kraken bootstrap: no data in response")
                self._ready.set()
                return

            logger.info("Bootstrap OK: %d bars from Kraken REST", len(data))
            with self._lock:
                for row in data[:-1]:
                    self._bars.append(_parse_rest_bar(row))
                self._current_price = float(data[-1][4])

            self._ready.set()
            logger.info("Bootstrap complete. buf=%d spot=%.2f", len(self._bars), self._current_price)
        except Exception as exc:
            logger.error("Kraken REST bootstrap failed: %s", exc)
            self._ready.set()

    def _bootstrap_futures_rest(self) -> None:
        logger.info(
            "Bootstrapping %d synthetic 1m bars from Kraken Futures history for %s",
            self.buffer_minutes,
            self._futures_product_id,
        )
        end_ms = int(time.time() * 1000)
        since_ms = end_ms - self.buffer_minutes * 60 * 1000

        try:
            resp = requests.get(
                KRAKEN_FUTURES_HISTORY_URL,
                params={"symbol": self._futures_product_id, "from": since_ms, "to": end_ms},
                timeout=15,
            )
            resp.raise_for_status()
            payload = resp.json()
            history = payload.get("history") or payload.get("elements") or []
            bars = _aggregate_futures_history(history)

            if not bars:
                logger.error("Kraken Futures bootstrap: no history for %s", self._futures_product_id)
                self._ready.set()
                return

            with self._lock:
                for bar in bars[:-1]:
                    self._bars.append(bar)
                self._live_bar = bars[-1]
                self._live_interval_begin = str(bars[-1]["open_time"])
                self._current_price = bars[-1]["close"]

            self._ready.set()
            logger.info(
                "Kraken Futures bootstrap complete. buf=%d spot=%.2f",
                len(self._bars),
                self._current_price,
            )
        except Exception as exc:
            logger.error("Kraken Futures bootstrap failed: %s", exc)
            self._ready.set()

    def _fetch_futures_history(self, market_start_ts: int) -> list[dict]:
        target_ms = market_start_ts * 1000
        start_ms = target_ms - 120_000
        end_ms = target_ms + 90_000
        resp = requests.get(
            KRAKEN_FUTURES_HISTORY_URL,
            params={"symbol": self._futures_product_id, "from": start_ms, "to": end_ms},
            timeout=10,
        )
        resp.raise_for_status()
        payload = resp.json()
        history = payload.get("history") or payload.get("elements") or []
        return _aggregate_futures_history(history)


def _parse_rest_bar(row: list) -> dict:
    return {
        "open_time": int(row[0]) * 1000,
        "open": float(row[1]),
        "high": float(row[2]),
        "low": float(row[3]),
        "close": float(row[4]),
        "volume": float(row[6]),
    }


def _levels_from_snapshot(levels: list[dict]) -> dict[float, float]:
    out: dict[float, float] = {}
    for level in levels:
        try:
            price = float(level["price"])
            qty = float(level["qty"])
        except (KeyError, TypeError, ValueError):
            continue
        if price > 0 and qty > 0:
            out[price] = qty
    return out


def _valid_midpoint(bid: float, ask: float) -> Optional[float]:
    if not (math.isfinite(bid) and math.isfinite(ask)):
        return None
    if bid <= 0 or ask <= 0 or bid > ask:
        return None
    return (bid + ask) / 2.0
