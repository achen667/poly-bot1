"""
state/reconciler.py — User-channel WS subscriber and source of truth.

Maintains the authoritative in-memory state of:
  - Open orders (by order_id)
  - Filled quantity per order
  - Current position per token

The reconciler is the ONLY component that mutates this state.
The order manager reads from it via lock-free snapshot reads.

User channel WebSocket:
  Endpoint: wss://ws-subscriptions-clob.polymarket.com/ws/user
  Auth: {"auth": {"apiKey": ..., "secret": ..., "passphrase": ...}, "type": "user"}
  Events: ORDER (PLACEMENT/UPDATE/CANCELLATION), TRADE (MATCHED/MINED/CONFIRMED/FAILED)
  Heartbeat: client sends PING every 10s
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Optional

import websockets
import websockets.exceptions

logger = logging.getLogger(__name__)

_RECONNECT_DELAY_MAX = 60
_PING_INTERVAL = 10  # seconds


@dataclass
class LiveOrder:
    order_id: str
    token_id: str
    side: str
    price: float
    original_size: float
    size_matched: float
    status: str  # LIVE, MATCHED, CANCELED
    order_type: str  # GTC, GTD, FOK


@dataclass
class ReconcilerState:
    """
    Immutable snapshot of the reconciler's state.
    Swapped atomically — readers never hold a lock.
    """
    open_orders: dict[str, LiveOrder] = field(default_factory=dict)
    positions: dict[str, float] = field(default_factory=dict)  # token_id -> net position
    last_update_ts: float = 0.0


class Reconciler:
    """
    Subscribes to the Polymarket user channel WS.
    Maintains the single source of truth for order/position state.
    """

    def __init__(
        self,
        user_ws_url: str,
        api_key: str,
        api_secret: str,
        api_passphrase: str,
        condition_ids: Optional[list[str]] = None,
    ) -> None:
        self._ws_url = user_ws_url
        self._api_key = api_key
        self._api_secret = api_secret
        self._api_passphrase = api_passphrase
        self._condition_ids = condition_ids or []

        # State — swapped atomically via reference assignment
        self._state = ReconcilerState()

        self._stop_event = asyncio.Event()
        self._connected = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    @property
    def state(self) -> ReconcilerState:
        """Lock-free read of current state snapshot."""
        return self._state

    def get_open_order_ids(self, token_id: str = "") -> list[str]:
        """Get IDs of all open orders, optionally filtered by token."""
        s = self._state
        if token_id:
            return [oid for oid, o in s.open_orders.items()
                    if o.token_id == token_id and o.status == "LIVE"]
        return [oid for oid, o in s.open_orders.items() if o.status == "LIVE"]

    def get_all_open_order_ids(self) -> list[str]:
        """Get all open order IDs across all tokens."""
        return [oid for oid, o in self._state.open_orders.items() if o.status == "LIVE"]

    def get_position(self, token_id: str) -> float:
        return self._state.positions.get(token_id, 0.0)

    def get_open_order_count(self) -> int:
        return sum(1 for o in self._state.open_orders.values() if o.status == "LIVE")

    def set_condition_ids(self, condition_ids: list[str]) -> None:
        self._condition_ids = condition_ids

    def seed_from_rest(self, open_orders: list[dict]) -> None:
        """Seed state from REST API response (called before WS connects)."""
        new_state = ReconcilerState()
        for order in open_orders:
            oid = order.get("id", "")
            if not oid:
                continue
            new_state.open_orders[oid] = LiveOrder(
                order_id=oid,
                token_id=order.get("asset_id", ""),
                side=order.get("side", ""),
                price=float(order.get("price", 0)),
                original_size=float(order.get("original_size", 0)),
                size_matched=float(order.get("size_matched", 0)),
                status=order.get("status", "LIVE"),
                order_type=order.get("type", "GTC"),
            )
        new_state.last_update_ts = time.monotonic()
        self._state = new_state
        logger.info("Reconciler seeded with %d open orders from REST",
                     len(new_state.open_orders))

    async def start(self) -> None:
        self._stop_event.clear()
        self._task = asyncio.create_task(self._ws_loop(), name="user-ws-reconciler")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def wait_ready(self, timeout: float = 20.0) -> bool:
        try:
            await asyncio.wait_for(self._connected.wait(), timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def _build_sub_message(self) -> str:
        msg = {
            "auth": {
                "apiKey": self._api_key,
                "secret": self._api_secret,
                "passphrase": self._api_passphrase,
            },
            "type": "user",
        }
        if self._condition_ids:
            msg["markets"] = self._condition_ids
        return json.dumps(msg)

    async def _ws_loop(self) -> None:
        delay = 1
        while not self._stop_event.is_set():
            logger.info("Connecting user channel WS: %s", self._ws_url)
            try:
                async with websockets.connect(
                    self._ws_url, ping_interval=None  # we manage our own PING
                ) as ws:
                    sub = self._build_sub_message()
                    await ws.send(sub)
                    logger.info("User WS subscribed (markets=%d)", len(self._condition_ids))
                    self._connected.set()
                    delay = 1

                    # Start ping task
                    ping_task = asyncio.create_task(self._ping_loop(ws))

                    try:
                        async for raw in ws:
                            if self._stop_event.is_set():
                                return
                            if raw == "PONG":
                                continue
                            self._handle_message(raw)
                    finally:
                        ping_task.cancel()
                        try:
                            await ping_task
                        except asyncio.CancelledError:
                            pass

            except (websockets.exceptions.ConnectionClosed,
                    websockets.exceptions.WebSocketException) as exc:
                logger.warning("User WS closed: %s", exc)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.error("User WS error: %s", exc)

            if self._stop_event.is_set():
                return
            logger.info("User WS reconnecting in %ds", delay)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                return
            except asyncio.TimeoutError:
                pass
            delay = min(delay * 2, _RECONNECT_DELAY_MAX)

    async def _ping_loop(self, ws) -> None:
        try:
            while True:
                await asyncio.sleep(_PING_INTERVAL)
                await ws.send("PING")
        except (asyncio.CancelledError, websockets.exceptions.ConnectionClosed):
            pass

    def _handle_message(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except Exception:
            return

        items = msg if isinstance(msg, list) else [msg]
        for item in items:
            event_type = item.get("event_type", "")
            if event_type == "order":
                self._handle_order_event(item)
            elif event_type == "trade":
                self._handle_trade_event(item)

    def _handle_order_event(self, msg: dict) -> None:
        """Handle ORDER events: PLACEMENT, UPDATE, CANCELLATION."""
        order_id = msg.get("id", "")
        event_subtype = msg.get("type", "")  # PLACEMENT, UPDATE, CANCELLATION

        # Copy-on-write: create new state dict
        new_orders = dict(self._state.open_orders)
        new_positions = dict(self._state.positions)

        if event_subtype == "PLACEMENT":
            new_orders[order_id] = LiveOrder(
                order_id=order_id,
                token_id=msg.get("asset_id", ""),
                side=msg.get("side", ""),
                price=float(msg.get("price", 0)),
                original_size=float(msg.get("original_size", 0)),
                size_matched=float(msg.get("size_matched", 0)),
                status="LIVE",
                order_type=msg.get("order_type", "GTC"),
            )
            logger.debug("Order PLACEMENT: %s %s @ %.4f",
                         msg.get("side"), order_id[:8], float(msg.get("price", 0)))

        elif event_subtype == "UPDATE":
            if order_id in new_orders:
                order = new_orders[order_id]
                new_orders[order_id] = LiveOrder(
                    order_id=order.order_id,
                    token_id=order.token_id,
                    side=order.side,
                    price=order.price,
                    original_size=order.original_size,
                    size_matched=float(msg.get("size_matched", order.size_matched)),
                    status=msg.get("status", order.status),
                    order_type=order.order_type,
                )

        elif event_subtype == "CANCELLATION":
            if order_id in new_orders:
                del new_orders[order_id]
            logger.debug("Order CANCELLATION: %s", order_id[:8])

        self._state = ReconcilerState(
            open_orders=new_orders,
            positions=new_positions,
            last_update_ts=time.monotonic(),
        )

    def _handle_trade_event(self, msg: dict) -> None:
        """Handle TRADE events — update position on CONFIRMED status."""
        status = msg.get("status", "")
        if status != "CONFIRMED":
            return

        token_id = msg.get("asset_id", "")
        side = msg.get("side", "")
        size = float(msg.get("size", 0))
        price = float(msg.get("price", 0))
        trader_side = msg.get("trader_side", "")

        new_positions = dict(self._state.positions)
        new_orders = dict(self._state.open_orders)

        # Update position
        current_pos = new_positions.get(token_id, 0.0)
        if side == "BUY":
            new_positions[token_id] = current_pos + size
        elif side == "SELL":
            new_positions[token_id] = current_pos - size

        # Update matched size on the order
        order_id = msg.get("taker_order_id", "")
        if order_id in new_orders:
            order = new_orders[order_id]
            new_matched = order.size_matched + size
            if new_matched >= order.original_size:
                del new_orders[order_id]
            else:
                new_orders[order_id] = LiveOrder(
                    order_id=order.order_id,
                    token_id=order.token_id,
                    side=order.side,
                    price=order.price,
                    original_size=order.original_size,
                    size_matched=new_matched,
                    status=order.status,
                    order_type=order.order_type,
                )

        # Also check maker_orders
        for maker in msg.get("maker_orders", []):
            maker_oid = maker.get("order_id", "")
            matched_amount = float(maker.get("matched_amount", 0))
            if maker_oid in new_orders:
                order = new_orders[maker_oid]
                new_matched = order.size_matched + matched_amount
                if new_matched >= order.original_size:
                    del new_orders[maker_oid]
                else:
                    new_orders[maker_oid] = LiveOrder(
                        order_id=order.order_id,
                        token_id=order.token_id,
                        side=order.side,
                        price=order.price,
                        original_size=order.original_size,
                        size_matched=new_matched,
                        status=order.status,
                        order_type=order.order_type,
                    )

        self._state = ReconcilerState(
            open_orders=new_orders,
            positions=new_positions,
            last_update_ts=time.monotonic(),
        )

        logger.info("Trade CONFIRMED: %s %s %.1f @ %.4f token=%.8s… pos=%.1f",
                     trader_side, side, size, price, token_id,
                     new_positions.get(token_id, 0.0))
