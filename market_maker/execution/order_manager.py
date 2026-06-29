"""
execution/order_manager.py — Diffs desired vs live orders, dispatches cancel/place intents.

Hot path rules:
  - No blocking I/O on the decision path
  - Cancel/place intents are dispatched via asyncio.create_task (fire-and-don't-await)
  - State is read from the reconciler via lock-free snapshot
  - Logging is async (uses QueueHandler)

Cancel-first semantics:
  1. On every meaningful fair-value change: cancel all live orders first
  2. Then compute and place new quotes
  3. New orders placed independently of cancel confirmation
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Optional

from ..strategy.quoter import DesiredQuote, QuoteDecision
from ..utils.logging import CancelToBBODebugTracker
from .clob_wrapper import ClobClientWrapper

logger = logging.getLogger(__name__)


@dataclass
class OrderIntent:
    """An order to be placed."""
    token_id: str
    side: str
    price: float
    size: float
    tick_size: str
    neg_risk: bool
    timestamp: float = field(default_factory=time.monotonic)


@dataclass
class CancelIntent:
    """A cancel command."""
    order_ids: list[str]
    timestamp: float = field(default_factory=time.monotonic)


class OrderManager:
    """
    Manages the lifecycle of orders on the hot path.

    Decision flow (triggered by fair-value update):
      1. Read live orders from reconciler state
      2. Cancel all live orders (fire-and-forget)
      3. Compute desired quotes via quoter
      4. Place new orders (fire-and-forget)

    Cancel and place are handled by dedicated async sender tasks
    consuming from bounded queues.
    """

    def __init__(
        self,
        clob: ClobClientWrapper,
        dry_run: bool = True,
        cancel_to_bbo_debug: Optional[CancelToBBODebugTracker] = None,
    ) -> None:
        self.clob = clob
        self.dry_run = dry_run
        self._cancel_to_bbo_debug = cancel_to_bbo_debug

        # Bounded queues for order/cancel intents
        self._place_queue: asyncio.Queue[OrderIntent] = asyncio.Queue(maxsize=100)
        self._cancel_queue: asyncio.Queue[CancelIntent] = asyncio.Queue(maxsize=100)

        # Latency tracking
        self._cancel_latencies: list[float] = []
        self._place_latencies: list[float] = []

        self._sender_task: Optional[asyncio.Task] = None
        self._canceller_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()

    async def start(self) -> None:
        self._stop_event.clear()
        self._sender_task = asyncio.create_task(
            self._place_sender_loop(), name="order-sender"
        )
        self._canceller_task = asyncio.create_task(
            self._cancel_sender_loop(), name="order-canceller"
        )

    async def stop(self) -> None:
        self._stop_event.set()
        for task in (self._sender_task, self._canceller_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    def dispatch_cancels(
        self,
        order_ids: list[str],
        fv_update_ts: float,
        token_ids: Optional[list[str]] = None,
    ) -> None:
        """
        Fire cancel intent — non-blocking, called from decision loop.
        fv_update_ts is the monotonic timestamp of the fair-value update
        that triggered this cancel (for latency tracking).
        """
        if not order_ids:
            return
        intent = CancelIntent(order_ids=order_ids, timestamp=fv_update_ts)
        try:
            self._cancel_queue.put_nowait(intent)
            if self._cancel_to_bbo_debug is not None:
                signal_ts_ns = time.monotonic_ns()
                for token_id in set(token_ids or []):
                    self._cancel_to_bbo_debug.record_cancel_signal(
                        token_id, signal_ts_ns
                    )
        except asyncio.QueueFull:
            logger.warning("Cancel queue full — dropping cancel intent for %d orders",
                           len(order_ids))

    def dispatch_orders(self, quotes: list[DesiredQuote], tick_size: str,
                        neg_risk: bool, fv_update_ts: float) -> None:
        """
        Fire place intents — non-blocking, called from decision loop.
        """
        for q in quotes:
            intent = OrderIntent(
                token_id=q.token_id,
                side=q.side,
                price=q.price,
                size=q.size,
                tick_size=tick_size,
                neg_risk=neg_risk,
                timestamp=fv_update_ts,
            )
            try:
                self._place_queue.put_nowait(intent)
            except asyncio.QueueFull:
                logger.warning("Place queue full — dropping order intent: %s %.4f",
                               q.side, q.price)

    def get_and_reset_latencies(self) -> tuple[list[float], list[float]]:
        """Return and reset latency samples. Called by metrics task."""
        cancel_lats = self._cancel_latencies
        place_lats = self._place_latencies
        self._cancel_latencies = []
        self._place_latencies = []
        return cancel_lats, place_lats

    async def _cancel_sender_loop(self) -> None:
        """Dedicated task: consumes cancel intents, executes via CLOB."""
        while not self._stop_event.is_set():
            try:
                intent = await asyncio.wait_for(
                    self._cancel_queue.get(), timeout=1.0
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                return

            dispatch_latency = time.monotonic() - intent.timestamp
            self._cancel_latencies.append(dispatch_latency)

            if self.dry_run:
                logger.info("[DRY RUN] Would cancel %d orders: %s",
                            len(intent.order_ids),
                            [oid[:8] + "…" for oid in intent.order_ids])
                continue

            try:
                if len(intent.order_ids) == 1:
                    await self.clob.cancel_order(intent.order_ids[0])
                else:
                    await self.clob.cancel_orders(intent.order_ids)
            except Exception as exc:
                logger.error("Cancel failed: %s", exc)

    async def _place_sender_loop(self) -> None:
        """Dedicated task: consumes place intents, signs + POSTs via CLOB."""
        while not self._stop_event.is_set():
            try:
                intent = await asyncio.wait_for(
                    self._place_queue.get(), timeout=1.0
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                return

            dispatch_latency = time.monotonic() - intent.timestamp
            self._place_latencies.append(dispatch_latency)

            if self.dry_run:
                logger.info(
                    "[DRY RUN] Would place %s %s @ %.4f x %.1f (tick=%s neg_risk=%s)",
                    intent.side, intent.token_id[:8] + "…",
                    intent.price, intent.size, intent.tick_size, intent.neg_risk,
                )
                continue

            try:
                await self.clob.create_and_post_limit_order(
                    token_id=intent.token_id,
                    price=intent.price,
                    size=intent.size,
                    side=intent.side,
                    tick_size=intent.tick_size,
                    neg_risk=intent.neg_risk,
                )
            except Exception as exc:
                logger.error("Place order failed: %s @ %.4f — %s",
                             intent.side, intent.price, exc)
