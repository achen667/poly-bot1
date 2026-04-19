"""
risk/limits.py — Risk checks and kill switch.

Hot path rules:
  - kill_switch_active is a plain bool read — no I/O
  - A separate low-frequency background task polls the kill-switch file
    and flips the in-memory flag
  - Risk checks are O(1) dict lookups — no locks across awaits
"""
from __future__ import annotations

import asyncio
import logging
import os
from typing import Optional

from ..config import RiskConfig

logger = logging.getLogger(__name__)


class RiskManager:
    """
    Enforces:
      - Max position per token (reject new bids if cap reached)
      - Max open orders (reject new orders if cap reached)
      - Kill switch (cancel all + halt if file exists)
    """

    def __init__(self, config: RiskConfig) -> None:
        self.config = config
        self.kill_switch_active: bool = False
        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        """Start background kill-switch poller."""
        self._stop_event.clear()
        # Check once at startup
        self.kill_switch_active = os.path.exists(self.config.kill_switch_file)
        if self.kill_switch_active:
            logger.warning("KILL SWITCH ACTIVE at startup: %s", self.config.kill_switch_file)
        self._task = asyncio.create_task(self._poll_kill_switch(), name="kill-switch-poller")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    def check_can_place(
        self,
        token_id: str,
        side: str,
        size: float,
        current_position: float,
        open_order_count: int,
    ) -> tuple[bool, str]:
        """
        Fast risk check — no I/O. Returns (allowed, reason).
        Called from the decision loop before dispatching place intents.
        """
        if self.kill_switch_active:
            return False, "kill switch active"

        if open_order_count >= self.config.max_open_orders:
            return False, f"max open orders reached ({open_order_count})"

        # For BUY orders, check if adding `size` would exceed position cap
        if side == "BUY":
            projected = current_position + size
            if projected > self.config.max_position_per_token:
                return False, (f"position cap: current={current_position:.1f} "
                               f"+ size={size:.1f} > max={self.config.max_position_per_token}")

        return True, ""

    async def _poll_kill_switch(self) -> None:
        """Low-frequency poller — checks kill-switch file every 2 seconds."""
        while not self._stop_event.is_set():
            try:
                was_active = self.kill_switch_active
                self.kill_switch_active = os.path.exists(self.config.kill_switch_file)

                if self.kill_switch_active and not was_active:
                    logger.warning("KILL SWITCH ACTIVATED: %s", self.config.kill_switch_file)
                elif not self.kill_switch_active and was_active:
                    logger.info("Kill switch deactivated: %s removed", self.config.kill_switch_file)
            except Exception as exc:
                logger.error("Kill switch poll error: %s", exc)

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=2.0)
                return
            except asyncio.TimeoutError:
                pass
