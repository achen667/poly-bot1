"""
pricing/engine.py — Async pricing engine for one market.

Reacts to Binance price updates AND Polymarket book updates in real time.
On any data change, re-ticks the vol model and pushes fair_value to the
decision loop via an async queue (bounded, drop-oldest).
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from ..config import MarketSpec
from .polymarket_feed import PolymarketFeed, OrderbookSnapshot
from .realtime_model import RealtimeVolModel
from .vol_estimator import MultiScaleEWMAVol
from .vol_model_core import SECONDS_PER_YEAR, VolModelParams
from .market_discovery import (
    MarketInfo,
    current_market_slug_ts,
    next_market_slug_ts,
    wait_for_market,
)

logger = logging.getLogger(__name__)

STATE_FILE = "state.json"


@dataclass
class FairValueUpdate:
    """Pushed to the decision loop on every meaningful tick."""
    market_slug: str
    yes_token_id: str
    no_token_id: str
    condition_id: str
    neg_risk: bool
    fair_value: float       # model price for YES token in [0, 1]
    sigma: float            # EWMA annualized vol
    spot: float             # current BTC price
    timestamp: float        # time.monotonic() when computed
    seconds_to_expiry: int
    current_iv: Optional[float] = None  # smoothed implied vol from current Polymarket price
    vol_state: dict = field(default_factory=dict)
    is_spiking: bool = False


class PricingEngine:
    """
    Manages the full lifecycle of pricing for one market:
      - discovers active market slot
      - runs adaptive vol model
      - pushes FairValueUpdate on every data change
      - auto-rolls to next slot at expiry
    """

    def __init__(
        self,
        spec: MarketSpec,
        price_feed,  # BinanceFeed | KrakenFeed — same interface
        poly_feed: PolymarketFeed,
        vol_estimator: MultiScaleEWMAVol,
        fv_queue: asyncio.Queue,
        gamma_api_base: str = "https://gamma-api.polymarket.com",
        dashboard_state: Optional[Any] = None,
    ) -> None:
        self.spec = spec
        self.price_feed = price_feed
        self.poly = poly_feed
        self.vol_estimator = vol_estimator
        self.fv_queue = fv_queue
        self.gamma_api_base = gamma_api_base
        self.dashboard = dashboard_state

        self.market: Optional[MarketInfo] = None
        self.model: Optional[RealtimeVolModel] = None
        self.params: Optional[VolModelParams] = None
        self._last_fv: float = math.nan
        self._update_pending = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    async def start(self) -> None:
        self.params = VolModelParams.from_json(self.spec.params_file)
        self._loop = asyncio.get_running_loop()
        self._stop_event.clear()
        self._task = asyncio.create_task(
            self._run(), name=f"pricing-{self.spec.crypto}-{self.spec.interval}"
        )

    async def stop(self) -> None:
        self._stop_event.set()
        self._update_pending.set()  # unblock any wait
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    def notify_data_change(self, token_id: str = "") -> None:
        """Called by feed callbacks from their own threads. Thread-safe."""
        loop = self._loop
        if loop is not None and loop.is_running():
            loop.call_soon_threadsafe(self._update_pending.set)
        else:
            # Fallback: direct set if loop not yet running (shouldn't happen)
            self._update_pending.set()

    async def _run(self) -> None:
        await self._init_market()

        while not self._stop_event.is_set():
            # Wait for a data update signal or timeout (watchdog resync)
            try:
                await asyncio.wait_for(self._update_pending.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pass
            self._update_pending.clear()

            if self._stop_event.is_set():
                return

            now_ts = int(time.time())

            # Market roll check
            if self.market and now_ts >= self.market.end_ts:
                await self._roll_market()
                continue

            if self.model is None or self.market is None:
                continue

            self._compute_and_push(now_ts)

    def _compute_and_push(self, now_ts: int) -> None:
        """Pure in-memory computation — safe for hot path."""
        spot = self.price_feed.current_price
        yes_mid = self.poly.get_mid(self.market.yes_token_id)
        seconds_to_expiry = max(0, self.market.end_ts - now_ts)
        tau_years = seconds_to_expiry / SECONDS_PER_YEAR
        sigma_estimate = self.vol_estimator.sigma_for_tau(tau_years)

        sigma, model_price = self.model.tick(now_ts, spot, sigma_estimate, yes_mid)
        current_iv = self.model.terminal_iv

        if not math.isfinite(model_price):
            return

        update = FairValueUpdate(
            market_slug=self.market.slug,
            yes_token_id=self.market.yes_token_id,
            no_token_id=self.market.no_token_id,
            condition_id=self.market.condition_id,
            neg_risk=self.market.neg_risk,
            fair_value=model_price,
            sigma=sigma,
            spot=spot,
            timestamp=time.monotonic(),
            seconds_to_expiry=seconds_to_expiry,
            current_iv=current_iv,
            vol_state=self.vol_estimator.state_dict(),
            is_spiking=self.vol_estimator.is_spiking,
        )
        if self.dashboard is not None:
            self.dashboard.record_fair_value(update)

        # Bounded queue, drop oldest if full
        if self.fv_queue.full():
            try:
                self.fv_queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            self.fv_queue.put_nowait(update)
        except asyncio.QueueFull:
            pass

    async def _init_market(self) -> None:
        slug_ts = current_market_slug_ts(self.spec.base_ts, self.spec.interval_seconds)
        state = _load_state()
        prev_iv = state.get(self.spec.state_key, {}).get("prev_iv_terminal")

        self.market = await wait_for_market(
            self.spec.crypto, self.spec.interval, self.spec.interval_seconds,
            slug_ts, self.gamma_api_base,
        )

        # Fetch strike
        strike = self.price_feed.get_strike_at(self.market.start_ts)
        if strike is None:
            strike = await asyncio.to_thread(self.price_feed.fetch_strike_rest, self.market.start_ts)
        self.market.strike = strike

        self.model = RealtimeVolModel(
            params=self.params,
            market_start_ts=self.market.start_ts,
            market_end_ts=self.market.end_ts,
            K=strike,
            prev_iv_terminal=prev_iv,
        )

        self.poly.add_tokens(self.market.yes_token_id, self.market.no_token_id)
        if self.dashboard is not None:
            self.dashboard.register_active_market(
                key=self.spec.state_key,
                slug=self.market.slug,
                condition_id=self.market.condition_id,
                yes_token_id=self.market.yes_token_id,
                no_token_id=self.market.no_token_id,
                neg_risk=self.market.neg_risk,
            )
        logger.info("Pricing engine monitoring: %s", self.market.slug)

    async def _roll_market(self) -> None:
        # Save terminal IV
        if self.model:
            term_iv = self.model.terminal_iv
            if term_iv is not None and math.isfinite(term_iv):
                state = _load_state()
                if self.spec.state_key not in state:
                    state[self.spec.state_key] = {}
                state[self.spec.state_key]["prev_iv_terminal"] = term_iv
                _save_state(state)
                logger.info("[%s] Terminal IV=%.4f saved.", self.market.slug, term_iv)

        old_yes = self.market.yes_token_id
        old_no = self.market.no_token_id

        next_ts = next_market_slug_ts(self.spec.interval_seconds, self.market.start_ts)
        state = _load_state()
        prev_iv = state.get(self.spec.state_key, {}).get("prev_iv_terminal")

        logger.info("[%s] Expired → rolling to slug_ts=%d", self.market.slug, next_ts)

        try:
            self.market = await wait_for_market(
                self.spec.crypto, self.spec.interval, self.spec.interval_seconds,
                next_ts, self.gamma_api_base,
            )
        except Exception as exc:
            logger.error("Roll failed: %s", exc)
            return

        strike = self.price_feed.get_strike_at(self.market.start_ts)
        if strike is None:
            strike = await asyncio.to_thread(self.price_feed.fetch_strike_rest, self.market.start_ts)
        self.market.strike = strike

        self.model = RealtimeVolModel(
            params=self.params,
            market_start_ts=self.market.start_ts,
            market_end_ts=self.market.end_ts,
            K=strike,
            prev_iv_terminal=prev_iv,
        )

        self.poly.replace_tokens(
            old_ids=[old_yes, old_no],
            new_ids=[self.market.yes_token_id, self.market.no_token_id],
        )
        if self.dashboard is not None:
            self.dashboard.register_active_market(
                key=self.spec.state_key,
                slug=self.market.slug,
                condition_id=self.market.condition_id,
                yes_token_id=self.market.yes_token_id,
                no_token_id=self.market.no_token_id,
                neg_risk=self.market.neg_risk,
            )
        self._last_fv = math.nan
        logger.info("Now monitoring: %s", self.market.slug)


def _load_state() -> dict:
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def _save_state(state: dict) -> None:
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)
