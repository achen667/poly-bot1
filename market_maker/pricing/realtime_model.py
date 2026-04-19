"""
realtime_model.py — Stateful real-time adaptive vol model.

Pure computation — call tick() with fresh data, get back (sigma, fair_value).
No I/O, no async. Safe to call from the hot path.
"""
from __future__ import annotations

import math
import logging
from typing import Optional

from .vol_model_core import (
    SECONDS_PER_YEAR,
    VolModelParams,
    binary_yes_probability,
    implied_vol,
)

logger = logging.getLogger(__name__)


class RealtimeVolModel:
    def __init__(
        self,
        params: VolModelParams,
        market_start_ts: int,
        market_end_ts: int,
        K: float,
        prev_iv_terminal: Optional[float] = None,
    ) -> None:
        self.params = params
        self.market_start_ts = market_start_ts
        self.market_end_ts = market_end_ts
        self.K = K

        self._iv_ewma: Optional[float] = None
        self._last_sigma_gk: Optional[float] = None
        self._prev_iv = prev_iv_terminal
        self._iv_ewma_halflife = params.iv_ewma_halflife
        self._last_tick_ts: Optional[int] = None

        logger.info(
            "RealtimeVolModel init: K=%.4f start=%d end=%d prev_iv=%.4f",
            K, market_start_ts, market_end_ts,
            prev_iv_terminal if prev_iv_terminal else float("nan"),
        )

    def tick(
        self,
        now_ts: int,
        spot: float,
        sigma_gk: float,
        poly_mid: float,
    ) -> tuple[float, float]:
        """Update model state and return (sigma_final, model_price_yes)."""
        if math.isfinite(sigma_gk):
            self._last_sigma_gk = sigma_gk
        effective_sigma_gk = self._last_sigma_gk if self._last_sigma_gk else math.nan

        # Seed IV EWMA on first tick
        if self._iv_ewma is None:
            if self._prev_iv is not None and math.isfinite(self._prev_iv):
                seed = (
                    self.params.iv_carry_weight * self._prev_iv
                    + (1 - self.params.iv_carry_weight)
                    * (effective_sigma_gk if math.isfinite(effective_sigma_gk) else 1.0)
                )
            else:
                seed = effective_sigma_gk if math.isfinite(effective_sigma_gk) else 1.0
            self._iv_ewma = seed

        # Extract raw IV from poly_mid
        seconds_to_expiry = max(0, self.market_end_ts - now_ts)
        tau = seconds_to_expiry / SECONDS_PER_YEAR

        sigma_iv_raw = math.nan
        if (
            math.isfinite(poly_mid)
            and 0 < poly_mid < 1
            and seconds_to_expiry > self.params.iv_cutoff_seconds
        ):
            sigma_iv_raw = implied_vol(poly_mid, spot, self.K, tau)

        # Update IV EWMA (time-weighted alpha)
        if self._last_tick_ts is not None and math.isfinite(sigma_iv_raw):
            dt = max(1, now_ts - self._last_tick_ts)
            ewma_alpha = 1.0 - math.exp(-math.log(2) * dt / self._iv_ewma_halflife)
            self._iv_ewma = ewma_alpha * sigma_iv_raw + (1 - ewma_alpha) * self._iv_ewma
        elif math.isfinite(sigma_iv_raw):
            ewma_alpha = 1.0 - math.exp(-math.log(2) / self._iv_ewma_halflife)
            self._iv_ewma = ewma_alpha * sigma_iv_raw + (1 - ewma_alpha) * self._iv_ewma

        self._last_tick_ts = now_ts

        # Adaptive blend
        t_elapsed = now_ts - self.market_start_ts
        alpha = math.exp(-t_elapsed / self.params.blend_halflife)

        if not math.isfinite(effective_sigma_gk):
            sigma_final = math.nan
        else:
            sigma_raw = alpha * effective_sigma_gk + (1 - alpha) * self._iv_ewma
            sigma_final = max(self.params.sigma_floor,
                              min(self.params.sigma_cap, sigma_raw))

        # BS binary price
        if math.isfinite(sigma_final) and math.isfinite(spot) and tau > 0:
            model_price = binary_yes_probability(spot, self.K, sigma_final, tau)
        elif tau <= 0:
            model_price = float(spot > self.K)
        else:
            model_price = math.nan

        return sigma_final, model_price

    @property
    def terminal_iv(self) -> Optional[float]:
        if self._iv_ewma is None:
            return None
        return self._iv_ewma
