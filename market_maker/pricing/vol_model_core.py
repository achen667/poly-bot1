"""
vol_model_core.py — Pure math primitives for the adaptive vol model.

Black-Scholes binary pricer, implied vol inversion, Garman-Klass vol.
All functions are pure computation — no I/O, no async, safe to call from hot path.
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import brentq
from scipy.stats import norm

SECONDS_PER_YEAR: int = 365 * 24 * 3600   # 31_536_000
MINUTES_PER_YEAR: int = 365 * 24 * 60     # 525_600


@dataclass
class VolModelParams:
    gk_window: int = 15
    iv_ewma_halflife: float = 45.0
    iv_cutoff_seconds: int = 60
    iv_carry_weight: float = 0.8
    blend_halflife: float = 60.0
    sigma_floor: float = 0.10
    sigma_cap: float = 10.0

    def to_dict(self) -> dict:
        return {
            "gk_window": self.gk_window,
            "iv_ewma_halflife": self.iv_ewma_halflife,
            "iv_cutoff_seconds": self.iv_cutoff_seconds,
            "iv_carry_weight": self.iv_carry_weight,
            "blend_halflife": self.blend_halflife,
            "sigma_floor": self.sigma_floor,
            "sigma_cap": self.sigma_cap,
        }

    @classmethod
    def from_dict(cls, d: dict) -> VolModelParams:
        known = {k: v for k, v in d.items() if k in cls.__dataclass_fields__}
        return cls(**known)

    @classmethod
    def from_json(cls, path: str | Path) -> VolModelParams:
        with open(path) as f:
            d = json.load(f)
        return cls.from_dict(d)


def binary_yes_probability(S: float, K: float, sigma: float, tau: float) -> float:
    """P(S_T > K) under GBM — N(d2) cash-or-nothing call."""
    if tau <= 0:
        return float(S > K)
    if sigma <= 0 or S <= 0 or K <= 0:
        return float(S > K)
    d2 = (math.log(S / K) - 0.5 * sigma * sigma * tau) / (sigma * math.sqrt(tau))
    return float(norm.cdf(d2))


def implied_vol(
    prob: float, S: float, K: float, tau: float,
    low: float = 1e-4, high: float = 15.0,
) -> float:
    """Back out annualised sigma from an observed binary YES probability."""
    if not (0 < prob < 1) or tau <= 0 or S <= 0 or K <= 0:
        return math.nan

    def obj(sig: float) -> float:
        return binary_yes_probability(S, K, sig, tau) - prob

    try:
        f_lo, f_hi = obj(low), obj(high)
        if math.isnan(f_lo) or math.isnan(f_hi) or f_lo * f_hi > 0:
            return math.nan
        return float(brentq(obj, low, high, maxiter=200))
    except Exception:
        return math.nan


def garman_klass_vol(ohlc_df: pd.DataFrame, window: int) -> float:
    """Annualised Garman-Klass volatility from the last `window` 1-minute bars."""
    df = ohlc_df.tail(window)
    if len(df) < max(1, window // 2):
        return math.nan
    log_hl = np.log(df["high"] / df["low"])
    log_co = np.log(df["close"] / df["open"])
    var_bar = 0.5 * log_hl ** 2 - (2 * np.log(2) - 1) * log_co ** 2
    var_bar = var_bar.clip(lower=0)
    return float(np.sqrt(var_bar.mean() * MINUTES_PER_YEAR))
