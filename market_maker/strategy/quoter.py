"""
strategy/quoter.py — Turns fair_value + signals into desired quotes.

v1: bids only on both YES and NO sides.
  - YES bid = fair_value - final_spread
  - NO bid  = (1 - fair_value) - final_spread
  - Both rounded down to nearest valid tick (never cross fair value)
"""
from __future__ import annotations

import math
import logging
from dataclasses import dataclass
from typing import Optional

from ..signals.base import (
    Signal,
    SignalContext,
    SignalOutput,
    aggregate_signals,
    SIGNAL_REGISTRY,
)
from ..config import StrategyConfig, SignalConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DesiredQuote:
    token_id: str
    side: str       # "BUY"
    price: float    # tick-rounded
    size: float


@dataclass
class QuoteDecision:
    """Output of the quoter for one fair-value update."""
    quotes: list[DesiredQuote]
    fair_value: float
    final_spread: float
    skip_reason: Optional[str] = None


def round_down_to_tick(price: float, tick_size: float) -> float:
    """Floor price to the nearest valid tick. Uses rounding to avoid float drift."""
    if tick_size <= 0:
        return price
    # Determine decimal places from tick_size to avoid float representation issues
    decimals = len(f"{tick_size:.10f}".rstrip("0").split(".")[1]) if tick_size < 1 else 0
    scaled = round(price, decimals + 2) / tick_size
    return round(math.floor(scaled + 1e-12) * tick_size, decimals)


class Quoter:
    def __init__(
        self,
        strategy_config: StrategyConfig,
        signal_configs: list[SignalConfig],
    ) -> None:
        self.config = strategy_config
        self.signals: list[Signal] = []

        # Import spread_signal to trigger registration
        from ..signals import spread_signal as _  # noqa: F401

        for sc in signal_configs:
            cls = SIGNAL_REGISTRY.get(sc.type)
            if cls is None:
                logger.warning("Unknown signal type: %s — skipping", sc.type)
                continue
            self.signals.append(cls(sc.params))

        logger.info("Quoter initialized with %d signal(s): %s",
                     len(self.signals), [sc.type for sc in signal_configs])

    def compute_quotes(
        self,
        fair_value: float,
        sigma: float,
        spot: float,
        seconds_to_expiry: int,
        yes_token_id: str,
        no_token_id: str,
        tick_size: float,
        yes_best_bid: float = math.nan,
        yes_best_ask: float = math.nan,
        no_best_bid: float = math.nan,
        no_best_ask: float = math.nan,
        position_yes: float = 0.0,
        position_no: float = 0.0,
        spread_multiplier: float = 1.0,
    ) -> QuoteDecision:
        """
        Compute desired quotes given current fair value and market state.
        Pure computation — no I/O, safe for hot path.
        """
        # Build signal context
        ctx = SignalContext(
            fair_value=fair_value,
            sigma=sigma,
            spot=spot,
            seconds_to_expiry=seconds_to_expiry,
            yes_best_bid=yes_best_bid,
            yes_best_ask=yes_best_ask,
            no_best_bid=no_best_bid,
            no_best_ask=no_best_ask,
            position_yes=position_yes,
            position_no=position_no,
        )

        # Aggregate signals
        signal_outputs = [s.compute(ctx) for s in self.signals]
        agg = aggregate_signals(signal_outputs) if signal_outputs else SignalOutput()

        if not agg.should_quote:
            return QuoteDecision(
                quotes=[], fair_value=fair_value,
                final_spread=0.0, skip_reason="signal vetoed quoting",
            )

        final_spread = (self.config.base_spread + agg.spread_adjustment) * spread_multiplier
        final_size = self.config.order_size * agg.size_multiplier

        # Validate fair value
        if not math.isfinite(fair_value) or fair_value <= 0 or fair_value >= 1:
            return QuoteDecision(
                quotes=[], fair_value=fair_value,
                final_spread=final_spread, skip_reason=f"invalid fair_value={fair_value:.4f}",
            )

        quotes: list[DesiredQuote] = []

        # YES bid: fair_value - spread (+ skew for v2)
        yes_bid_raw = fair_value - final_spread + agg.skew
        yes_bid = round_down_to_tick(yes_bid_raw, tick_size)

        if 0 < yes_bid < 1 and final_size >= 1.0:
            quotes.append(DesiredQuote(
                token_id=yes_token_id,
                side="BUY",
                price=round(yes_bid, 4),
                size=round(final_size, 2),
            ))

        # NO bid: (1 - fair_value) - spread (- skew for v2)
        no_bid_raw = (1 - fair_value) - final_spread - agg.skew
        no_bid = round_down_to_tick(no_bid_raw, tick_size)

        if 0 < no_bid < 1 and final_size >= 1.0:
            quotes.append(DesiredQuote(
                token_id=no_token_id,
                side="BUY",
                price=round(no_bid, 4),
                size=round(final_size, 2),
            ))

        skip = None
        if not quotes:
            skip = (f"no valid quotes: yes_bid={yes_bid_raw:.4f} "
                    f"no_bid={no_bid_raw:.4f} size={final_size:.1f}")

        return QuoteDecision(
            quotes=quotes,
            fair_value=fair_value,
            final_spread=final_spread,
            skip_reason=skip,
        )
