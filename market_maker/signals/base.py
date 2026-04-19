"""
signals/base.py — Signal interface and aggregation.

Signals contribute adjustments to spread, skew, and size. The quoter aggregates
all active signals to produce final quoting parameters.

To add a new signal:
  1. Subclass Signal and implement compute()
  2. Register it in SIGNAL_REGISTRY
  3. Add to config.yaml signals list
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any


@dataclass
class SignalContext:
    """Inputs available to all signals."""
    fair_value: float           # YES token fair value [0, 1]
    sigma: float                # current blended vol
    spot: float                 # underlying price
    seconds_to_expiry: int
    yes_best_bid: float
    yes_best_ask: float
    no_best_bid: float
    no_best_ask: float
    position_yes: float         # current YES token position
    position_no: float          # current NO token position


@dataclass
class SignalOutput:
    """Contributions from a single signal to the quoting decision."""
    spread_adjustment: float = 0.0   # added to base_spread
    skew: float = 0.0                # bid price shift (positive = bid higher on YES)
    size_multiplier: float = 1.0     # multiplied with base order_size
    should_quote: bool = True        # False = signal vetoes quoting


class Signal(ABC):
    """Base class for all signals. Subclass and implement compute()."""

    def __init__(self, params: dict[str, Any] | None = None) -> None:
        self.params = params or {}

    @abstractmethod
    def compute(self, context: SignalContext) -> SignalOutput:
        """Compute signal output given current market context. Must be fast (no I/O)."""
        ...


def aggregate_signals(outputs: list[SignalOutput]) -> SignalOutput:
    """
    Aggregate outputs from all active signals.
      - spread_adjustment: sum
      - skew: sum
      - size_multiplier: product
      - should_quote: all must be True
    """
    total_spread_adj = 0.0
    total_skew = 0.0
    size_mult = 1.0
    should_quote = True

    for out in outputs:
        total_spread_adj += out.spread_adjustment
        total_skew += out.skew
        size_mult *= out.size_multiplier
        if not out.should_quote:
            should_quote = False

    return SignalOutput(
        spread_adjustment=total_spread_adj,
        skew=total_skew,
        size_multiplier=size_mult,
        should_quote=should_quote,
    )


# Signal registry — maps config type string to Signal class
SIGNAL_REGISTRY: dict[str, type[Signal]] = {}


def register_signal(type_name: str):
    """Decorator to register a signal class."""
    def decorator(cls: type[Signal]):
        SIGNAL_REGISTRY[type_name] = cls
        return cls
    return decorator
