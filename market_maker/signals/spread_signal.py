"""
signals/spread_signal.py — Trivial constant spread signal (v1 proof of plumbing).

Returns spread_adjustment=0 — the base spread from config is used as-is.
"""
from __future__ import annotations

from .base import Signal, SignalContext, SignalOutput, register_signal


@register_signal("constant_spread")
class ConstantSpreadSignal(Signal):
    def compute(self, context: SignalContext) -> SignalOutput:
        return SignalOutput(spread_adjustment=0.0)
