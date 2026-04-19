"""
Tests for the signal aggregator and signal framework.
"""
import math
import pytest

from market_maker.signals.base import (
    Signal,
    SignalContext,
    SignalOutput,
    aggregate_signals,
    register_signal,
    SIGNAL_REGISTRY,
)
from market_maker.signals.spread_signal import ConstantSpreadSignal


def make_context(**overrides):
    defaults = dict(
        fair_value=0.50,
        sigma=0.5,
        spot=50000,
        seconds_to_expiry=300,
        yes_best_bid=0.49,
        yes_best_ask=0.51,
        no_best_bid=0.49,
        no_best_ask=0.51,
        position_yes=0.0,
        position_no=0.0,
    )
    defaults.update(overrides)
    return SignalContext(**defaults)


class TestConstantSpreadSignal:
    def test_returns_zero_adjustment(self):
        sig = ConstantSpreadSignal()
        ctx = make_context()
        out = sig.compute(ctx)
        assert out.spread_adjustment == 0.0
        assert out.skew == 0.0
        assert out.size_multiplier == 1.0
        assert out.should_quote is True


class TestAggregateSignals:
    def test_empty(self):
        agg = aggregate_signals([])
        assert agg.spread_adjustment == 0.0
        assert agg.skew == 0.0
        assert agg.size_multiplier == 1.0
        assert agg.should_quote is True

    def test_single_signal(self):
        out = SignalOutput(spread_adjustment=0.005, skew=0.001, size_multiplier=1.5)
        agg = aggregate_signals([out])
        assert agg.spread_adjustment == 0.005
        assert agg.skew == 0.001
        assert agg.size_multiplier == 1.5

    def test_multiple_signals_sum(self):
        out1 = SignalOutput(spread_adjustment=0.005, skew=0.001, size_multiplier=1.5)
        out2 = SignalOutput(spread_adjustment=0.003, skew=-0.002, size_multiplier=0.8)
        agg = aggregate_signals([out1, out2])
        assert abs(agg.spread_adjustment - 0.008) < 1e-10
        assert abs(agg.skew - (-0.001)) < 1e-10
        assert abs(agg.size_multiplier - 1.2) < 1e-10

    def test_veto_propagates(self):
        out1 = SignalOutput(should_quote=True)
        out2 = SignalOutput(should_quote=False)
        agg = aggregate_signals([out1, out2])
        assert agg.should_quote is False

    def test_all_must_agree_to_quote(self):
        out1 = SignalOutput(should_quote=True)
        out2 = SignalOutput(should_quote=True)
        agg = aggregate_signals([out1, out2])
        assert agg.should_quote is True


class TestSignalRegistry:
    def test_constant_spread_registered(self):
        assert "constant_spread" in SIGNAL_REGISTRY
        assert SIGNAL_REGISTRY["constant_spread"] is ConstantSpreadSignal

    def test_register_custom_signal(self):
        @register_signal("test_custom")
        class CustomSignal(Signal):
            def compute(self, context):
                return SignalOutput(spread_adjustment=0.1)

        assert "test_custom" in SIGNAL_REGISTRY
        sig = SIGNAL_REGISTRY["test_custom"]()
        out = sig.compute(make_context())
        assert out.spread_adjustment == 0.1

        # Clean up
        del SIGNAL_REGISTRY["test_custom"]
