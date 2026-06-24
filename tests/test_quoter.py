"""
Tests for quote calculation: given a fair value and spread,
produce correct bid prices with correct tick rounding.
"""
import math
import pytest

from market_maker.strategy.quoter import Quoter, DesiredQuote, round_down_to_tick
from market_maker.config.loader import StrategyConfig, SignalConfig


def make_quoter(base_spread=0.01, order_size=5.0):
    return Quoter(
        strategy_config=StrategyConfig(
            base_spread=base_spread,
            order_size=order_size,
            fv_change_threshold=0.005,
            max_fair_value_staleness_ms=2000,
        ),
        signal_configs=[SignalConfig(type="constant_spread")],
    )


class TestRoundDownToTick:
    def test_exact_tick(self):
        assert round_down_to_tick(0.50, 0.01) == 0.50

    def test_rounds_down(self):
        assert round_down_to_tick(0.505, 0.01) == 0.50

    def test_rounds_down_finer(self):
        assert round_down_to_tick(0.5059, 0.001) == 0.505

    def test_zero_tick(self):
        assert round_down_to_tick(0.505, 0.0) == 0.505

    def test_large_tick(self):
        assert round_down_to_tick(0.55, 0.1) == 0.5


class TestQuoter:
    def test_basic_quotes(self):
        q = make_quoter(base_spread=0.01, order_size=5.0)
        decision = q.compute_quotes(
            fair_value=0.50,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        assert len(decision.quotes) == 2
        assert decision.skip_reason is None

        yes_bid = next(q for q in decision.quotes if q.token_id == "YES")
        no_bid = next(q for q in decision.quotes if q.token_id == "NO")

        # YES bid = 0.50 - 0.01 = 0.49
        assert yes_bid.price == 0.49
        assert yes_bid.side == "BUY"
        assert yes_bid.size == 5.0

        # NO bid = (1 - 0.50) - 0.01 = 0.49
        assert no_bid.price == 0.49
        assert no_bid.side == "BUY"
        assert no_bid.size == 5.0

    def test_asymmetric_fv(self):
        q = make_quoter(base_spread=0.02)
        decision = q.compute_quotes(
            fair_value=0.70,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        yes_bid = next(q for q in decision.quotes if q.token_id == "YES")
        no_bid = next(q for q in decision.quotes if q.token_id == "NO")

        # YES bid = 0.70 - 0.02 = 0.68
        assert yes_bid.price == 0.68
        # NO bid = 0.30 - 0.02 = 0.28
        assert no_bid.price == 0.28

    def test_tick_rounding(self):
        q = make_quoter(base_spread=0.015)
        decision = q.compute_quotes(
            fair_value=0.50,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        # YES bid = 0.50 - 0.015 = 0.485 → floor to 0.48
        yes_bid = next(q for q in decision.quotes if q.token_id == "YES")
        assert yes_bid.price == 0.48

    def test_finer_tick_size(self):
        q = make_quoter(base_spread=0.015)
        decision = q.compute_quotes(
            fair_value=0.50,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.001,
        )
        # YES bid = 0.485 → floor to 0.485 (tick 0.001)
        yes_bid = next(q for q in decision.quotes if q.token_id == "YES")
        assert yes_bid.price == 0.485

    def test_spread_multiplier_widens_quotes(self):
        q = make_quoter(base_spread=0.01)
        decision = q.compute_quotes(
            fair_value=0.50,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
            spread_multiplier=3.0,
        )

        assert decision.final_spread == 0.03
        yes_bid = next(q for q in decision.quotes if q.token_id == "YES")
        no_bid = next(q for q in decision.quotes if q.token_id == "NO")
        assert yes_bid.price == 0.47
        assert no_bid.price == 0.47

    def test_invalid_fv_nan(self):
        q = make_quoter()
        decision = q.compute_quotes(
            fair_value=math.nan,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        assert len(decision.quotes) == 0
        assert "invalid" in decision.skip_reason

    def test_invalid_fv_zero(self):
        q = make_quoter()
        decision = q.compute_quotes(
            fair_value=0.0,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        assert len(decision.quotes) == 0

    def test_invalid_fv_one(self):
        q = make_quoter()
        decision = q.compute_quotes(
            fair_value=1.0,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        assert len(decision.quotes) == 0

    def test_spread_too_wide_skips_side(self):
        """When spread pushes bid <= 0, that side is skipped."""
        q = make_quoter(base_spread=0.06)
        decision = q.compute_quotes(
            fair_value=0.05,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        # YES bid = 0.05 - 0.06 = -0.01 → skipped
        # NO bid = 0.95 - 0.06 = 0.89 → valid
        assert len(decision.quotes) == 1
        assert decision.quotes[0].token_id == "NO"

    def test_size_too_small_skips(self):
        q = make_quoter(order_size=0.5)  # below 1.0 minimum
        decision = q.compute_quotes(
            fair_value=0.50,
            sigma=0.5,
            spot=50000,
            seconds_to_expiry=300,
            yes_token_id="YES",
            no_token_id="NO",
            tick_size=0.01,
        )
        assert len(decision.quotes) == 0
