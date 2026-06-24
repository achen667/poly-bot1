import asyncio
import math

from market_maker.config.loader import MarketSpec
from market_maker.pricing.engine import PricingEngine
from market_maker.pricing.market_discovery import MarketInfo
from market_maker.pricing.realtime_model import RealtimeVolModel
from market_maker.pricing.vol_model_core import (
    SECONDS_PER_YEAR,
    VolModelParams,
    binary_yes_probability,
)


class FakePriceFeed:
    current_price = 102.0

    def get_gk_vol(self, window):
        raise AssertionError("GK vol should not feed pricing sigma")


class FakePolyFeed:
    def get_mid(self, token_id):
        return 0.52


class FakeVolEstimator:
    sigma = 0.8
    is_spiking = True

    def __init__(self):
        self.tau_years = None

    def sigma_for_tau(self, tau_years):
        self.tau_years = tau_years
        return self.sigma

    def state_dict(self):
        return {"sigma": self.sigma, "is_spiking": self.is_spiking}


def test_pricing_engine_consumes_injected_ewma_sigma_for_n_d2():
    now_ts = 1_000
    end_ts = 1_120
    vol_estimator = FakeVolEstimator()
    queue = asyncio.Queue()
    spec = MarketSpec(
        crypto="btc",
        symbol="BTCUSDT",
        interval="5m",
        interval_seconds=300,
        base_ts=1,
        params_file="params/btc_5m.json",
    )
    market = MarketInfo(
        slug="btc-updown-5m",
        yes_token_id="YES",
        no_token_id="NO",
        condition_id="COND",
        start_ts=820,
        end_ts=end_ts,
        strike=100.0,
        neg_risk=False,
    )
    model = RealtimeVolModel(
        params=VolModelParams(),
        market_start_ts=market.start_ts,
        market_end_ts=market.end_ts,
        K=market.strike,
    )
    engine = PricingEngine(
        spec=spec,
        price_feed=FakePriceFeed(),
        poly_feed=FakePolyFeed(),
        vol_estimator=vol_estimator,
        fv_queue=queue,
    )
    engine.params = VolModelParams()
    engine.market = market
    engine.model = model

    engine._compute_and_push(now_ts)

    update = queue.get_nowait()
    tau_years = (end_ts - now_ts) / SECONDS_PER_YEAR
    expected_fair_value = binary_yes_probability(
        FakePriceFeed.current_price,
        market.strike,
        vol_estimator.sigma,
        tau_years,
    )
    assert math.isclose(vol_estimator.tau_years, tau_years)
    assert update.sigma == vol_estimator.sigma
    assert math.isclose(update.fair_value, expected_fair_value)
    assert update.vol_state == {"sigma": 0.8, "is_spiking": True}
    assert update.is_spiking is True
