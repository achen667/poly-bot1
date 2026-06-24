import asyncio
import math
import threading
import time
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from market_maker.config.loader import (
    AppConfig,
    BinanceConfig,
    ClobConfig,
    KrakenConfig,
    MarketSpec,
    PolymarketConfig,
    RiskConfig,
    RuntimeConfig,
    SignalConfig,
    StrategyConfig,
    load_config,
)
from market_maker.dashboard import DASHBOARD_HTML, DashboardState, create_dashboard_app
from market_maker.main import MarketMakingBot
from market_maker.pricing.engine import FairValueUpdate
from market_maker.pricing.polymarket_feed import OrderbookSnapshot
from market_maker.strategy.quoter import DesiredQuote, QuoteDecision


def make_config() -> AppConfig:
    return AppConfig(
        markets=[
            MarketSpec(
                crypto="btc",
                symbol="BTCUSDT",
                interval="5m",
                interval_seconds=300,
                base_ts=1,
                params_file="params/btc_5m.json",
            )
        ],
        strategy=StrategyConfig(fv_change_threshold=0.005),
        risk=RiskConfig(),
        signals=[SignalConfig(type="constant_spread")],
        clob=ClobConfig(),
        binance=BinanceConfig(),
        kraken=KrakenConfig(),
        polymarket=PolymarketConfig(),
        runtime=RuntimeConfig(dry_run=True),
        price_source="binance",
    )


def make_update(
    fair_value=0.5,
    timestamp=None,
    is_spiking=False,
    vol_state=None,
) -> FairValueUpdate:
    return FairValueUpdate(
        market_slug="btc-updown-5m",
        yes_token_id="YES",
        no_token_id="NO",
        condition_id="COND",
        neg_risk=False,
        fair_value=fair_value,
        sigma=0.4,
        spot=100000.0,
        timestamp=time.monotonic() if timestamp is None else timestamp,
        seconds_to_expiry=120,
        current_iv=0.55,
        vol_state=vol_state or {"sigma": 0.4, "is_spiking": is_spiking},
        is_spiking=is_spiking,
    )


def test_dashboard_state_serializes_cleanly_and_thread_safely():
    state = DashboardState(price_source="binance", dry_run=True)
    state.register_configured_market("btc_5m", "BTCUSDT", "5m")
    state.register_active_market("btc_5m", "btc-updown-5m", "COND", "YES", "NO", False)

    def update_price():
        for price in (100000.0, 100001.0, math.nan):
            state.update_external_price("BTCUSDT", price)

    threads = [threading.Thread(target=update_price) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    state.update_polymarket_snapshot(
        "YES",
        OrderbookSnapshot("YES", 0.49, 0.51, 0.50, 0.02),
    )
    state.record_fair_value(make_update())
    state.record_quote_decision(
        update=make_update(),
        decision=QuoteDecision(
            quotes=[DesiredQuote("YES", "BUY", 0.49, 5.0)],
            fair_value=0.5,
            final_spread=0.01,
        ),
        approved_quotes=[DesiredQuote("YES", "BUY", 0.49, 5.0)],
        tick_size="0.01",
        position_yes=1.0,
        position_no=0.0,
        status="quoted",
    )

    snapshot = state.snapshot()
    market = snapshot["markets"][0]
    assert snapshot["dry_run"] is True
    assert market["external_price"] is None
    assert market["polymarket"]["yes"]["mid"] == 0.5
    assert market["current_iv"] == 0.55
    assert market["quotes"]["yes"]["price"] == 0.49
    assert market["status"] == "quoted"


def test_dashboard_api_returns_state():
    state = DashboardState(price_source="kraken", dry_run=True)
    state.register_configured_market("btc_5m", "BTCUSDT", "5m")
    client = TestClient(create_dashboard_app(state))

    response = client.get("/api/state")

    assert response.status_code == 200
    payload = response.json()
    assert payload["price_source"] == "kraken"
    assert payload["markets"][0]["symbol"] == "BTCUSDT"


def test_dashboard_html_contains_dual_axis_chart_assets():
    assert '<canvas class="chart-canvas"' in DASHBOARD_HTML
    assert "const HISTORY_WINDOW_SECONDS = 30" in DASHBOARD_HTML
    assert "function drawDualAxisChart" in DASHBOARD_HTML
    assert "Current IV" in DASHBOARD_HTML
    assert "const VOL_SERIES" in DASHBOARD_HTML
    assert "const volHistory = new Map()" in DASHBOARD_HTML
    assert "function recordVolHistorySample" in DASHBOARD_HTML
    assert "function drawVolatilityChart" in DASHBOARD_HTML
    assert '<canvas class="vol-chart-canvas"' in DASHBOARD_HTML
    assert "function cryptoBoundsForHistory" in DASHBOARD_HTML
    assert "function recordHistorySample" in DASHBOARD_HTML
    assert "const leftY" in DASHBOARD_HTML
    assert "const rightY" in DASHBOARD_HTML


def test_config_loader_accepts_web_ui_runtime_fields(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        """
price_source: binance
markets:
  - crypto: btc
    symbol: BTCUSDT
    interval: "5m"
    interval_seconds: 300
    base_ts: 1
    params_file: params/btc_5m.json
runtime:
  dry_run: true
  web_ui_enabled: true
  web_ui_host: "127.0.0.1"
  web_ui_port: 9876
""",
    )

    config = load_config(config_path)

    assert config.runtime.web_ui_enabled is True
    assert config.runtime.web_ui_host == "127.0.0.1"
    assert config.runtime.web_ui_port == 9876


def test_config_loader_web_ui_defaults(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        """
markets: []
runtime:
  dry_run: true
""",
    )

    config = load_config(config_path)

    assert config.runtime.web_ui_enabled is False
    assert config.runtime.web_ui_host == "127.0.0.1"
    assert config.runtime.web_ui_port == 8765


async def wait_until(predicate, timeout=1.0):
    started = asyncio.get_running_loop().time()
    while asyncio.get_running_loop().time() - started < timeout:
        if predicate():
            return
        await asyncio.sleep(0.001)
    raise AssertionError("condition not met before timeout")


@pytest.mark.asyncio
async def test_decision_loop_records_threshold_skips():
    bot = MarketMakingBot(make_config())
    bot.dashboard.register_active_market("btc_5m", "btc-updown-5m", "COND", "YES", "NO", False)
    bot.dashboard.record_fair_value(make_update(fair_value=0.501))
    bot._last_fv["btc-updown-5m"] = 0.5
    await bot._fv_queue.put(make_update(fair_value=0.501))

    task = asyncio.create_task(bot._decision_loop())
    await wait_until(lambda: bot.dashboard.snapshot()["markets"][0]["status"] == "threshold_skipped")
    task.cancel()
    await task


class FakeReconciler:
    def __init__(self, open_orders=None):
        self.open_orders = open_orders or {}

    def get_open_order_ids(self, token_id=""):
        return list(self.open_orders.get(token_id, []))

    def get_all_open_order_ids(self):
        return [oid for ids in self.open_orders.values() for oid in ids]

    def get_position(self, token_id):
        return 1.0 if token_id == "YES" else 2.0

    def get_open_order_count(self):
        return 0


class FakeRisk:
    kill_switch_active = False

    def check_can_place(self, **kwargs):
        return True, ""


class FakePoly:
    def get_snapshot(self, token_id):
        return OrderbookSnapshot(token_id, 0.48, 0.52, 0.50, 0.04)


class FakeOrderManager:
    def __init__(self):
        self.orders = []
        self.cancels = []

    def dispatch_cancels(self, order_ids, ts):
        self.cancels.append((order_ids, ts))

    def dispatch_orders(self, quotes, tick_size, neg_risk, ts):
        self.orders.append((quotes, tick_size, neg_risk, ts))


class FakeQuoter:
    def __init__(self, yes_price=0.49, no_price=0.48):
        self.yes_price = yes_price
        self.no_price = no_price
        self.calls = []

    def compute_quotes(self, **kwargs):
        self.calls.append(kwargs)
        return QuoteDecision(
            quotes=[
                DesiredQuote("YES", "BUY", self.yes_price, 5.0),
                DesiredQuote("NO", "BUY", self.no_price, 5.0),
            ],
            fair_value=kwargs["fair_value"],
            final_spread=0.01,
        )


@pytest.mark.asyncio
async def test_decision_loop_records_quote_decisions():
    bot = MarketMakingBot(make_config())
    bot.dashboard.register_active_market("btc_5m", "btc-updown-5m", "COND", "YES", "NO", False)
    bot.dashboard.record_fair_value(make_update())
    bot._reconciler = FakeReconciler()
    bot._risk = FakeRisk()
    bot._poly_feed = FakePoly()
    bot._order_manager = FakeOrderManager()
    bot._quoter = FakeQuoter()
    bot._tick_sizes["YES"] = "0.01"
    await bot._fv_queue.put(make_update())

    task = asyncio.create_task(bot._decision_loop())
    await wait_until(lambda: bot.dashboard.snapshot()["markets"][0]["status"] == "quoted")
    task.cancel()
    await task

    market = bot.dashboard.snapshot()["markets"][0]
    assert market["quotes"]["yes"]["price"] == 0.49
    assert market["quotes"]["no"]["price"] == 0.48
    assert market["position_yes"] == 1.0
    assert market["position_no"] == 2.0
    assert bot._quoter.calls[0]["spread_multiplier"] == 1.0
    assert bot._order_manager.orders


@pytest.mark.asyncio
async def test_decision_loop_book_mid_does_not_threshold_skip_small_fv_change():
    config = make_config()
    config.binance = replace(config.binance, live_price_mode="book_mid")
    bot = MarketMakingBot(config)
    bot.dashboard.register_active_market("btc_5m", "btc-updown-5m", "COND", "YES", "NO", False)
    bot.dashboard.record_fair_value(make_update(fair_value=0.501))
    bot._last_fv["btc-updown-5m"] = 0.5
    bot._reconciler = FakeReconciler()
    bot._risk = FakeRisk()
    bot._poly_feed = FakePoly()
    bot._order_manager = FakeOrderManager()
    bot._quoter = FakeQuoter()
    bot._tick_sizes["YES"] = "0.01"
    await bot._fv_queue.put(make_update(fair_value=0.501))

    task = asyncio.create_task(bot._decision_loop())
    await wait_until(lambda: bot.dashboard.snapshot()["markets"][0]["status"] == "quoted")
    task.cancel()
    await task

    assert bot._order_manager.orders


@pytest.mark.asyncio
async def test_decision_loop_skips_identical_rounded_quote_prices():
    config = make_config()
    config.binance = replace(config.binance, live_price_mode="book_mid")
    bot = MarketMakingBot(config)
    bot.dashboard.register_active_market("btc_5m", "btc-updown-5m", "COND", "YES", "NO", False)
    bot.dashboard.record_fair_value(make_update())
    bot._last_quote_prices["btc-updown-5m"] = (("NO", 0.48), ("YES", 0.49))
    bot._reconciler = FakeReconciler({"YES": ["yes-order"], "NO": ["no-order"]})
    bot._risk = FakeRisk()
    bot._poly_feed = FakePoly()
    bot._order_manager = FakeOrderManager()
    bot._quoter = FakeQuoter()
    bot._tick_sizes["YES"] = "0.01"
    await bot._fv_queue.put(make_update())

    task = asyncio.create_task(bot._decision_loop())
    await wait_until(lambda: bot.dashboard.snapshot()["markets"][0]["status"] == "quote_unchanged")
    task.cancel()
    await task

    assert bot._order_manager.cancels == []
    assert bot._order_manager.orders == []


@pytest.mark.asyncio
async def test_decision_loop_dispatches_when_rounded_quote_prices_change():
    config = make_config()
    config.binance = replace(config.binance, live_price_mode="book_mid")
    bot = MarketMakingBot(config)
    bot.dashboard.register_active_market("btc_5m", "btc-updown-5m", "COND", "YES", "NO", False)
    bot.dashboard.record_fair_value(make_update())
    bot._last_quote_prices["btc-updown-5m"] = (("NO", 0.48), ("YES", 0.49))
    bot._reconciler = FakeReconciler({"YES": ["yes-order"], "NO": ["no-order"]})
    bot._risk = FakeRisk()
    bot._poly_feed = FakePoly()
    bot._order_manager = FakeOrderManager()
    bot._quoter = FakeQuoter(yes_price=0.50, no_price=0.47)
    bot._tick_sizes["YES"] = "0.01"
    await bot._fv_queue.put(make_update())

    task = asyncio.create_task(bot._decision_loop())
    await wait_until(lambda: bot.dashboard.snapshot()["markets"][0]["status"] == "quoted")
    task.cancel()
    await task

    assert bot._order_manager.cancels[0][0] == ["yes-order", "no-order"]
    assert bot._order_manager.orders


@pytest.mark.asyncio
async def test_decision_loop_uses_spike_spread_multiplier():
    config = make_config()
    config.binance = replace(config.binance, live_price_mode="book_mid")
    bot = MarketMakingBot(config)
    bot.dashboard.register_active_market("btc_5m", "btc-updown-5m", "COND", "YES", "NO", False)
    bot.dashboard.record_fair_value(make_update(is_spiking=True))
    bot._reconciler = FakeReconciler()
    bot._risk = FakeRisk()
    bot._poly_feed = FakePoly()
    bot._order_manager = FakeOrderManager()
    bot._quoter = FakeQuoter()
    bot._tick_sizes["YES"] = "0.01"
    await bot._fv_queue.put(make_update(is_spiking=True))

    task = asyncio.create_task(bot._decision_loop())
    await wait_until(lambda: bot.dashboard.snapshot()["markets"][0]["status"] == "quoted")
    task.cancel()
    await task

    assert bot._quoter.calls[0]["spread_multiplier"] == 3.0
