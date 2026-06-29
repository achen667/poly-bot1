"""
config/loader.py — Load and validate config.yaml into typed dataclasses.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml


@dataclass(frozen=True)
class MarketSpec:
    crypto: str
    symbol: str
    interval: str
    interval_seconds: int
    base_ts: int
    params_file: str

    @property
    def state_key(self) -> str:
        return f"{self.crypto}_{self.interval}"


@dataclass(frozen=True)
class StrategyConfig:
    base_spread: float = 0.01
    order_size: float = 5.0
    fv_change_threshold: float = 0.005
    max_fair_value_staleness_ms: int = 2000


@dataclass(frozen=True)
class RiskConfig:
    max_position_per_token: float = 100.0
    max_open_orders: int = 10
    kill_switch_file: str = "./KILL"


@dataclass(frozen=True)
class SignalConfig:
    type: str
    params: dict = field(default_factory=dict)


@dataclass(frozen=True)
class ClobConfig:
    host: str = "https://clob.polymarket.com"
    chain_id: int = 137
    keystore_path: str = ""
    gnosis_safe_address: str = ""
    password: Optional[str] = None


@dataclass(frozen=True)
class BinanceConfig:
    use_futures: bool = True
    gk_fetch_minutes: int = 60
    live_price_mode: str = ""


@dataclass(frozen=True)
class KrakenConfig:
    use_futures: bool = False
    gk_fetch_minutes: int = 60
    live_price_mode: str = ""


@dataclass(frozen=True)
class PolymarketConfig:
    ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    user_ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/user"
    gamma_api_base: str = "https://gamma-api.polymarket.com"


@dataclass(frozen=True)
class RuntimeConfig:
    dry_run: bool = True
    use_uvloop: bool = False
    log_level: str = "INFO"
    log_file: Optional[str] = None
    metrics_interval_seconds: int = 60
    web_ui_enabled: bool = False
    web_ui_host: str = "127.0.0.1"
    web_ui_port: int = 8765


@dataclass(frozen=True)
class CancelToBBODebugConfig:
    enabled: bool = False
    verbose_events: bool = False
    max_samples: int = 2000


@dataclass(frozen=True)
class DebugConfig:
    cancel_to_bbo: CancelToBBODebugConfig = field(
        default_factory=CancelToBBODebugConfig
    )


@dataclass
class AppConfig:
    markets: list[MarketSpec]
    strategy: StrategyConfig
    risk: RiskConfig
    signals: list[SignalConfig]
    clob: ClobConfig
    binance: BinanceConfig
    kraken: KrakenConfig
    polymarket: PolymarketConfig
    runtime: RuntimeConfig
    debug: DebugConfig = field(default_factory=DebugConfig)
    price_source: str = "binance"  # "binance" or "kraken"


def load_config(path: str | Path = "config.yaml") -> AppConfig:
    with open(path) as f:
        raw = yaml.safe_load(f)

    markets = [MarketSpec(**m) for m in raw.get("markets", [])]

    strategy_raw = raw.get("strategy", {})
    strategy = StrategyConfig(**{k: v for k, v in strategy_raw.items()
                                 if k in StrategyConfig.__dataclass_fields__})

    risk_raw = raw.get("risk", {})
    risk = RiskConfig(**{k: v for k, v in risk_raw.items()
                         if k in RiskConfig.__dataclass_fields__})

    signals = []
    for s in raw.get("signals", []):
        sig_type = s.pop("type", "constant_spread") if isinstance(s, dict) else s
        sig_params = s if isinstance(s, dict) else {}
        signals.append(SignalConfig(type=sig_type, params=sig_params))

    clob_raw = raw.get("clob", {})
    clob = ClobConfig(**{k: v for k, v in clob_raw.items()
                         if k in ClobConfig.__dataclass_fields__})

    binance_raw = raw.get("binance", {})
    binance = BinanceConfig(**{k: v for k, v in binance_raw.items()
                               if k in BinanceConfig.__dataclass_fields__})

    kraken_raw = raw.get("kraken", {})
    kraken = KrakenConfig(**{k: v for k, v in kraken_raw.items()
                             if k in KrakenConfig.__dataclass_fields__})

    price_source = raw.get("price_source", "binance")

    poly_raw = raw.get("polymarket", {})
    polymarket = PolymarketConfig(**{k: v for k, v in poly_raw.items()
                                     if k in PolymarketConfig.__dataclass_fields__})

    runtime_raw = raw.get("runtime", {})
    runtime = RuntimeConfig(**{k: v for k, v in runtime_raw.items()
                               if k in RuntimeConfig.__dataclass_fields__})

    debug_raw = raw.get("debug", {})
    cancel_to_bbo_raw = debug_raw.get("cancel_to_bbo", {})
    cancel_to_bbo = CancelToBBODebugConfig(**{
        k: v for k, v in cancel_to_bbo_raw.items()
        if k in CancelToBBODebugConfig.__dataclass_fields__
    })
    debug = DebugConfig(cancel_to_bbo=cancel_to_bbo)

    return AppConfig(
        markets=markets,
        strategy=strategy,
        risk=risk,
        signals=signals,
        clob=clob,
        binance=binance,
        kraken=kraken,
        polymarket=polymarket,
        runtime=runtime,
        debug=debug,
        price_source=price_source,
    )
