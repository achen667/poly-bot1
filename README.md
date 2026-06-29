# Polymarket Market Making Bot

Minimum-viable market maker for Polymarket binary options (BTC updown markets). Places GTC limit bids on both YES and NO tokens, driven by a real-time adaptive Black-Scholes pricing model.

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                          asyncio event loop                             │
│                                                                         │
│  [BinanceFeed WS]  ──┐                                                  │
│                       ├──> [PricingEngine] ──> fv_queue (bounded, drop-oldest)
│  [PolymarketFeed WS] ──┘         │                    │                  │
│                                   │              [DecisionLoop]          │
│                              on_data_change           │                  │
│                                              ┌────────┴────────┐        │
│                                         cancel_queue      place_queue   │
│                                              │                │         │
│                                       [CancelSender]   [PlaceSender]   │
│                                              │                │         │
│                                              └── CLOB API ────┘        │
│                                                     │                   │
│  [UserChannel WS] ────────────────> [Reconciler] ←──┘                   │
│  [KillSwitch Poller]                (source of truth)                   │
│  [Metrics Reporter]                                                     │
└──────────────────────────────────────────────────────────────────────────┘
```

**Hot path**: FairValue update → cancel dispatch → quote compute → place dispatch.
All in-memory, no I/O. p99 < 25µs (measured).

**Cold path**: Signing + HTTP to CLOB API runs in dedicated sender tasks via thread executor.

## Project Structure

```
market_maker/
├── config/
│   └── loader.py              # Typed config from YAML
├── pricing/
│   ├── binance_feed.py        # Async Binance 1m kline WS + REST bootstrap
│   ├── polymarket_feed.py     # Async Polymarket orderbook WS (shared)
│   ├── market_discovery.py    # Gamma API market resolution (async)
│   ├── realtime_model.py      # Adaptive vol model (pure computation)
│   ├── vol_model_core.py      # Black-Scholes, implied vol, GK vol
│   └── engine.py              # Ties feeds + model, pushes FairValueUpdate
├── signals/
│   ├── base.py                # Signal interface, aggregator, registry
│   └── spread_signal.py       # v1: ConstantSpreadSignal (no-op)
├── strategy/
│   └── quoter.py              # fair_value + signals → desired quotes
├── execution/
│   ├── clob_wrapper.py        # py_clob_client_v2 wrapper (limit orders, bulk cancel)
│   └── order_manager.py       # Cancel-first dispatch via async queues
├── state/
│   └── reconciler.py          # User-channel WS, source of truth
├── risk/
│   └── limits.py              # Position caps, order caps, kill switch
├── utils/
│   └── logging.py             # QueueHandler logging, LatencyTracker
└── main.py                    # Orchestrator
```

## Configuration

Edit `config.yaml`:

```yaml
price_source: binance   # "binance" or "kraken"

markets:
  - crypto: btc
    symbol: BTCUSDT
    interval: "5m"
    interval_seconds: 300
    base_ts: 1776049200
    params_file: params/btc_5m.json

strategy:
  base_spread: 0.01          # Half-spread (1 cent)
  order_size: 5.0            # Shares per quote
  fv_change_threshold: 0.005 # Min FV change to trigger requote
  max_fair_value_staleness_ms: 2000

risk:
  max_position_per_token: 100
  max_open_orders: 10
  kill_switch_file: "./KILL"

clob:
  host: "https://clob.polymarket.com"
  chain_id: 137
  keystore_path: "/path/to/keystore.json"
  gnosis_safe_address: "0x..."

binance:
  use_futures: true
  gk_fetch_minutes: 60
  live_price_mode: book_mid

kraken:
  use_futures: false
  gk_fetch_minutes: 60
  live_price_mode: book_mid

runtime:
  dry_run: true              # Log without placing real orders
  use_uvloop: false
  log_level: INFO
```

## How to Run

### Dry Run (validate pricing/logic)
```bash
python3 -m market_maker --dry-run
```

### Live Trading
```bash
# 1. Set keystore_path and gnosis_safe_address in config.yaml
# 2. Set dry_run: false
python3 -m market_maker -c config.yaml
```

### Kraken Futures Feed

Set `price_source: kraken` and enable futures mode:

```yaml
price_source: kraken

markets:
  - crypto: btc
    symbol: BTCUSDT
    interval: "5m"
    interval_seconds: 300
    base_ts: 1776049200
    params_file: params/btc_5m.json

kraken:
  use_futures: true
  gk_fetch_minutes: 60
```

In this mode the bot maps symbols like `BTCUSDT -> PI_XBTUSD` and builds 1-minute bars from the Kraken Futures ticker stream.

### Live Crypto Price

Set `live_price_mode: book_mid` under `binance` or `kraken` to quote from the external exchange top-of-book midpoint. The bot still keeps 1-minute bars for GK volatility and strike lookup, but `current_price` and quote refreshes follow BBO changes.

### Kill Switch
Create the kill switch file to immediately cancel all orders and halt quoting:
```bash
touch KILL    # halt
rm KILL       # resume
```

### Run Tests
```bash
python3 -m pytest tests/ -v -p no:brownie
```

### Run Latency Benchmark
```bash
python3 -m benchmarks.bench_latency -n 10000
```

## How to Add a New Signal

1. Create `market_maker/signals/my_signal.py`:

```python
from .base import Signal, SignalContext, SignalOutput, register_signal

@register_signal("my_signal")
class MySignal(Signal):
    def compute(self, context: SignalContext) -> SignalOutput:
        # Example: widen spread when vol is high
        adj = 0.005 if context.sigma > 2.0 else 0.0
        return SignalOutput(spread_adjustment=adj)
```

2. Add to `config.yaml`:
```yaml
signals:
  - type: constant_spread
  - type: my_signal
```

3. Import in `market_maker/signals/__init__.py`:
```python
from . import my_signal  # noqa: triggers @register_signal
```

That's it. No changes to the quoter or strategy code needed.

**SignalOutput fields:**
- `spread_adjustment`: Added to base_spread (sum across signals)
- `skew`: Bid price shift (sum; v2 — leave at 0 for now)
- `size_multiplier`: Multiplied with base order_size (product)
- `should_quote`: False vetoes all quoting (all must be True)

## Latency Benchmark Results

```
Full decision path (fv_update → cancel_dispatched → place_dispatched):
  p50=13.5µs  p95=18.7µs  p99=23.4µs  max=62.0µs

✓ PASS: p99 0.023ms < 1ms target
```

Measured on Linux, Python 3.10, 10,000 iterations. In-process only (excludes network).

## Key Design Decisions

- **Event-driven, not timer-based**: Requotes trigger only on meaningful fair-value changes (threshold configurable), not on a fixed timer. Prevents cancel-storms on pricing jitter.
- **Cancel-first semantics**: On every requote, all live orders are cancelled before new ones are placed. New orders do not wait for cancel confirmation.
- **Fire-and-don't-await**: Cancel/place intents go onto bounded async queues. The decision loop never awaits network I/O.
- **Copy-on-write state**: Reconciler swaps immutable state snapshots atomically. No locks on the hot path.
- **Dedicated sender tasks**: Signing + HTTP POST runs in thread executor, consumed by dedicated asyncio tasks, isolated from the decision loop.
