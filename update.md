# Update Details - EWMA Vol Estimator Integration

Date: 2026-06-24

## Summary

- Added `MultiScaleEWMAVol`, a multi-scale EWMA volatility estimator for tick-by-tick crypto prices.
- Replaced the fair-value pricing sigma path so N(d2) now consumes the injected EWMA sigma instead of the previous GK plus Polymarket-IV blended sigma.
- Kept Polymarket implied volatility tracking for observability only.
- Added spike protection that widens quote spreads by 3x when fast volatility spikes relative to slow volatility.
- Added reprice logging with volatility state, tau, fair value, YES bid, and implied YES ask.

## Integration Points

- `market_maker/pricing/vol_estimator.py`
  - New `MultiScaleEWMAVol` class.
  - Tracks fast, mid, and slow annualized variance estimates.
  - Exposes `update()`, `sigma`, `is_spiking`, `sigma_for_tau()`, and `state_dict()`.

- `market_maker/main.py`
  - Creates one volatility estimator per configured external price-feed symbol.
  - Updates each estimator only from Binance/Kraken price ingestion callbacks.
  - Seeds each estimator once from the bootstrapped external feed price.
  - Passes the estimator into each `PricingEngine`.
  - Applies a `3.0` spread multiplier during volatility spikes.

- `market_maker/pricing/engine.py`
  - Accepts `vol_estimator` as an explicit dependency.
  - Uses `vol_estimator.sigma_for_tau(tau_years)` for model pricing.
  - Emits `vol_state` and `is_spiking` on each `FairValueUpdate`.

- `market_maker/pricing/realtime_model.py`
  - No longer blends GK volatility and Polymarket IV into pricing sigma.
  - Uses the supplied EWMA sigma directly in `binary_yes_probability()`.
  - Still maintains smoothed current IV for dashboard and state visibility.

- `market_maker/strategy/quoter.py`
  - Added optional `spread_multiplier`, defaulting to `1.0`.
  - Preserves existing quote behavior when no spike multiplier is supplied.

## Constraints Preserved

- No order placement logic changed.
- No CLOB API or exchange connectivity code changed.
- Tau calculation is unchanged.
- `binary_yes_probability()` and its N(d2) formula are unchanged.
- Volatility estimation remains injectable and is not hidden inside pricing functions.

## Tests

Added or updated coverage for:

- EWMA estimator initialization, tick updates, duplicate tick handling, spike detection, and state serialization.
- Pricing engine consumption of injected EWMA sigma, including a guard that GK volatility is not used for fair-value sigma.
- Quoter default behavior and spike spread widening.
- Decision-loop routing of spike and non-spike spread multipliers.

Validation command:

```bash
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 pytest -q -p pytest_asyncio.plugin --asyncio-mode=auto
```

Result:

```text
59 passed
```
