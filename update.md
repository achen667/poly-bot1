# Update Details - Polymarket CLOB V2 Migration

Date: 2026-06-29

## Summary

- Migrated execution from archived `py_clob_client` to official `py_clob_client_v2`.
- Updated CLOB authentication to derive v2 API keys while preserving the existing Gnosis Safe funder flow.
- Swapped order placement, cancellation, open-order queries, and balance checks to the v2 client methods.
- Added a project dependency manifest for reproducible installation.

## Integration Points

- `market_maker/execution/clob_wrapper.py`
  - Imports v2 types from `py_clob_client_v2`.
  - Uses `SignatureTypeV2.POLY_GNOSIS_SAFE` with the configured `gnosis_safe_address`.
  - Calls `create_or_derive_api_key()` for L1 credential setup.
  - Posts GTC post-only limit orders through `create_and_post_order()`.
  - Wraps single-order and market cancels in v2 payload dataclasses.
  - Reads balances through `get_balance_allowance()`.

- `pyproject.toml`
  - Adds runtime dependencies, including `py-clob-client-v2==1.0.1`.
  - Adds pytest dependencies for local validation.

- `tests/test_clob_wrapper.py`
  - Adds fake-client coverage for v2 initialization, order placement, cancel wrappers, open orders, and balance parsing.

## Constraints Preserved

- The async public interface of `ClobClientWrapper` is unchanged.
- `OrderManager`, reconciler setup, and runtime config wiring do not require call-site changes.
- Existing Gnosis Safe configuration remains the source of the funder address.
- The pre-existing feature-branch worktree changes were stashed before switching to `master`.

## Tests

Validation command:

```bash
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python3 -m pytest -q -p pytest_asyncio.plugin
```

Result:

```text
57 passed
```

Import smoke check:

```bash
python3 - <<'PY'
from py_clob_client_v2 import ClobClient, OrderArgs, OrderType, SignatureTypeV2
print("py_clob_client_v2 import ok", ClobClient.__name__, OrderArgs.__name__, OrderType.GTC, int(SignatureTypeV2.POLY_GNOSIS_SAFE))
PY
```

Result:

```text
py_clob_client_v2 import ok ClobClient OrderArgsV2 GTC 2
```
