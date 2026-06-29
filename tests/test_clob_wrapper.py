"""
Tests for the Polymarket CLOB v2 wrapper.
"""
from __future__ import annotations

from dataclasses import dataclass

import pytest

from market_maker.execution import clob_wrapper
from py_clob_client_v2 import (
    AssetType,
    BalanceAllowanceParams,
    OrderMarketCancelParams,
    OrderPayload,
    OrderType,
    SignatureTypeV2,
    Side,
)


@dataclass
class FakeCreds:
    api_key: str = "api-key"
    api_secret: str = "secret"
    api_passphrase: str = "passphrase"


class FakeV2Client:
    instances = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.calls = []
        FakeV2Client.instances.append(self)

    def create_or_derive_api_key(self):
        self.calls.append(("create_or_derive_api_key",))
        return FakeCreds()

    def create_and_post_order(self, *, order_args, options, order_type, post_only):
        self.calls.append(
            ("create_and_post_order", order_args, options, order_type, post_only)
        )
        return {"orderID": "order-123"}

    def cancel_order(self, payload):
        self.calls.append(("cancel_order", payload))
        return {"canceled": [payload.orderID]}

    def cancel_orders(self, order_ids):
        self.calls.append(("cancel_orders", order_ids))
        return {"canceled": order_ids}

    def cancel_all(self):
        self.calls.append(("cancel_all",))
        return {"canceled": "all"}

    def cancel_market_orders(self, payload):
        self.calls.append(("cancel_market_orders", payload))
        return {"canceled": ["market-order"]}

    def get_open_orders(self, params):
        self.calls.append(("get_open_orders", params))
        return [{"id": "order-123"}]

    def get_tick_size(self, token_id):
        self.calls.append(("get_tick_size", token_id))
        return "0.01"

    def get_balance_allowance(self, params):
        self.calls.append(("get_balance_allowance", params))
        return {"balance": "12.5", "allowance": "100"}


@pytest.fixture
def wrapper(monkeypatch):
    FakeV2Client.instances = []
    monkeypatch.setattr(clob_wrapper, "ClobClient", FakeV2Client)
    monkeypatch.setattr(
        clob_wrapper,
        "load_private_key_from_keystore",
        lambda keystore_path, password=None: "0xabc",
    )
    return clob_wrapper.ClobClientWrapper(
        keystore_path="keystore.json",
        gnosis_safe_address="0xSafe",
        clob_host="https://clob.example",
        chain_id=137,
        password="pw",
    )


def test_initializes_v2_clients_with_gnosis_safe_signature(wrapper):
    assert len(FakeV2Client.instances) == 2

    temp_client, final_client = FakeV2Client.instances
    assert temp_client.kwargs["signature_type"] == SignatureTypeV2.POLY_GNOSIS_SAFE
    assert final_client.kwargs["signature_type"] == SignatureTypeV2.POLY_GNOSIS_SAFE
    assert temp_client.kwargs["funder"] == "0xSafe"
    assert final_client.kwargs["funder"] == "0xSafe"
    assert final_client.kwargs["creds"] == wrapper.api_creds
    assert temp_client.calls == [("create_or_derive_api_key",)]


@pytest.mark.asyncio
async def test_create_and_post_limit_order_uses_v2_combined_method(wrapper):
    response = await wrapper.create_and_post_limit_order(
        token_id="token-1",
        price=0.42,
        size=10.0,
        side="BUY",
        tick_size="0.01",
        neg_risk=True,
    )

    assert response == {"orderID": "order-123"}
    call = wrapper.client.calls[-1]
    _, order_args, options, order_type, post_only = call
    assert order_args.token_id == "token-1"
    assert order_args.price == 0.42
    assert order_args.size == 10.0
    assert order_args.side == Side.BUY
    assert options.tick_size == "0.01"
    assert options.neg_risk is True
    assert order_type == OrderType.GTC
    assert post_only is True


@pytest.mark.asyncio
async def test_cancel_order_wraps_order_payload(wrapper):
    await wrapper.cancel_order("order-123")

    _, payload = wrapper.client.calls[-1]
    assert isinstance(payload, OrderPayload)
    assert payload.orderID == "order-123"


@pytest.mark.asyncio
async def test_cancel_market_orders_wraps_market_cancel_params(wrapper):
    await wrapper.cancel_market_orders("condition-1", "asset-1")

    _, payload = wrapper.client.calls[-1]
    assert isinstance(payload, OrderMarketCancelParams)
    assert payload.market == "condition-1"
    assert payload.asset_id == "asset-1"


@pytest.mark.asyncio
async def test_get_open_orders_uses_v2_method(wrapper):
    orders = await wrapper.get_open_orders(asset_id="asset-1", market="condition-1")

    assert orders == [{"id": "order-123"}]
    _, params = wrapper.client.calls[-1]
    assert params.asset_id == "asset-1"
    assert params.market == "condition-1"


@pytest.mark.asyncio
async def test_get_balance_uses_balance_allowance(wrapper):
    balance = await wrapper.get_balance("asset-1")

    assert balance == 12.5
    _, params = wrapper.client.calls[-1]
    assert isinstance(params, BalanceAllowanceParams)
    assert params.asset_type == AssetType.CONDITIONAL
    assert params.token_id == "asset-1"
