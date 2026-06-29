"""
execution/clob_wrapper.py — Polymarket CLOB v2 client wrapper with limit order support.

Polymarket CLOB API constraints:
  - Tick sizes: 0.1, 0.01, 0.001, 0.0001 (per market, dynamic at price >0.96 or <0.04)
  - Order types: GTC (Good Till Cancelled), GTD, FOK, FAK
  - Limit orders: OrderArgs(token_id, price, size, side) + PartialCreateOrderOptions(tick_size, neg_risk)
  - Bulk cancel: cancel_orders([ids]) — single API call for multiple cancels
  - Cancel all: cancel_all()
  - Cancel by market: cancel_market_orders(market, asset_id)
  - Open orders: get_open_orders(OpenOrderParams(market=..., asset_id=...))
  - Min order size: ~$1 / 1 share
  - Signing: ECC signing per order, 100-2000ms — offload to thread executor

All sync py_clob_client_v2 calls are offloaded to a thread executor to avoid
blocking the event loop. The signer/session is initialized once at startup.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Optional

from eth_account import Account
from py_clob_client_v2 import (
    AssetType,
    BalanceAllowanceParams,
    ClobClient,
    OrderArgs,
    OrderMarketCancelParams,
    OrderPayload,
    OrderType,
    OpenOrderParams,
    PartialCreateOrderOptions,
    Side,
    SignatureTypeV2,
)

logger = logging.getLogger(__name__)

# Dedicated thread pool for signing — keeps it off the event loop
_SIGNER_POOL = ThreadPoolExecutor(max_workers=2, thread_name_prefix="clob-signer")


def load_private_key_from_keystore(keystore_path: str, password: Optional[str] = None) -> str:
    import getpass
    with open(keystore_path, "r") as f:
        keystore = json.load(f)
    if password is None:
        password = getpass.getpass("Enter keystore password: ")
    try:
        priv_bytes = Account.decrypt(keystore, password)
    except ValueError:
        raise ValueError("Failed to decrypt keystore. Wrong password or malformed keystore.")
    priv_hex = "0x" + priv_bytes.hex()
    acct = Account.from_key(priv_bytes)
    logger.info("Keystore decrypted — address=%s", acct.address)
    del priv_bytes
    return priv_hex


class ClobClientWrapper:
    """
    Async wrapper around py_clob_client_v2 for limit order market making.

    All CLOB operations are offloaded to a thread executor since
    py_clob_client_v2 uses synchronous requests + ECC signing.
    """

    def __init__(
        self,
        keystore_path: str,
        gnosis_safe_address: str,
        clob_host: str = "https://clob.polymarket.com",
        chain_id: int = 137,
        password: Optional[str] = None,
    ):
        logger.info("Initializing CLOB client — host=%s chain_id=%d", clob_host, chain_id)

        self.private_key = load_private_key_from_keystore(keystore_path, password)
        self.clob_host = clob_host
        self.chain_id = chain_id
        self.gnosis_safe_address = gnosis_safe_address
        self.signature_type = SignatureTypeV2.POLY_GNOSIS_SAFE

        # First client to derive API creds
        temp_client = ClobClient(
            host=clob_host,
            key=self.private_key,
            chain_id=chain_id,
            signature_type=self.signature_type,
            funder=gnosis_safe_address,
        )
        creds = temp_client.create_or_derive_api_key()
        self.api_creds = creds

        # Final client with creds
        self.client = ClobClient(
            host=clob_host,
            key=self.private_key,
            creds=creds,
            chain_id=chain_id,
            signature_type=self.signature_type,
            funder=gnosis_safe_address,
        )

        logger.info("CLOB client initialized — gnosis_safe=%s…%s",
                     gnosis_safe_address[:6], gnosis_safe_address[-4:])

    # -- Limit order operations (hot path) --

    async def create_and_post_limit_order(
        self,
        token_id: str,
        price: float,
        size: float,
        side: str,
        tick_size: str = "0.01",
        neg_risk: bool = False,
    ) -> dict:
        """
        Create, sign, and post a GTC limit order.
        Offloaded to thread executor to avoid blocking the event loop.
        """
        clob_side = Side.BUY if side.upper() == "BUY" else Side.SELL

        order_args = OrderArgs(
            token_id=token_id,
            price=price,
            size=size,
            side=clob_side,
        )

        options = PartialCreateOrderOptions(
            tick_size=tick_size,
            neg_risk=neg_risk,
        )

        loop = asyncio.get_running_loop()

        post_ts = time.monotonic()
        response = await loop.run_in_executor(
            _SIGNER_POOL,
            partial(
                self.client.create_and_post_order,
                order_args=order_args,
                options=options,
                order_type=OrderType.GTC,
                post_only=True,
            ),
        )
        post_ms = (time.monotonic() - post_ts) * 1000

        order_id = response.get("id") or response.get("orderID", "unknown")
        logger.info(
            "Limit order posted — side=%s price=%.4f size=%.1f token=%.8s… "
            "order_id=%.8s… post=%.0fms",
            side, price, size, token_id, order_id, post_ms,
        )
        return response

    async def cancel_order(self, order_id: str) -> dict:
        loop = asyncio.get_running_loop()
        response = await loop.run_in_executor(
            _SIGNER_POOL, self.client.cancel_order, OrderPayload(orderID=order_id)
        )
        logger.info("Order cancelled — order_id=%.8s…", order_id)
        return response

    async def cancel_orders(self, order_ids: list[str]) -> dict:
        """Bulk cancel via single API call."""
        if not order_ids:
            return {}
        loop = asyncio.get_running_loop()
        response = await loop.run_in_executor(
            _SIGNER_POOL, self.client.cancel_orders, order_ids
        )
        logger.info("Bulk cancelled %d orders", len(order_ids))
        return response

    async def cancel_all(self) -> dict:
        loop = asyncio.get_running_loop()
        response = await loop.run_in_executor(
            _SIGNER_POOL, self.client.cancel_all
        )
        logger.info("Cancelled all orders")
        return response

    async def cancel_market_orders(self, condition_id: str, asset_id: str = "") -> dict:
        loop = asyncio.get_running_loop()
        payload = OrderMarketCancelParams(
            market=condition_id or None,
            asset_id=asset_id or None,
        )
        response = await loop.run_in_executor(
            _SIGNER_POOL, self.client.cancel_market_orders, payload
        )
        logger.info("Cancelled market orders — condition=%.8s…", condition_id)
        return response

    # -- Query operations (not hot path) --

    async def get_open_orders(self, asset_id: str = "", market: str = "") -> list[dict]:
        loop = asyncio.get_running_loop()
        params = OpenOrderParams()
        if asset_id:
            params.asset_id = asset_id
        if market:
            params.market = market
        response = await loop.run_in_executor(
            _SIGNER_POOL, self.client.get_open_orders, params
        )
        return response if isinstance(response, list) else []

    async def get_tick_size(self, token_id: str) -> str:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            _SIGNER_POOL, self.client.get_tick_size, token_id
        )

    async def get_balance(self, token_id: str) -> float:
        loop = asyncio.get_running_loop()
        params = BalanceAllowanceParams(
            asset_type=AssetType.CONDITIONAL,
            token_id=token_id,
        )
        response = await loop.run_in_executor(
            _SIGNER_POOL, self.client.get_balance_allowance, params
        )
        return float(response.get("balance", 0.0)) if isinstance(response, dict) else 0.0
