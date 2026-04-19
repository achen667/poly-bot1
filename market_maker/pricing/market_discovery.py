"""
market_discovery.py — Resolve Polymarket market metadata from the Gamma API (async).
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from typing import Optional

import aiohttp

logger = logging.getLogger(__name__)

GAMMA_API_BASE = "https://gamma-api.polymarket.com"


@dataclass
class MarketInfo:
    slug: str
    yes_token_id: str
    no_token_id: str
    condition_id: str
    start_ts: int
    end_ts: int
    strike: Optional[float] = None
    neg_risk: bool = False


def current_market_slug_ts(base_ts: int, interval_seconds: int) -> int:
    now = int(time.time())
    slot = (now - base_ts) // interval_seconds
    return slot * interval_seconds + base_ts


def next_market_slug_ts(interval_seconds: int, current_slug_ts: int) -> int:
    return current_slug_ts + interval_seconds


async def fetch_market_info(
    crypto: str, interval: str, interval_seconds: int,
    market_start_ts: int,
    gamma_api_base: str = GAMMA_API_BASE,
    timeout: int = 10,
) -> MarketInfo:
    slug = f"{crypto}-updown-{interval}-{market_start_ts}"
    url = f"{gamma_api_base}/markets/slug/{slug}"
    logger.info("[%s] Fetching market info: %s", slug, url)

    async with aiohttp.ClientSession() as session:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
            resp.raise_for_status()
            data = await resp.json()

    raw_ids = data.get("clobTokenIds", "[]")
    token_ids = json.loads(raw_ids) if isinstance(raw_ids, str) else raw_ids

    if len(token_ids) < 2:
        raise ValueError(f"Expected 2 clobTokenIds for {slug}, got: {token_ids}")

    condition_id = data.get("conditionId", "") or data.get("condition_id", "")
    neg_risk = data.get("negRisk", False)
    if isinstance(neg_risk, str):
        neg_risk = neg_risk.lower() == "true"

    start_ts = market_start_ts
    end_ts = market_start_ts + interval_seconds

    logger.info("[%s] yes=%.8s… no=%.8s… cond=%.8s… neg_risk=%s %d→%d",
                slug, token_ids[0], token_ids[1], condition_id, neg_risk, start_ts, end_ts)

    return MarketInfo(
        slug=slug,
        yes_token_id=token_ids[0],
        no_token_id=token_ids[1],
        condition_id=condition_id,
        start_ts=start_ts,
        end_ts=end_ts,
        neg_risk=neg_risk,
    )


async def wait_for_market(
    crypto: str, interval: str, interval_seconds: int,
    market_start_ts: int,
    gamma_api_base: str = GAMMA_API_BASE,
    max_retries: int = 12,
    retry_sleep: int = 5,
) -> MarketInfo:
    for attempt in range(1, max_retries + 1):
        try:
            return await fetch_market_info(
                crypto, interval, interval_seconds, market_start_ts, gamma_api_base
            )
        except Exception as exc:
            logger.warning(
                "[%s-%s-%d] Not listed yet (attempt %d/%d): %s",
                crypto, interval, market_start_ts, attempt, max_retries, exc,
            )
            if attempt < max_retries:
                await asyncio.sleep(retry_sleep)
    raise RuntimeError(
        f"{crypto}-updown-{interval}-{market_start_ts} "
        f"not found after {max_retries} retries."
    )
