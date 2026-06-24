"""
main.py — Market making bot orchestrator.

Wires all components and runs the event loop:
  - Pricing engine(s) push FairValueUpdate to a bounded queue
  - Decision loop consumes from the queue, applies cancel-first semantics
  - Order sender/canceller tasks consume intents from their own queues
  - Reconciler listens to user-channel WS for state updates
  - Risk manager polls kill-switch in background
  - Metrics task reports latency percentiles periodically

Architecture (asyncio tasks):
  [BinanceFeed WS]  ──┐
                       ├──> [PricingEngine] ──> fv_queue ──> [DecisionLoop]
  [PolymarketFeed WS] ──┘                                        │
                                                    ┌─────────────┴──────────────┐
                                               cancel_queue              place_queue
                                                    │                        │
                                            [CancelSender]           [PlaceSender]
                                                    │                        │
                                                    └────── CLOB API ────────┘
                                                                │
  [UserChannel WS] ──────────────────────────> [Reconciler] ←───┘
  [KillSwitch Poller]
  [Metrics Reporter]
"""
from __future__ import annotations

import asyncio
import argparse
import logging
import math
import time
from pathlib import Path
from typing import Optional

from .config import load_config, AppConfig
from .pricing.binance_feed import BinanceFeed
from .pricing.kraken_feed import KrakenFeed
from .pricing.polymarket_feed import PolymarketFeed
from .pricing.engine import PricingEngine, FairValueUpdate
from .pricing.vol_estimator import MultiScaleEWMAVol
from .execution.clob_wrapper import ClobClientWrapper
from .execution.order_manager import OrderManager
from .strategy.quoter import Quoter
from .state.reconciler import Reconciler
from .risk.limits import RiskManager
from .dashboard import DashboardServer, DashboardState
from .utils.logging import (
    setup_async_logging,
    shutdown_logging,
    LatencyTracker,
)

logger = logging.getLogger(__name__)


def _quote_price_key(quotes) -> tuple[tuple[str, float], ...]:
    return tuple(sorted((q.token_id, q.price) for q in quotes))


class MarketMakingBot:
    """
    Top-level orchestrator. One instance per process.
    """

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.latency = LatencyTracker("critical_path")
        self.dashboard = DashboardState(
            price_source=config.price_source,
            dry_run=config.runtime.dry_run,
        )
        self._dashboard_server: Optional[DashboardServer] = None
        for spec in config.markets:
            self.dashboard.register_configured_market(
                key=spec.state_key,
                symbol=spec.symbol,
                interval=spec.interval,
            )

        # --- Data feeds (shared) ---
        self._price_feeds: dict[str, BinanceFeed | KrakenFeed] = {}
        self._vol_estimators: dict[str, MultiScaleEWMAVol] = {}
        self._poly_feed: Optional[PolymarketFeed] = None

        # --- Per-market pricing engines ---
        self._pricing_engines: list[PricingEngine] = []
        self._fv_queue: asyncio.Queue[FairValueUpdate] = asyncio.Queue(maxsize=64)

        # --- Execution ---
        self._clob: Optional[ClobClientWrapper] = None
        self._order_manager: Optional[OrderManager] = None
        self._quoter: Optional[Quoter] = None

        # --- State ---
        self._reconciler: Optional[Reconciler] = None

        # --- Risk ---
        self._risk: Optional[RiskManager] = None

        # --- Tick size cache ---
        self._tick_sizes: dict[str, str] = {}  # token_id -> tick_size

        # --- Last fair values for threshold check ---
        self._last_fv: dict[str, float] = {}  # market_slug -> last fair value
        self._last_quote_prices: dict[str, tuple[tuple[str, float], ...]] = {}

    async def run(self) -> None:
        """Main entry point — runs until interrupted."""
        cfg = self.config

        # 1. Initialize CLOB client (unless dry-run with no keystore)
        if not cfg.runtime.dry_run and cfg.clob.keystore_path:
            self._clob = ClobClientWrapper(
                keystore_path=cfg.clob.keystore_path,
                gnosis_safe_address=cfg.clob.gnosis_safe_address,
                clob_host=cfg.clob.host,
                chain_id=cfg.clob.chain_id,
                password=cfg.clob.password,
            )
        elif cfg.runtime.dry_run:
            logger.info("DRY RUN mode — CLOB client not initialized")
            self._clob = None
        else:
            raise ValueError("clob.keystore_path required for live trading")

        # 2. Quoter
        self._quoter = Quoter(cfg.strategy, cfg.signals)

        # 3. Order manager
        self._order_manager = OrderManager(
            clob=self._clob,
            dry_run=cfg.runtime.dry_run,
        )

        # 4. Risk manager
        self._risk = RiskManager(cfg.risk)

        # 5. Create data feed callbacks that notify pricing engines and dashboard
        def notify_pricing_engines(token_or_price) -> None:
            for engine in self._pricing_engines:
                engine.notify_data_change(str(token_or_price))

        def on_price_update(symbol: str, price: float) -> None:
            self._vol_estimators[symbol].update(price, time.time())
            self.dashboard.update_external_price(symbol, price)
            notify_pricing_engines(price)

        def on_poly_book_update(token_id: str) -> None:
            if self._poly_feed is not None:
                self.dashboard.update_polymarket_snapshot(
                    token_id,
                    self._poly_feed.get_snapshot(token_id),
                )
            notify_pricing_engines(token_id)

        # 6. Start price feeds (one per unique symbol)
        for spec in cfg.markets:
            if spec.symbol not in self._price_feeds:
                self._vol_estimators[spec.symbol] = MultiScaleEWMAVol()
                if cfg.price_source == "kraken":
                    feed: BinanceFeed | KrakenFeed = KrakenFeed(
                        symbol=spec.symbol,
                        buffer_minutes=cfg.kraken.gk_fetch_minutes,
                        use_futures=cfg.kraken.use_futures,
                        live_price_mode=cfg.kraken.live_price_mode or None,
                        on_price_update=lambda price, symbol=spec.symbol: on_price_update(symbol, price),
                    )
                else:
                    feed = BinanceFeed(
                        symbol=spec.symbol,
                        buffer_minutes=cfg.binance.gk_fetch_minutes,
                        use_futures=cfg.binance.use_futures,
                        live_price_mode=cfg.binance.live_price_mode or "kline_close",
                        on_price_update=lambda price, symbol=spec.symbol: on_price_update(symbol, price),
                    )
                self._price_feeds[spec.symbol] = feed

        # 7. Start Polymarket feed (shared)
        self._poly_feed = PolymarketFeed(
            ws_url=cfg.polymarket.ws_url,
            clob_url=cfg.clob.host,
            on_book_update=on_poly_book_update,
        )

        # 8. Create pricing engines
        for spec in cfg.markets:
            engine = PricingEngine(
                spec=spec,
                price_feed=self._price_feeds[spec.symbol],
                poly_feed=self._poly_feed,
                vol_estimator=self._vol_estimators[spec.symbol],
                fv_queue=self._fv_queue,
                gamma_api_base=cfg.polymarket.gamma_api_base,
                dashboard_state=self.dashboard,
            )
            self._pricing_engines.append(engine)

        # 9. Start reconciler (if live)
        if self._clob is not None:
            creds = self._clob.api_creds
            self._reconciler = Reconciler(
                user_ws_url=cfg.polymarket.user_ws_url,
                api_key=creds.api_key,
                api_secret=creds.api_secret,
                api_passphrase=creds.api_passphrase,
            )
        else:
            # Dry run — use a dummy reconciler with no WS
            self._reconciler = Reconciler(
                user_ws_url=cfg.polymarket.user_ws_url,
                api_key="",
                api_secret="",
                api_passphrase="",
            )

        # --- Start all tasks ---
        logger.info("Starting market making bot...")

        if cfg.runtime.web_ui_enabled:
            self._dashboard_server = DashboardServer(
                state=self.dashboard,
                host=cfg.runtime.web_ui_host,
                port=cfg.runtime.web_ui_port,
            )
            await self._dashboard_server.start()
            logger.info(
                "Dashboard running at http://%s:%d",
                cfg.runtime.web_ui_host,
                cfg.runtime.web_ui_port,
            )

        # Start feeds (threaded — sync calls, never block event loop)
        for feed in self._price_feeds.values():
            feed.start()
        self._poly_feed.start()

        # Wait for price feed bootstrap (sync, blocks briefly during REST fetch)
        for sym, feed in self._price_feeds.items():
            ready = feed.wait_ready(timeout=30)
            if not ready:
                logger.warning("%s bootstrap timed out", sym)
            if math.isfinite(feed.current_price) and feed.current_price > 0:
                self._vol_estimators[sym].update(feed.current_price, time.time())
            self.dashboard.update_external_price(sym, feed.current_price)

        # Start order manager sender/canceller tasks
        await self._order_manager.start()

        # Start risk manager
        await self._risk.start()

        # Seed reconciler from REST (if live)
        if self._clob is not None and not cfg.runtime.dry_run:
            try:
                open_orders = await self._clob.get_open_orders()
                self._reconciler.seed_from_rest(open_orders)
            except Exception as exc:
                logger.warning("Failed to seed reconciler from REST: %s", exc)
            await self._reconciler.start()

        # Start pricing engines
        for engine in self._pricing_engines:
            await engine.start()

        logger.info("Bot running — %d market(s), dry_run=%s",
                     len(cfg.markets), cfg.runtime.dry_run)

        # Start decision loop + metrics reporter
        decision_task = asyncio.create_task(
            self._decision_loop(), name="decision-loop"
        )
        metrics_task = asyncio.create_task(
            self._metrics_loop(), name="metrics-reporter"
        )

        try:
            await asyncio.gather(decision_task, metrics_task)
        except asyncio.CancelledError:
            pass
        finally:
            await self._shutdown()

    async def _decision_loop(self) -> None:
        """
        Consumes FairValueUpdate from the queue.
        On each meaningful change: cancel first, then compute + place new quotes.
        This is the HOT PATH.
        """
        logger.info("Decision loop started")

        while True:
            try:
                update: FairValueUpdate = await self._fv_queue.get()
            except asyncio.CancelledError:
                return

            slug = update.market_slug

            # --- Threshold check: skip if change is too small ---
            if not self._uses_book_mid_price():
                last_fv = self._last_fv.get(slug, math.nan)
                if math.isfinite(last_fv):
                    change = abs(update.fair_value - last_fv)
                    if change < self.config.strategy.fv_change_threshold:
                        self.dashboard.record_threshold_skip(
                            slug,
                            change,
                            self.config.strategy.fv_change_threshold,
                        )
                        continue

                self._last_fv[slug] = update.fair_value

            # --- Staleness check ---
            age_ms = (time.monotonic() - update.timestamp) * 1000
            if age_ms > self.config.strategy.max_fair_value_staleness_ms:
                logger.warning("Stale FV update for %s (%.0fms old) — skipping", slug, age_ms)
                self.dashboard.record_status(
                    slug,
                    "stale_fv_update",
                    f"age_ms={age_ms:.0f}",
                )
                continue

            # --- Kill switch check (O(1) bool read) ---
            if self._risk.kill_switch_active:
                # Cancel everything and skip
                all_ids = self._reconciler.get_all_open_order_ids()
                if all_ids:
                    self._order_manager.dispatch_cancels(all_ids, update.timestamp)
                self.dashboard.record_status(slug, "kill_switch_active")
                continue

            # --- Step 1: Compute desired quotes ---
            # Fetch tick size (cached)
            tick_size = await self._get_tick_size(update.yes_token_id)
            tick_float = float(tick_size)

            # Get current positions from reconciler
            pos_yes = self._reconciler.get_position(update.yes_token_id)
            pos_no = self._reconciler.get_position(update.no_token_id)

            # Get orderbook snapshots for signal context
            yes_snap = self._poly_feed.get_snapshot(update.yes_token_id)
            no_snap = self._poly_feed.get_snapshot(update.no_token_id)

            decision = self._quoter.compute_quotes(
                fair_value=update.fair_value,
                sigma=update.sigma,
                spot=update.spot,
                seconds_to_expiry=update.seconds_to_expiry,
                yes_token_id=update.yes_token_id,
                no_token_id=update.no_token_id,
                tick_size=tick_float,
                yes_best_bid=yes_snap.best_bid,
                yes_best_ask=yes_snap.best_ask,
                no_best_bid=no_snap.best_bid,
                no_best_ask=no_snap.best_ask,
                position_yes=pos_yes,
                position_no=pos_no,
                spread_multiplier=3.0 if update.is_spiking else 1.0,
            )

            yes_bid = next(
                (q.price for q in decision.quotes if q.token_id == update.yes_token_id),
                math.nan,
            )
            no_bid = next(
                (q.price for q in decision.quotes if q.token_id == update.no_token_id),
                math.nan,
            )
            ask = 1 - no_bid if math.isfinite(no_bid) else math.nan
            logger.info(
                "reprice | %s | tau=%.0fs | fv=%.4f | bid=%.4f | ask=%.4f",
                update.vol_state,
                update.seconds_to_expiry,
                update.fair_value,
                yes_bid,
                ask,
            )

            if decision.skip_reason:
                logger.debug("Skip quoting %s: %s", slug, decision.skip_reason)
                self.dashboard.record_quote_decision(
                    update=update,
                    decision=decision,
                    approved_quotes=[],
                    tick_size=tick_size,
                    position_yes=pos_yes,
                    position_no=pos_no,
                    status="quote_skipped",
                    reason=decision.skip_reason,
                )
                continue

            quote_prices = _quote_price_key(decision.quotes)
            yes_ids = self._reconciler.get_open_order_ids(update.yes_token_id)
            no_ids = self._reconciler.get_open_order_ids(update.no_token_id)
            cancel_ids = yes_ids + no_ids
            if self._last_quote_prices.get(slug) == quote_prices and cancel_ids:
                self.dashboard.record_status(slug, "quote_unchanged")
                continue

            # --- Step 2: Cancel all live orders for this market ---
            if cancel_ids:
                self._order_manager.dispatch_cancels(cancel_ids, update.timestamp)

            # --- Step 3: Risk check per quote, then dispatch ---
            open_count = self._reconciler.get_open_order_count()
            approved_quotes = []
            for q in decision.quotes:
                pos = pos_yes if q.token_id == update.yes_token_id else pos_no
                allowed, reason = self._risk.check_can_place(
                    token_id=q.token_id,
                    side=q.side,
                    size=q.size,
                    current_position=pos,
                    open_order_count=open_count,
                )
                if allowed:
                    approved_quotes.append(q)
                else:
                    logger.info("Risk blocked %s %s @ %.4f: %s",
                                q.side, q.token_id[:8], q.price, reason)

            if approved_quotes:
                self._order_manager.dispatch_orders(
                    approved_quotes, tick_size, update.neg_risk, update.timestamp
                )
                self._last_quote_prices[slug] = _quote_price_key(approved_quotes)

            status = "quoted" if approved_quotes else "risk_blocked"
            reason = "" if approved_quotes else "all desired quotes blocked by risk"
            self.dashboard.record_quote_decision(
                update=update,
                decision=decision,
                approved_quotes=approved_quotes,
                tick_size=tick_size,
                position_yes=pos_yes,
                position_no=pos_no,
                status=status,
                reason=reason,
            )

            logger.info(
                "[%s] fv=%.4f spread=%.4f yes_bid=%.4f no_bid=%.4f "
                "cancelled=%d placed=%d",
                slug, update.fair_value, decision.final_spread,
                decision.quotes[0].price if len(decision.quotes) > 0 else 0,
                decision.quotes[1].price if len(decision.quotes) > 1 else 0,
                len(cancel_ids), len(approved_quotes),
            )

    def _uses_book_mid_price(self) -> bool:
        if self.config.price_source == "kraken":
            return self.config.kraken.live_price_mode == "book_mid"
        return self.config.binance.live_price_mode == "book_mid"

    async def _get_tick_size(self, token_id: str) -> str:
        """Cached tick size fetch. First call hits REST, subsequent reads cache."""
        if token_id in self._tick_sizes:
            return self._tick_sizes[token_id]

        if self._clob is not None:
            try:
                ts = await self._clob.get_tick_size(token_id)
                self._tick_sizes[token_id] = ts
                logger.info("Tick size for %.8s…: %s", token_id, ts)
                return ts
            except Exception as exc:
                logger.warning("Failed to get tick size: %s — defaulting to 0.01", exc)

        self._tick_sizes[token_id] = "0.01"
        return "0.01"

    async def _metrics_loop(self) -> None:
        """Periodic metrics reporting — NOT on the hot path."""
        interval = self.config.runtime.metrics_interval_seconds
        while True:
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                return

            # Collect latencies from order manager
            cancel_lats, place_lats = self._order_manager.get_and_reset_latencies()
            self.latency.ingest(cancel_lats, place_lats)
            self.latency.report_and_reset()

            # Log state summary
            state = self._reconciler.state
            logger.info(
                "State: open_orders=%d positions=%s",
                sum(1 for o in state.open_orders.values() if o.status == "LIVE"),
                {k: f"{v:.1f}" for k, v in state.positions.items() if v != 0},
            )

    async def _shutdown(self) -> None:
        logger.info("Shutting down...")

        # Cancel all orders if live
        if self._clob is not None and not self.config.runtime.dry_run:
            try:
                await self._clob.cancel_all()
                logger.info("All orders cancelled on shutdown")
            except Exception as exc:
                logger.error("Failed to cancel orders on shutdown: %s", exc)

        # Stop components in reverse order
        if self._dashboard_server:
            await self._dashboard_server.stop()
        for engine in self._pricing_engines:
            await engine.stop()
        if self._reconciler:
            await self._reconciler.stop()
        if self._order_manager:
            await self._order_manager.stop()
        if self._risk:
            await self._risk.stop()
        if self._poly_feed:
            self._poly_feed.stop()
        for feed in self._price_feeds.values():
            feed.stop()

        shutdown_logging()
        logger.info("Shutdown complete")


def main() -> None:
    parser = argparse.ArgumentParser(description="Polymarket Market Making Bot")
    parser.add_argument(
        "-c", "--config", default="config.yaml",
        help="Path to config.yaml (default: config.yaml)",
    )
    parser.add_argument(
        "--dry-run", action="store_true", default=None,
        help="Override config: enable dry-run mode",
    )
    args = parser.parse_args()

    config = load_config(args.config)

    # CLI override
    if args.dry_run is True:
        # Rebuild runtime config with dry_run=True
        from .config.loader import RuntimeConfig
        config.runtime = RuntimeConfig(
            dry_run=True,
            use_uvloop=config.runtime.use_uvloop,
            log_level=config.runtime.log_level,
            log_file=config.runtime.log_file,
            metrics_interval_seconds=config.runtime.metrics_interval_seconds,
            web_ui_enabled=config.runtime.web_ui_enabled,
            web_ui_host=config.runtime.web_ui_host,
            web_ui_port=config.runtime.web_ui_port,
        )

    # Setup logging
    setup_async_logging(
        level=config.runtime.log_level,
        log_file=config.runtime.log_file,
    )

    # Optional uvloop
    if config.runtime.use_uvloop:
        try:
            import uvloop
            asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
            logger.info("Using uvloop event loop")
        except ImportError:
            logger.warning("uvloop not installed — using default event loop")

    bot = MarketMakingBot(config)

    try:
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        logger.info("Interrupted by user")


if __name__ == "__main__":
    main()
