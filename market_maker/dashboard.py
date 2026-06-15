"""
dashboard.py — Read-only local Web UI and API state for operator visibility.
"""
from __future__ import annotations

import asyncio
import copy
import math
import threading
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from .pricing.polymarket_feed import OrderbookSnapshot
from .strategy.quoter import DesiredQuote, QuoteDecision

if TYPE_CHECKING:
    from .pricing.engine import FairValueUpdate


def _now() -> float:
    return time.time()


def _clean_float(value: float) -> Optional[float]:
    if value is None:
        return None
    try:
        value_f = float(value)
    except (TypeError, ValueError):
        return None
    return value_f if math.isfinite(value_f) else None


def _quote_to_dict(quote: DesiredQuote) -> dict:
    return {
        "token_id": quote.token_id,
        "side": quote.side,
        "price": _clean_float(quote.price),
        "size": _clean_float(quote.size),
    }


def _book_to_dict(snapshot: OrderbookSnapshot) -> dict:
    return {
        "token_id": snapshot.token_id,
        "best_bid": _clean_float(snapshot.best_bid),
        "best_ask": _clean_float(snapshot.best_ask),
        "mid": _clean_float(snapshot.mid),
        "spread": _clean_float(snapshot.spread),
        "updated_at": _now(),
    }


@dataclass
class DashboardMarket:
    configured_key: str
    symbol: str
    interval: str
    slug: str = ""
    condition_id: str = ""
    yes_token_id: str = ""
    no_token_id: str = ""
    neg_risk: bool = False
    price_source: str = ""
    external_price: Optional[float] = None
    external_price_updated_at: Optional[float] = None
    polymarket: dict = field(default_factory=lambda: {"yes": None, "no": None})
    fair_value: Optional[float] = None
    sigma: Optional[float] = None
    current_iv: Optional[float] = None
    spot: Optional[float] = None
    seconds_to_expiry: Optional[int] = None
    fv_updated_at: Optional[float] = None
    tick_size: Optional[str] = None
    final_spread: Optional[float] = None
    position_yes: Optional[float] = None
    position_no: Optional[float] = None
    quotes: dict = field(default_factory=lambda: {"yes": None, "no": None})
    raw_quotes: list[dict] = field(default_factory=list)
    status: str = "initializing"
    status_reason: str = ""
    quote_updated_at: Optional[float] = None


class DashboardState:
    """Thread-safe state container serialized by the local dashboard API."""

    def __init__(self, price_source: str, dry_run: bool) -> None:
        self._lock = threading.Lock()
        self._price_source = price_source
        self._dry_run = dry_run
        self._started_at = _now()
        self._markets: dict[str, DashboardMarket] = {}
        self._token_to_market: dict[str, tuple[str, str]] = {}
        self._symbol_to_keys: dict[str, set[str]] = {}

    def register_configured_market(self, key: str, symbol: str, interval: str) -> None:
        with self._lock:
            market = self._markets.get(key)
            if market is None:
                market = DashboardMarket(
                    configured_key=key,
                    symbol=symbol,
                    interval=interval,
                    price_source=self._price_source,
                )
                self._markets[key] = market
            else:
                market.symbol = symbol
                market.interval = interval
                market.price_source = self._price_source
            self._symbol_to_keys.setdefault(symbol, set()).add(key)

    def register_active_market(
        self,
        key: str,
        slug: str,
        condition_id: str,
        yes_token_id: str,
        no_token_id: str,
        neg_risk: bool,
    ) -> None:
        with self._lock:
            existing_key = key if key in self._markets else None
            if existing_key is None:
                for market_key, candidate in self._markets.items():
                    if candidate.configured_key == key:
                        existing_key = market_key
                        break
            market = self._markets.pop(existing_key, None) if existing_key is not None else None
            if market is None:
                market = DashboardMarket(
                    configured_key=key,
                    symbol="",
                    interval="",
                    price_source=self._price_source,
                )
            if market.symbol:
                keys = self._symbol_to_keys.setdefault(market.symbol, set())
                if existing_key is not None:
                    keys.discard(existing_key)
                keys.discard(key)
                keys.add(slug)
            for old_token_id in (market.yes_token_id, market.no_token_id):
                if old_token_id:
                    self._token_to_market.pop(old_token_id, None)
            self._markets[slug] = market
            market.slug = slug
            market.condition_id = condition_id
            market.yes_token_id = yes_token_id
            market.no_token_id = no_token_id
            market.neg_risk = neg_risk
            market.status = "market_ready"
            market.status_reason = ""
            self._token_to_market[yes_token_id] = (slug, "yes")
            self._token_to_market[no_token_id] = (slug, "no")

    def update_external_price(self, symbol: str, price: float) -> None:
        now = _now()
        with self._lock:
            for key in self._symbol_to_keys.get(symbol, set()):
                market = self._markets.get(key)
                if market is None:
                    continue
                market.external_price = _clean_float(price)
                market.external_price_updated_at = now

    def update_polymarket_snapshot(self, token_id: str, snapshot: OrderbookSnapshot) -> None:
        with self._lock:
            mapping = self._token_to_market.get(token_id)
            if mapping is None:
                return
            key, side = mapping
            market = self._markets.get(key)
            if market is None:
                return
            market.polymarket[side] = _book_to_dict(snapshot)

    def record_fair_value(self, update: FairValueUpdate) -> None:
        now = _now()
        with self._lock:
            market = self._markets.get(update.market_slug)
            if market is None:
                market = DashboardMarket(
                    configured_key=update.market_slug,
                    symbol="",
                    interval="",
                    price_source=self._price_source,
                    slug=update.market_slug,
                )
                self._markets[update.market_slug] = market
            market.fair_value = _clean_float(update.fair_value)
            market.sigma = _clean_float(update.sigma)
            market.current_iv = _clean_float(update.current_iv)
            market.spot = _clean_float(update.spot)
            market.seconds_to_expiry = update.seconds_to_expiry
            market.condition_id = update.condition_id
            market.yes_token_id = update.yes_token_id
            market.no_token_id = update.no_token_id
            market.neg_risk = update.neg_risk
            market.fv_updated_at = now

    def record_threshold_skip(self, slug: str, change: float, threshold: float) -> None:
        with self._lock:
            market = self._markets.get(slug)
            if market is None:
                return
            market.status = "threshold_skipped"
            market.status_reason = f"fv_change={change:.6f} threshold={threshold:.6f}"
            market.quote_updated_at = _now()

    def record_quote_decision(
        self,
        update: FairValueUpdate,
        decision: QuoteDecision,
        approved_quotes: list[DesiredQuote],
        tick_size: str,
        position_yes: float,
        position_no: float,
        status: str,
        reason: str = "",
    ) -> None:
        quote_by_side = {"yes": None, "no": None}
        for quote in approved_quotes:
            if quote.token_id == update.yes_token_id:
                quote_by_side["yes"] = _quote_to_dict(quote)
            elif quote.token_id == update.no_token_id:
                quote_by_side["no"] = _quote_to_dict(quote)

        with self._lock:
            market = self._markets.get(update.market_slug)
            if market is None:
                market = DashboardMarket(
                    configured_key=update.market_slug,
                    symbol="",
                    interval="",
                    price_source=self._price_source,
                    slug=update.market_slug,
                )
                self._markets[update.market_slug] = market
            market.tick_size = tick_size
            market.final_spread = _clean_float(decision.final_spread)
            market.position_yes = _clean_float(position_yes)
            market.position_no = _clean_float(position_no)
            market.quotes = quote_by_side
            market.raw_quotes = [_quote_to_dict(q) for q in approved_quotes]
            market.status = status
            market.status_reason = reason
            market.quote_updated_at = _now()

    def record_status(self, slug: str, status: str, reason: str = "") -> None:
        with self._lock:
            market = self._markets.get(slug)
            if market is None:
                return
            market.status = status
            market.status_reason = reason
            market.quote_updated_at = _now()

    def snapshot(self) -> dict:
        with self._lock:
            markets = [copy.deepcopy(m.__dict__) for m in self._markets.values()]
        now = _now()
        markets.sort(key=lambda m: (m.get("symbol") or "", m.get("interval") or "", m.get("slug") or ""))
        return {
            "version": 1,
            "now": now,
            "started_at": self._started_at,
            "dry_run": self._dry_run,
            "price_source": self._price_source,
            "markets": markets,
        }


def create_dashboard_app(state: DashboardState):
    from fastapi import FastAPI
    from fastapi.responses import HTMLResponse

    app = FastAPI(title="Market Maker Dashboard")

    @app.get("/api/state")
    async def api_state() -> dict:
        return state.snapshot()

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        return DASHBOARD_HTML

    return app


class DashboardServer:
    def __init__(self, state: DashboardState, host: str, port: int) -> None:
        self.state = state
        self.host = host
        self.port = port
        self._server = None
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        import uvicorn

        app = create_dashboard_app(self.state)
        config = uvicorn.Config(
            app,
            host=self.host,
            port=self.port,
            log_level="warning",
            access_log=False,
        )
        self._server = uvicorn.Server(config)
        self._task = asyncio.create_task(self._server.serve(), name="dashboard-server")

    async def stop(self) -> None:
        if self._server is not None:
            self._server.should_exit = True
        if self._task and not self._task.done():
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except asyncio.TimeoutError:
                self._task.cancel()
                try:
                    await self._task
                except asyncio.CancelledError:
                    pass


DASHBOARD_HTML = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Market Maker Dashboard</title>
  <style>
    :root {
      --bg: #f7f8fa;
      --panel: #ffffff;
      --text: #17202a;
      --muted: #667085;
      --line: #d8dee8;
      --good: #0f7b55;
      --warn: #9a5b00;
      --bad: #b42318;
      --blue: #1f5eff;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      letter-spacing: 0;
    }
    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      padding: 18px 24px;
      border-bottom: 1px solid var(--line);
      background: var(--panel);
      position: sticky;
      top: 0;
      z-index: 10;
    }
    h1 {
      margin: 0;
      font-size: 20px;
      font-weight: 700;
    }
    .meta {
      display: flex;
      gap: 8px;
      align-items: center;
      flex-wrap: wrap;
      color: var(--muted);
      font-size: 13px;
    }
    .badge {
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 4px 8px;
      background: #fff;
      color: var(--muted);
      white-space: nowrap;
    }
    main { padding: 18px 24px 28px; }
    .market {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      margin-bottom: 14px;
      overflow: hidden;
    }
    .market-head {
      display: flex;
      justify-content: space-between;
      gap: 14px;
      padding: 14px 16px;
      border-bottom: 1px solid var(--line);
      align-items: center;
    }
    .market-title {
      min-width: 0;
    }
    .market-title strong {
      display: block;
      font-size: 16px;
      overflow-wrap: anywhere;
    }
    .market-title span {
      display: block;
      margin-top: 3px;
      color: var(--muted);
      font-size: 12px;
      overflow-wrap: anywhere;
    }
    .status {
      border-radius: 6px;
      padding: 5px 9px;
      font-size: 12px;
      font-weight: 700;
      white-space: nowrap;
      color: #fff;
      background: var(--blue);
    }
    .status.warn { background: var(--warn); }
    .status.bad { background: var(--bad); }
    .grid {
      display: grid;
      grid-template-columns: repeat(6, minmax(140px, 1fr));
      border-bottom: 1px solid var(--line);
    }
    .chart-wrap {
      padding: 12px 16px 14px;
      border-bottom: 1px solid var(--line);
    }
    .chart-top {
      display: flex;
      justify-content: space-between;
      gap: 12px;
      align-items: flex-start;
      margin-bottom: 8px;
    }
    .legend {
      display: flex;
      gap: 8px 12px;
      flex-wrap: wrap;
      justify-content: flex-end;
      font-size: 11px;
      color: var(--muted);
    }
    .legend-item {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      white-space: nowrap;
    }
    .legend-line {
      display: inline-block;
      width: 18px;
      height: 0;
      border-top: 3px solid currentColor;
    }
    .legend-line.dashed { border-top-style: dashed; }
    .chart-canvas {
      display: block;
      width: 100%;
      height: 500px;
    }
    .vol-chart-canvas {
      display: block;
      width: 100%;
      height: 260px;
    }
    .axis-note {
      color: var(--muted);
      font-size: 11px;
      margin-top: 6px;
    }
    .cell {
      min-height: 76px;
      padding: 12px 14px;
      border-right: 1px solid var(--line);
    }
    .cell:last-child { border-right: 0; }
    .label {
      color: var(--muted);
      font-size: 12px;
      margin-bottom: 7px;
    }
    .value {
      font-size: 20px;
      font-weight: 700;
      line-height: 1.15;
      overflow-wrap: anywhere;
    }
    .sub {
      color: var(--muted);
      font-size: 12px;
      margin-top: 6px;
      overflow-wrap: anywhere;
    }
    .tokens {
      display: grid;
      grid-template-columns: 1fr 1fr;
    }
    .token {
      padding: 13px 16px 15px;
      border-right: 1px solid var(--line);
    }
    .token:last-child { border-right: 0; }
    .token h2 {
      margin: 0 0 10px;
      font-size: 14px;
    }
    .row {
      display: grid;
      grid-template-columns: repeat(4, minmax(72px, 1fr));
      gap: 8px;
    }
    .metric {
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 8px;
      min-height: 58px;
    }
    .metric .label { margin-bottom: 4px; }
    .metric .value { font-size: 16px; }
    .empty {
      padding: 28px;
      color: var(--muted);
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
    }
    @media (max-width: 980px) {
      .grid { grid-template-columns: repeat(2, minmax(140px, 1fr)); }
      .tokens { grid-template-columns: 1fr; }
      .token { border-right: 0; border-bottom: 1px solid var(--line); }
      .token:last-child { border-bottom: 0; }
    }
    @media (max-width: 560px) {
      header { align-items: flex-start; flex-direction: column; padding: 14px; }
      main { padding: 12px; }
      .market-head { align-items: flex-start; flex-direction: column; }
      .chart-top { flex-direction: column; }
      .legend { justify-content: flex-start; }
      .chart-canvas { height: 200px; }
      .grid { grid-template-columns: 1fr; }
      .cell { border-right: 0; border-bottom: 1px solid var(--line); }
      .cell:last-child { border-bottom: 0; }
      .row { grid-template-columns: repeat(2, minmax(72px, 1fr)); }
    }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Market Maker Dashboard</h1>
      <div class="meta" id="summary"></div>
    </div>
    <div class="meta">
      <span class="badge" id="refresh">refreshing</span>
      <span class="badge"><a href="/api/state">/api/state</a></span>
    </div>
  </header>
  <main id="app"><div class="empty">Loading dashboard state...</div></main>
  <script>
    const app = document.getElementById("app");
    const summary = document.getElementById("summary");
    const refresh = document.getElementById("refresh");
    const HISTORY_WINDOW_SECONDS = 30;
    const chartHistory = new Map();
    const volHistory = new Map();
    let lastData = null;
    const CHART_SERIES = [
      { key: "crypto", label: "Crypto", axis: "right", color: "#17202a", width: 2.5 },
      { key: "yesBid", label: "YES bid", axis: "left", color: "#0f7b55", width: 1.8 },
      { key: "yesAsk", label: "YES ask", axis: "left", color: "#2ab88f", width: 1.8 },
      { key: "yesQuote", label: "YES quote", axis: "left", color: "#1f5eff", width: 2, dash: [6, 4] },
      { key: "noBid", label: "NO bid", axis: "left", color: "#9a5b00", width: 1.8 },
      { key: "noAsk", label: "NO ask", axis: "left", color: "#d4942e", width: 1.8 },
      { key: "noQuote", label: "NO quote", axis: "left", color: "#b42318", width: 2, dash: [6, 4] },
    ];
    const VOL_SERIES = [
      { key: "sigma", label: "Sigma", color: "#1f5eff", width: 2.2 },
      { key: "currentIv", label: "Current IV", color: "#b42318", width: 2.2, dash: [6, 4] },
    ];

    function fmt(value, digits = 4) {
      if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
      return Number(value).toLocaleString(undefined, { maximumFractionDigits: digits });
    }

    function valueOrNull(value) {
      if (value === null || value === undefined) return null;
      const number = Number(value);
      return Number.isFinite(number) ? number : null;
    }

    function marketKey(m) {
      return String(m.slug || m.configured_key || m.condition_id || "market");
    }

    function chartDomId(key) {
      return `chart-${String(key).replace(/[^a-zA-Z0-9_-]/g, "_")}`;
    }

    function volChartDomId(key) {
      return `vol-chart-${String(key).replace(/[^a-zA-Z0-9_-]/g, "_")}`;
    }

    function age(ts, now) {
      if (!ts) return "no data";
      const seconds = Math.max(0, now - ts);
      if (seconds < 1) return "<1s ago";
      if (seconds < 60) return `${seconds.toFixed(0)}s ago`;
      return `${(seconds / 60).toFixed(1)}m ago`;
    }

    function statusClass(status) {
      if (["quoted", "market_ready"].includes(status)) return "";
      if (["threshold_skipped", "stale_fv_update"].includes(status)) return "warn";
      return "bad";
    }

    function metric(label, value, sub = "") {
      return `<div class="metric"><div class="label">${label}</div><div class="value">${value}</div>${sub ? `<div class="sub">${sub}</div>` : ""}</div>`;
    }

    function chartLegend() {
      return CHART_SERIES.map((series) => `
        <span class="legend-item" style="color: ${series.color}">
          <span class="legend-line ${series.dash ? "dashed" : ""}"></span>${series.label}
        </span>
      `).join("");
    }

    function volChartLegend() {
      return VOL_SERIES.map((series) => `
        <span class="legend-item" style="color: ${series.color}">
          <span class="legend-line ${series.dash ? "dashed" : ""}"></span>${series.label}
        </span>
      `).join("");
    }

    function recordHistorySample(m, now) {
      const key = marketKey(m);
      const sample = {
        ts: now,
        crypto: valueOrNull(m.external_price),
        yesBid: valueOrNull(m.polymarket?.yes?.best_bid),
        yesAsk: valueOrNull(m.polymarket?.yes?.best_ask),
        yesQuote: valueOrNull(m.quotes?.yes?.price),
        noBid: valueOrNull(m.polymarket?.no?.best_bid),
        noAsk: valueOrNull(m.polymarket?.no?.best_ask),
        noQuote: valueOrNull(m.quotes?.no?.price),
      };
      const cutoff = now - HISTORY_WINDOW_SECONDS;
      const history = chartHistory.get(key) || [];
      history.push(sample);
      while (history.length && history[0].ts < cutoff) {
        history.shift();
      }
      chartHistory.set(key, history);
    }

    function recordVolHistorySample(m, now) {
      const key = marketKey(m);
      const sample = {
        ts: now,
        sigma: valueOrNull(m.sigma),
        currentIv: valueOrNull(m.current_iv),
      };
      const history = volHistory.get(key) || [];
      const last = history[history.length - 1];
      if (!last || last.ts !== sample.ts || last.sigma !== sample.sigma || last.currentIv !== sample.currentIv) {
        history.push(sample);
      }
      volHistory.set(key, history);
    }

    function cryptoBoundsForHistory(history, latestCrypto) {
      let center = valueOrNull(latestCrypto);
      if (center === null) {
        for (let i = history.length - 1; i >= 0; i -= 1) {
          if (valueOrNull(history[i].crypto) !== null) {
            center = history[i].crypto;
            break;
          }
        }
      }
      if (center === null) return null;
      let maxDeviation = 0;
      for (const point of history) {
        const value = valueOrNull(point.crypto);
        if (value !== null) {
          maxDeviation = Math.max(maxDeviation, Math.abs(value - center));
        }
      }
      const minimumHalfRange = Math.max(Math.abs(center) * 0.0005, 1);
      const halfRange = Math.max(maxDeviation * 1.2, minimumHalfRange);
      return { min: center - halfRange, max: center + halfRange, center, halfRange };
    }

    function drawSeries(ctx, history, series, xFor, yFor) {
      ctx.save();
      ctx.strokeStyle = series.color;
      ctx.lineWidth = series.width || 1.8;
      ctx.setLineDash(series.dash || []);
      ctx.beginPath();
      let drawing = false;
      for (const point of history) {
        const value = valueOrNull(point[series.key]);
        if (value === null) {
          drawing = false;
          continue;
        }
        const x = xFor(point.ts);
        const y = yFor(value);
        if (!drawing) {
          ctx.moveTo(x, y);
          drawing = true;
        } else {
          ctx.lineTo(x, y);
        }
      }
      ctx.stroke();
      ctx.restore();
    }

    function drawDualAxisChart(canvas, history, now, latestCrypto) {
      const cssWidth = canvas.clientWidth;
      const cssHeight = canvas.clientHeight;
      if (!cssWidth || !cssHeight) return;

      const dpr = window.devicePixelRatio || 1;
      const width = Math.floor(cssWidth * dpr);
      const height = Math.floor(cssHeight * dpr);
      if (canvas.width !== width || canvas.height !== height) {
        canvas.width = width;
        canvas.height = height;
      }

      const ctx = canvas.getContext("2d");
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, cssWidth, cssHeight);

      const chart = { left: 46, right: cssWidth - 58, top: 16, bottom: cssHeight - 30 };
      const chartWidth = Math.max(1, chart.right - chart.left);
      const chartHeight = Math.max(1, chart.bottom - chart.top);
      const start = now - HISTORY_WINDOW_SECONDS;
      const leftY = (value) => chart.bottom - Math.max(0, Math.min(1, value)) * chartHeight;
      const xFor = (ts) => chart.left + ((ts - start) / HISTORY_WINDOW_SECONDS) * chartWidth;
      const cryptoBounds = cryptoBoundsForHistory(history, latestCrypto);
      const rightY = (value) => {
        if (!cryptoBounds) return chart.bottom;
        return chart.bottom - ((value - cryptoBounds.min) / (cryptoBounds.max - cryptoBounds.min)) * chartHeight;
      };

      ctx.font = "11px ui-sans-serif, system-ui, sans-serif";
      ctx.textBaseline = "middle";
      ctx.strokeStyle = "#d8dee8";
      ctx.lineWidth = 1;
      ctx.fillStyle = "#667085";
      for (const value of [0, 0.25, 0.5, 0.75, 1]) {
        const y = leftY(value);
        ctx.beginPath();
        ctx.moveTo(chart.left, y);
        ctx.lineTo(chart.right, y);
        ctx.stroke();
        ctx.fillText(value.toFixed(2), 4, y);
      }

      ctx.strokeStyle = "#aeb8c6";
      ctx.beginPath();
      ctx.moveTo(chart.left, chart.top);
      ctx.lineTo(chart.left, chart.bottom);
      ctx.lineTo(chart.right, chart.bottom);
      ctx.lineTo(chart.right, chart.top);
      ctx.stroke();

      if (cryptoBounds) {
        ctx.textAlign = "right";
        ctx.fillStyle = "#667085";
        ctx.fillText(fmt(cryptoBounds.max, 2), cssWidth - 4, chart.top);
        ctx.fillText(fmt(cryptoBounds.center, 2), cssWidth - 4, rightY(cryptoBounds.center));
        ctx.fillText(fmt(cryptoBounds.min, 2), cssWidth - 4, chart.bottom);
      }

      ctx.textBaseline = "alphabetic";
      ctx.textAlign = "left";
      ctx.fillStyle = "#667085";
      ctx.fillText("-30s", chart.left, cssHeight - 8);
      ctx.textAlign = "right";
      ctx.fillText("now", chart.right, cssHeight - 8);

      const hasAnyData = history.some((point) =>
        CHART_SERIES.some((series) => valueOrNull(point[series.key]) !== null)
      );
      if (!hasAnyData) {
        ctx.textAlign = "center";
        ctx.textBaseline = "middle";
        ctx.fillStyle = "#667085";
        ctx.fillText("Waiting for chart data", cssWidth / 2, cssHeight / 2);
        return;
      }

      for (const series of CHART_SERIES) {
        if (series.axis === "right" && cryptoBounds) {
          drawSeries(ctx, history, series, xFor, rightY);
        } else if (series.axis === "left") {
          drawSeries(ctx, history, series, xFor, leftY);
        }
      }
    }

    function volatilityBoundsForHistory(history) {
      let min = Infinity;
      let max = -Infinity;
      for (const point of history) {
        for (const series of VOL_SERIES) {
          const value = valueOrNull(point[series.key]);
          if (value !== null) {
            min = Math.min(min, value);
            max = Math.max(max, value);
          }
        }
      }
      if (!Number.isFinite(min) || !Number.isFinite(max)) return null;
      const span = Math.max(max - min, Math.abs(max) * 0.02, 0.01);
      const padding = span * 0.12;
      return { min: Math.max(0, min - padding), max: max + padding };
    }

    function drawVolatilityChart(canvas, history, now) {
      const cssWidth = canvas.clientWidth;
      const cssHeight = canvas.clientHeight;
      if (!cssWidth || !cssHeight) return;

      const dpr = window.devicePixelRatio || 1;
      const width = Math.floor(cssWidth * dpr);
      const height = Math.floor(cssHeight * dpr);
      if (canvas.width !== width || canvas.height !== height) {
        canvas.width = width;
        canvas.height = height;
      }

      const ctx = canvas.getContext("2d");
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, cssWidth, cssHeight);

      const chart = { left: 54, right: cssWidth - 16, top: 16, bottom: cssHeight - 30 };
      const chartWidth = Math.max(1, chart.right - chart.left);
      const chartHeight = Math.max(1, chart.bottom - chart.top);
      const bounds = volatilityBoundsForHistory(history);
      const firstTs = history.length ? history[0].ts : now;
      const start = Math.min(firstTs, now);
      const spanSeconds = Math.max(1, now - start);
      const xFor = (ts) => chart.left + ((ts - start) / spanSeconds) * chartWidth;

      ctx.font = "11px ui-sans-serif, system-ui, sans-serif";
      ctx.textBaseline = "middle";
      ctx.strokeStyle = "#d8dee8";
      ctx.lineWidth = 1;
      ctx.fillStyle = "#667085";

      if (!bounds) {
        ctx.textAlign = "center";
        ctx.fillText("Waiting for volatility data", cssWidth / 2, cssHeight / 2);
        return;
      }

      const yFor = (value) => chart.bottom - ((value - bounds.min) / (bounds.max - bounds.min)) * chartHeight;
      for (let i = 0; i <= 4; i += 1) {
        const value = bounds.min + ((bounds.max - bounds.min) * i / 4);
        const y = yFor(value);
        ctx.beginPath();
        ctx.moveTo(chart.left, y);
        ctx.lineTo(chart.right, y);
        ctx.stroke();
        ctx.textAlign = "right";
        ctx.fillText(fmt(value), chart.left - 6, y);
      }

      ctx.strokeStyle = "#aeb8c6";
      ctx.beginPath();
      ctx.moveTo(chart.left, chart.top);
      ctx.lineTo(chart.left, chart.bottom);
      ctx.lineTo(chart.right, chart.bottom);
      ctx.lineTo(chart.right, chart.top);
      ctx.stroke();

      ctx.textBaseline = "alphabetic";
      ctx.fillStyle = "#667085";
      ctx.textAlign = "left";
      ctx.fillText(history.length ? "market start" : "start", chart.left, cssHeight - 8);
      ctx.textAlign = "right";
      ctx.fillText("now", chart.right, cssHeight - 8);

      for (const series of VOL_SERIES) {
        drawSeries(ctx, history, series, xFor, yFor);
      }
    }

    function drawAllCharts(data) {
      const now = data.now || Date.now() / 1000;
      for (const market of data.markets) {
        const key = marketKey(market);
        const canvas = document.getElementById(chartDomId(key));
        if (canvas) {
          drawDualAxisChart(canvas, chartHistory.get(key) || [], now, valueOrNull(market.external_price));
        }
        const volCanvas = document.getElementById(volChartDomId(key));
        if (volCanvas) {
          drawVolatilityChart(volCanvas, volHistory.get(key) || [], now);
        }
      }
    }

    function tokenBlock(name, book, quote, now) {
      const b = book || {};
      const q = quote || {};
      return `
        <section class="token">
          <h2>${name}</h2>
          <div class="row">
            ${metric("Poly Bid", fmt(b.best_bid))}
            ${metric("Poly Ask", fmt(b.best_ask))}
            ${metric("Poly Mid", fmt(b.mid), age(b.updated_at, now))}
            ${metric("Bot Quote", fmt(q.price), q.size ? `${q.side} x ${fmt(q.size, 2)}` : "")}
          </div>
        </section>
      `;
    }

    function render(data) {
      const now = data.now || Date.now() / 1000;
      for (const market of data.markets) {
        recordHistorySample(market, now);
        recordVolHistorySample(market, now);
      }
      summary.innerHTML = `
        <span class="badge">${data.price_source}</span>
        <span class="badge">${data.dry_run ? "dry run" : "live"}</span>
        <span class="badge">${data.markets.length} market${data.markets.length === 1 ? "" : "s"}</span>
      `;
      if (!data.markets.length) {
        app.innerHTML = `<div class="empty">No markets registered yet.</div>`;
        return;
      }
      app.innerHTML = data.markets.map((m) => `
        <article class="market">
          <div class="market-head">
            <div class="market-title">
              <strong>${m.slug || m.configured_key}</strong>
              <span>${m.symbol || "—"} ${m.interval || ""} · ${m.condition_id || "condition pending"}</span>
            </div>
            <div class="status ${statusClass(m.status)}">${m.status || "unknown"}</div>
          </div>
          <div class="grid">
            <div class="cell"><div class="label">${m.price_source} Price</div><div class="value">${fmt(m.external_price, 2)}</div><div class="sub">${age(m.external_price_updated_at, now)}</div></div>
            <div class="cell"><div class="label">Fair Value</div><div class="value">${fmt(m.fair_value)}</div><div class="sub">${age(m.fv_updated_at, now)}</div></div>
            <div class="cell"><div class="label">Spread</div><div class="value">${fmt(m.final_spread)}</div><div class="sub">tick ${m.tick_size || "—"}</div></div>
            <div class="cell"><div class="label">Sigma</div><div class="value">${fmt(m.sigma)}</div><div class="sub">${fmt(m.seconds_to_expiry, 0)}s to expiry</div></div>
            <div class="cell"><div class="label">Current IV</div><div class="value">${fmt(m.current_iv)}</div><div class="sub">smoothed implied vol</div></div>
            <div class="cell"><div class="label">Positions</div><div class="value">Y ${fmt(m.position_yes, 2)} / N ${fmt(m.position_no, 2)}</div><div class="sub">${m.status_reason || age(m.quote_updated_at, now)}</div></div>
          </div>
          <section class="chart-wrap">
            <div class="chart-top">
              <div class="label">30s price history</div>
              <div class="legend">${chartLegend()}</div>
            </div>
            <canvas class="chart-canvas" id="${chartDomId(marketKey(m))}" aria-label="${m.slug || m.configured_key} live price chart"></canvas>
            <div class="axis-note">Left: Polymarket 0.00-1.00 · Right: crypto centered on latest price</div>
          </section>
          <section class="chart-wrap">
            <div class="chart-top">
              <div class="label">Market-period volatility history</div>
              <div class="legend">${volChartLegend()}</div>
            </div>
            <canvas class="vol-chart-canvas" id="${volChartDomId(marketKey(m))}" aria-label="${m.slug || m.configured_key} sigma and current IV chart"></canvas>
            <div class="axis-note">Autoscaled annualized volatility · resets when the market slug changes</div>
          </section>
          <div class="tokens">
            ${tokenBlock("YES", m.polymarket.yes, m.quotes.yes, now)}
            ${tokenBlock("NO", m.polymarket.no, m.quotes.no, now)}
          </div>
        </article>
      `).join("");
      drawAllCharts(data);
    }

    async function load() {
      try {
        const response = await fetch("/api/state", { cache: "no-store" });
        const data = await response.json();
        lastData = data;
        render(data);
        refresh.textContent = `updated ${new Date().toLocaleTimeString()}`;
      } catch (err) {
        refresh.textContent = "disconnected";
      }
    }

    load();
    setInterval(load, 750);
    window.addEventListener("resize", () => {
      if (lastData) drawAllCharts(lastData);
    });
  </script>
</body>
</html>
"""
