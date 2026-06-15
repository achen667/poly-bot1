import json
import math

from market_maker.pricing.binance_feed import BinanceFeed
from market_maker.pricing.kraken_feed import KrakenFeed


def test_binance_book_ticker_updates_midpoint_once_per_change():
    updates = []
    feed = BinanceFeed(
        "BTCUSDT",
        live_price_mode="book_mid",
        on_price_update=updates.append,
    )

    msg = {
        "e": "bookTicker",
        "s": "BTCUSDT",
        "b": "100.0",
        "B": "1.0",
        "a": "102.0",
        "A": "1.0",
    }
    feed._handle_book_ticker_message(json.dumps(msg))
    feed._handle_book_ticker_message(json.dumps(msg))

    assert feed.current_price == 101.0
    assert updates == [101.0]


def test_binance_book_mid_keeps_kline_bars_without_overwriting_price():
    feed = BinanceFeed("BTCUSDT", live_price_mode="book_mid")
    feed._handle_book_ticker_message(json.dumps({
        "e": "bookTicker",
        "s": "BTCUSDT",
        "b": "100.0",
        "a": "102.0",
    }))

    feed._handle_message(json.dumps({
        "e": "kline",
        "k": {
            "t": 60_000,
            "o": "99.0",
            "h": "105.0",
            "l": "98.0",
            "c": "104.0",
            "v": "10.0",
            "x": True,
        },
    }))

    assert feed.current_price == 101.0
    assert list(feed._bars)[-1]["close"] == 104.0


def test_binance_book_ticker_ignores_invalid_bbo():
    updates = []
    feed = BinanceFeed(
        "BTCUSDT",
        live_price_mode="book_mid",
        on_price_update=updates.append,
    )

    feed._handle_book_ticker_message(json.dumps({
        "e": "bookTicker",
        "s": "BTCUSDT",
        "b": "103.0",
        "a": "102.0",
    }))

    assert math.isnan(feed.current_price)
    assert updates == []


def test_kraken_spot_ticker_bbo_updates_midpoint():
    updates = []
    feed = KrakenFeed(
        "BTCUSDT",
        live_price_mode="book_mid",
        on_price_update=updates.append,
    )

    feed._handle_spot_message(json.dumps({
        "channel": "ticker",
        "type": "update",
        "data": [{
            "symbol": "BTC/USD",
            "bid": 100.0,
            "ask": 102.0,
        }],
    }))

    assert feed.current_price == 101.0
    assert updates == [101.0]


def test_kraken_futures_book_snapshot_and_deltas_update_midpoint():
    updates = []
    feed = KrakenFeed(
        "BTCUSDT",
        use_futures=True,
        live_price_mode="book_mid",
        on_price_update=updates.append,
    )

    feed._handle_futures_message(json.dumps({
        "feed": "book_snapshot",
        "product_id": "PI_XBTUSD",
        "bids": [{"price": 100.0, "qty": 1.0}],
        "asks": [{"price": 102.0, "qty": 1.0}],
    }))
    feed._handle_futures_message(json.dumps({
        "feed": "book",
        "product_id": "PI_XBTUSD",
        "side": "sell",
        "price": 101.0,
        "qty": 2.0,
    }))
    feed._handle_futures_message(json.dumps({
        "feed": "book",
        "product_id": "PI_XBTUSD",
        "side": "sell",
        "price": 101.0,
        "qty": 0.0,
    }))

    assert feed.current_price == 101.0
    assert updates == [101.0, 100.5, 101.0]
