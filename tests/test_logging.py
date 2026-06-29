from market_maker.utils.logging import CancelToBBODebugTracker


def test_cancel_to_bbo_tracker_matches_cancel_to_next_bbo_move():
    tracker = CancelToBBODebugTracker()

    tracker.record_cancel_signal("YES", ts_ns=1_000)
    tracker.record_bbo_move(
        "YES",
        old_best_bid=0.40,
        old_best_ask=0.60,
        new_best_bid=0.41,
        new_best_ask=0.60,
        ts_ns=2_500,
    )

    result = tracker.report_and_reset()

    assert result["count"] == 1
    assert result["min_us"] == 1.5
    assert result["p50_us"] == 1.5
    assert result["max_us"] == 1.5
    assert result["pending"] == 0


def test_cancel_to_bbo_tracker_ignores_unchanged_bbo():
    tracker = CancelToBBODebugTracker()

    tracker.record_cancel_signal("YES", ts_ns=1_000)
    tracker.record_bbo_move(
        "YES",
        old_best_bid=0.40,
        old_best_ask=0.60,
        new_best_bid=0.40,
        new_best_ask=0.60,
        ts_ns=2_000,
    )

    result = tracker.report_and_reset()

    assert result == {
        "count": 0,
        "pending": 1,
        "overwritten": 0,
        "unmatched_bbo_moves": 0,
    }


def test_cancel_to_bbo_tracker_counts_overwritten_signals():
    tracker = CancelToBBODebugTracker()

    tracker.record_cancel_signal("YES", ts_ns=1_000)
    tracker.record_cancel_signal("YES", ts_ns=2_000)
    tracker.record_bbo_move(
        "YES",
        old_best_bid=0.40,
        old_best_ask=0.60,
        new_best_bid=0.40,
        new_best_ask=0.59,
        ts_ns=3_000,
    )

    result = tracker.report_and_reset()

    assert result["count"] == 1
    assert result["p50_us"] == 1.0
    assert result["overwritten"] == 1


def test_cancel_to_bbo_tracker_counts_unmatched_bbo_moves():
    tracker = CancelToBBODebugTracker()

    tracker.record_bbo_move(
        "YES",
        old_best_bid=0.40,
        old_best_ask=0.60,
        new_best_bid=0.41,
        new_best_ask=0.60,
        ts_ns=2_000,
    )

    result = tracker.report_and_reset()

    assert result == {
        "count": 0,
        "pending": 0,
        "overwritten": 0,
        "unmatched_bbo_moves": 1,
    }
