import math

from market_maker.pricing.vol_estimator import MultiScaleEWMAVol


def test_initial_sigma_and_first_tick_seed_state():
    vol = MultiScaleEWMAVol(initial_sigma=0.8)

    assert vol.sigma == 0.8
    assert vol.update(100.0, timestamp_s=1_000.0) == 0.8
    assert vol.last_price == 100.0
    assert vol.last_time == 1_000.0


def test_update_blends_annualized_tick_variance():
    vol = MultiScaleEWMAVol(initial_sigma=0.8)
    vol.update(100.0, timestamp_s=1_000.0)

    sigma = vol.update(101.0, timestamp_s=1_010.0)

    assert math.isfinite(sigma)
    assert sigma != 0.8
    assert vol.last_price == 101.0
    assert vol.last_time == 1_010.0


def test_duplicate_or_out_of_order_tick_does_not_mutate_state():
    vol = MultiScaleEWMAVol(initial_sigma=0.8)
    vol.update(100.0, timestamp_s=1_000.0)
    before_sigma = vol.sigma

    sigma = vol.update(101.0, timestamp_s=1_000.0)

    assert sigma == before_sigma
    assert vol.last_price == 100.0
    assert vol.last_time == 1_000.0


def test_spike_detection_compares_fast_to_slow_variance():
    vol = MultiScaleEWMAVol(initial_sigma=0.1, spike_threshold=2.0)
    vol.update(100.0, timestamp_s=1_000.0)
    vol.update(130.0, timestamp_s=1_001.0)

    assert vol.is_spiking is True


def test_state_dict_and_sigma_for_tau_are_serializable_observability():
    vol = MultiScaleEWMAVol(initial_sigma=0.8)
    vol.update(100.0, timestamp_s=1_000.0)

    state = vol.state_dict()

    assert vol.sigma_for_tau(1e-6) == vol.sigma
    assert state["sigma"] == round(vol.sigma, 4)
    assert state["sigma_fast"] == 0.8
    assert state["sigma_mid"] == 0.8
    assert state["sigma_slow"] == 0.8
    assert state["is_spiking"] is False
    assert state["last_price"] == 100.0
