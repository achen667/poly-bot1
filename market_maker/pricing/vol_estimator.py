import numpy as np
import time


class MultiScaleEWMAVol:
    """
    Multi-scale EWMA volatility estimator for tick-by-tick crypto price data.

    Maintains three EWMA variance estimators with different half-lives:
    - fast:  1 min  half-life — captures immediate bursts
    - mid:   5 min  half-life — captures recent regime
    - slow:  30 min half-life — captures session baseline

    All variances stored as annualized variance rates (var/year).
    Output sigma is annualized volatility (stddev/year).
    """

    SECONDS_PER_YEAR = 365.25 * 24 * 3600

    def __init__(
        self,
        fast_halflife_s: float = 60,
        mid_halflife_s: float = 300,
        slow_halflife_s: float = 1800,
        weights: tuple = (0.5, 0.3, 0.2),
        spike_threshold: float = 2.5,
        initial_sigma: float = 0.80,  # 80% annualized — reasonable BTC default
    ):
        self.hl_fast = fast_halflife_s
        self.hl_mid = mid_halflife_s
        self.hl_slow = slow_halflife_s
        self.w_fast, self.w_mid, self.w_slow = weights
        self.spike_threshold = spike_threshold

        # Initialize variance components from initial_sigma
        init_var = initial_sigma ** 2
        self.var_fast = init_var
        self.var_mid  = init_var
        self.var_slow = init_var

        self.last_price: float | None = None
        self.last_time:  float | None = None  # unix seconds

    def update(self, price: float, timestamp_s: float | None = None) -> float:
        """
        Ingest a new trade price. Returns current annualized sigma estimate.
        Call this on every price tick from BTC/ETH.
        timestamp_s: unix epoch seconds. Defaults to time.time().
        """
        now = timestamp_s if timestamp_s is not None else time.time()

        if self.last_price is None:
            self.last_price = price
            self.last_time  = now
            return self.sigma

        dt_s = now - self.last_time
        if dt_s <= 0:
            return self.sigma  # duplicate or out-of-order tick

        # Log return
        r = np.log(price / self.last_price)

        # Instantaneous annualized variance rate from this tick
        var_rate = (r ** 2) / (dt_s / self.SECONDS_PER_YEAR)

        # EWMA decay factor for each component (dynamic lambda based on elapsed time)
        lam_fast = 0.5 ** (dt_s / self.hl_fast)
        lam_mid  = 0.5 ** (dt_s / self.hl_mid)
        lam_slow = 0.5 ** (dt_s / self.hl_slow)

        self.var_fast = lam_fast * self.var_fast + (1 - lam_fast) * var_rate
        self.var_mid  = lam_mid  * self.var_mid  + (1 - lam_mid)  * var_rate
        self.var_slow = lam_slow * self.var_slow + (1 - lam_slow) * var_rate

        self.last_price = price
        self.last_time  = now

        return self.sigma

    @property
    def sigma(self) -> float:
        """Current annualized volatility estimate."""
        blended_var = (
            self.w_fast * self.var_fast +
            self.w_mid  * self.var_mid  +
            self.w_slow * self.var_slow
        )
        return float(np.sqrt(max(blended_var, 1e-8)))

    @property
    def is_spiking(self) -> bool:
        """
        True when fast vol is spike_threshold times above slow vol.
        Use this to widen spreads or pause quoting.
        """
        return bool(
            (self.var_fast / max(self.var_slow, 1e-10))
            > (self.spike_threshold ** 2)
        )

    def sigma_for_tau(self, tau_years: float) -> float:
        """
        Returns the vol to use for a contract expiring in tau_years.
        For very short tau, returns current sigma directly (no term structure adjustment).
        """
        return self.sigma

    def state_dict(self) -> dict:
        """Serializable state for logging/debugging."""
        return {
            "sigma": round(self.sigma, 4),
            "sigma_fast": round(np.sqrt(max(self.var_fast, 0)), 4),
            "sigma_mid":  round(np.sqrt(max(self.var_mid,  0)), 4),
            "sigma_slow": round(np.sqrt(max(self.var_slow, 0)), 4),
            "is_spiking": self.is_spiking,
            "last_price": self.last_price,
        }
