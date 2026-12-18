"""Adaptive retransmission timeout estimator based on RFC 6298."""

import math

ALPHA = 1 / 8
BETA = 1 / 4
K = 4
GRANULARITY = 0.001
MIN_RTO = 0.05
MAX_RTO = 5.0
INITIAL_RTO = 0.5


class RtoEstimator:
    """Track smoothed RTT and variance, with exponential timeout backoff."""

    def __init__(self, initial_rto: float = INITIAL_RTO) -> None:
        if not math.isfinite(initial_rto) or initial_rto <= 0.0:
            raise ValueError("initial_rto must be finite and positive")
        self.srtt: float | None = None
        self.rttvar: float | None = None
        self.rto = self._clamp(initial_rto)

    def add_sample(self, rtt: float) -> None:
        """Update the estimate with an RTT from a packet sent exactly once."""
        if not math.isfinite(rtt) or rtt < 0.0:
            raise ValueError("rtt must be finite and non-negative")
        if self.srtt is None or self.rttvar is None:
            self.srtt = rtt
            self.rttvar = rtt / 2
        else:
            # Variance uses the previous SRTT, as specified by RFC 6298.
            self.rttvar = (1 - BETA) * self.rttvar + BETA * abs(self.srtt - rtt)
            self.srtt = (1 - ALPHA) * self.srtt + ALPHA * rtt
        self.rto = self._clamp(self.srtt + max(GRANULARITY, K * self.rttvar))

    def on_timeout(self) -> None:
        """Double the current timeout up to the maximum."""
        self.rto = self._clamp(2 * self.rto)

    @staticmethod
    def _clamp(value: float) -> float:
        return min(MAX_RTO, max(MIN_RTO, value))
