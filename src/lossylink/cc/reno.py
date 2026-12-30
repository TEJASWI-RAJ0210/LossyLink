"""Reno-like (UDP) window control for Selective Repeat."""

import math

from lossylink.cc.fixed import MAX_WINDOW
from lossylink.transport.clock import Clock


class RenoWindow:
    """Slow start and additive increase with multiplicative decrease."""

    def __init__(self, clock: Clock, max_window: int = MAX_WINDOW) -> None:
        if not 1 <= max_window <= MAX_WINDOW:
            raise ValueError("max_window must be between 1 and 64")
        self.clock = clock
        self.max_window = max_window
        self.cwnd = float(min(10, max_window))
        self.ssthresh = 64.0
        self._last_loss: float | None = None
        self._rtt = 0.5

    def window(self) -> int:
        return max(1, min(self.max_window, math.floor(self.cwnd)))

    def on_ack(self, newly_acked: int, rtt: float | None) -> None:
        if newly_acked < 0:
            raise ValueError("newly_acked cannot be negative")
        if rtt is not None and math.isfinite(rtt) and rtt > 0:
            self._rtt = rtt
        if self.cwnd < self.ssthresh:
            self.cwnd += newly_acked
        else:
            self.cwnd += newly_acked / self.cwnd
        self.cwnd = min(self.cwnd, float(self.max_window))

    def on_loss(self) -> None:
        now = self.clock.now()
        # Several SACKs can describe losses from the same flight.
        if self._last_loss is not None and now - self._last_loss < self._rtt:
            return
        self.ssthresh = max(self.cwnd / 2, 2.0)
        self.cwnd = min(self.ssthresh, float(self.max_window))
        self._last_loss = now

    def on_timeout(self) -> None:
        self.ssthresh = max(self.cwnd / 2, 2.0)
        self.cwnd = 1.0
        self._last_loss = self.clock.now()

    def pacing_rate(self) -> float | None:
        return None
