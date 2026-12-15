"""Pure deterministic link behavior for the in-memory network emulator."""

import math
import random
from dataclasses import dataclass


def _probability(value: float, name: str) -> None:
    if not math.isfinite(value) or not 0.0 <= value <= 1.0:
        raise ValueError(f"{name} must be between 0 and 1")


@dataclass(frozen=True, slots=True)
class GilbertElliott:
    """Two-state burst-loss model; the initial state is good."""

    p_good_to_bad: float
    p_bad_to_good: float
    loss_good: float = 0.0
    loss_bad: float = 1.0

    def __post_init__(self) -> None:
        _probability(self.p_good_to_bad, "p_good_to_bad")
        _probability(self.p_bad_to_good, "p_bad_to_good")
        _probability(self.loss_good, "loss_good")
        _probability(self.loss_bad, "loss_bad")


@dataclass(frozen=True, slots=True)
class LinkConfig:
    """One direction of a network link."""

    delay_ms: float = 0.0
    jitter_ms: float = 0.0
    loss: float = 0.0
    burst: GilbertElliott | None = None
    reorder_prob: float = 0.0
    reorder_extra_ms: float = 20.0
    duplicate_prob: float = 0.0
    bandwidth_bps: float | None = None
    queue_bytes: int = 64 * 1024

    def __post_init__(self) -> None:
        for name in ("loss", "reorder_prob", "duplicate_prob"):
            _probability(getattr(self, name), name)
        for name in ("delay_ms", "jitter_ms", "reorder_extra_ms"):
            value = getattr(self, name)
            if not math.isfinite(value) or value < 0.0:
                raise ValueError(f"{name} must be finite and non-negative")
        if self.bandwidth_bps is not None and (
            not math.isfinite(self.bandwidth_bps) or self.bandwidth_bps <= 0.0
        ):
            raise ValueError("bandwidth_bps must be finite and positive")
        if type(self.queue_bytes) is not int or self.queue_bytes < 0:
            raise ValueError("queue_bytes must be a non-negative integer")


class LinkModel:
    """Apply queueing, loss, delay, reordering, and duplication to each packet."""

    _DUPLICATE_SPACING = 1e-6

    def __init__(self, cfg: LinkConfig, rng: random.Random) -> None:
        self.cfg = cfg
        self._rng = rng
        self._link_free_at = 0.0
        self._previous_ordered_delivery = 0.0
        self._burst_is_bad = False

    def transmit(self, size_bytes: int, now: float) -> list[float]:
        """Return absolute delivery times, or an empty list when the packet drops."""
        if type(size_bytes) is not int or size_bytes < 0:
            raise ValueError("size_bytes must be a non-negative integer")
        if not math.isfinite(now) or now < 0.0:
            raise ValueError("now must be finite and non-negative")

        leave_time = self._queue_packet(size_bytes, now)
        # Draw every stochastic choice in this fixed order, even for a dropped packet.
        transition_draw = self._rng.random()
        loss_draw = self._rng.random()
        jitter_draw = self._rng.random()
        reorder_draw = self._rng.random()
        duplicate_draw = self._rng.random()

        if self.cfg.burst is None:
            dropped = loss_draw < self.cfg.loss
        else:
            burst = self.cfg.burst
            if self._burst_is_bad:
                if transition_draw < burst.p_bad_to_good:
                    self._burst_is_bad = False
            elif transition_draw < burst.p_good_to_bad:
                self._burst_is_bad = True
            drop_probability = burst.loss_bad if self._burst_is_bad else burst.loss_good
            dropped = loss_draw < drop_probability

        if dropped or leave_time is None:
            return []

        natural_delivery = (
            leave_time
            + self.cfg.delay_ms / 1000.0
            + jitter_draw * self.cfg.jitter_ms / 1000.0
        )
        ordered_delivery = max(natural_delivery, self._previous_ordered_delivery)
        reordered = reorder_draw < self.cfg.reorder_prob
        delivery = ordered_delivery
        if reordered:
            delivery += self.cfg.reorder_extra_ms / 1000.0
        self._previous_ordered_delivery = ordered_delivery

        deliveries = [delivery]
        if duplicate_draw < self.cfg.duplicate_prob:
            deliveries.append(delivery + self._DUPLICATE_SPACING)
        return deliveries

    def _queue_packet(self, size_bytes: int, now: float) -> float | None:
        bandwidth = self.cfg.bandwidth_bps
        if bandwidth is None:
            return now

        queued_bytes = max(0.0, self._link_free_at - now) * bandwidth / 8.0
        if queued_bytes + size_bytes > self.cfg.queue_bytes:
            # Tail-dropped packets still consume the fixed per-packet RNG draws in transmit.
            return None

        self._link_free_at = max(now, self._link_free_at) + size_bytes * 8.0 / bandwidth
        return self._link_free_at
