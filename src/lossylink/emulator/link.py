"""Delay-only link configuration used while the virtual transport is introduced."""

import random
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LinkConfig:
    """One-way link settings; loss and queue behavior are added in Task 2.3."""

    delay_ms: float = 0.0

    def __post_init__(self) -> None:
        if self.delay_ms < 0.0:
            raise ValueError("delay_ms cannot be negative")


class LinkModel:
    """Minimal deterministic delay model for the in-memory endpoint task."""

    def __init__(self, cfg: LinkConfig, rng: random.Random) -> None:
        self.config = cfg
        self.rng = rng

    def transmit(self, size_bytes: int, now: float) -> list[float]:
        """Return the single packet delivery time for this delay-only model."""
        if size_bytes < 0:
            raise ValueError("size_bytes cannot be negative")
        return [now + self.config.delay_ms / 1000.0]
