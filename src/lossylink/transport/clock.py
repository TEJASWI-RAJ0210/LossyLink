"""Clock interface for deterministic timing in transport and ARQ code."""

import time
from typing import Protocol


class Clock(Protocol):
    """A source of monotonic time."""

    def now(self) -> float:
        """Return the current monotonic time in seconds."""


class RealClock:
    """Production clock backed by the operating system's monotonic timer."""

    def now(self) -> float:
        return time.monotonic()
