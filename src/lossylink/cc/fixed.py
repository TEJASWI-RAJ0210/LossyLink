"""A constant-size transmission window."""

from dataclasses import dataclass

MAX_WINDOW = 64


@dataclass(frozen=True, slots=True)
class FixedWindow:
    """Keep the same window size across acknowledgements and losses."""

    size: int = MAX_WINDOW

    def __post_init__(self) -> None:
        if not 1 <= self.size <= MAX_WINDOW:
            raise ValueError("window must be between 1 and 64")

    def window(self) -> int:
        return self.size

    def on_ack(self, newly_acked: int, rtt: float | None) -> None:
        pass

    def on_loss(self) -> None:
        pass

    def on_timeout(self) -> None:
        pass

    def pacing_rate(self) -> float | None:
        return None
