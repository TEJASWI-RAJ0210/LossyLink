"""Interfaces for sender-side window control."""

from typing import Protocol


class WindowController(Protocol):
    """Control the number of chunks in flight and optionally their pacing."""

    def window(self) -> int:
        """Return the maximum number of chunks in flight."""

    def on_ack(self, newly_acked: int, rtt: float | None) -> None:
        """Observe newly acknowledged chunks and an optional RTT sample."""

    def on_loss(self) -> None:
        """Observe a fast-retransmit loss signal."""

    def on_timeout(self) -> None:
        """Observe a retransmission timeout."""

    def pacing_rate(self) -> float | None:
        """Return bytes per second, or None for an unpaced sender."""
