"""Shared interfaces and statistics for ARQ strategies."""

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, BinaryIO, Protocol

from lossylink.transport.clock import Clock

if TYPE_CHECKING:
    from lossylink.protocol.packet import Packet
    from lossylink.transport.udp import Address, UdpEndpoint


@dataclass(slots=True)
class TransferStats:
    """Counters and timing for one file transfer."""

    bytes_sent: int = 0
    packets_sent: int = 0
    retransmissions: int = 0
    acks_received: int = 0
    elapsed: float = 0.0
    goodput_bytes_per_s: float = 0.0
    _started_at: float | None = field(default=None, repr=False)

    def start(self, clock: Clock) -> None:
        self._started_at = clock.now()

    def finish(self, clock: Clock) -> None:
        if self._started_at is None:
            return
        self.elapsed = max(0.0, clock.now() - self._started_at)
        self.goodput_bytes_per_s = self.bytes_sent / self.elapsed if self.elapsed else 0.0
        self._started_at = None


class SenderStrategy(Protocol):
    """Common interface for sender-side ARQ implementations."""

    async def send_chunks(
        self,
        chunks: Iterable[bytes],
        endpoint: "UdpEndpoint",
        peer: "Address",
        session_id: int,
        clock: Clock,
        stats: TransferStats,
    ) -> None:
        """Send chunks reliably to the peer."""


class ReceiverStrategy(Protocol):
    """Common interface for receiver-side ARQ implementations."""

    async def handle_data(
        self,
        packet: "Packet",
        writer: BinaryIO,
        endpoint: "UdpEndpoint",
        peer: "Address",
    ) -> None:
        """Store a data packet and acknowledge it to the sender."""
