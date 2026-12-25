"""Shared interfaces and statistics for ARQ strategies."""

from collections.abc import Iterable
from typing import TYPE_CHECKING, BinaryIO, Protocol

from lossylink.transfer.stats import TransferStats
from lossylink.transport.clock import Clock

__all__ = ["ReceiverStrategy", "SenderStrategy", "TransferStats"]

if TYPE_CHECKING:
    from lossylink.protocol.packet import Packet
    from lossylink.transport.base import Addr, Endpoint


class SenderStrategy(Protocol):
    """Common interface for sender-side ARQ implementations."""

    async def send_chunks(
        self,
        chunks: Iterable[bytes],
        endpoint: "Endpoint",
        peer: "Addr",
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
        endpoint: "Endpoint",
        peer: "Addr",
    ) -> None:
        """Store a data packet and acknowledge it to the sender."""
