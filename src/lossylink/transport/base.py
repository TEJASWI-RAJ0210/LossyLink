"""Shared endpoint interface for real and simulated transports."""

from typing import Protocol

Addr = tuple[str, int]
Datagram = tuple[bytes, Addr]


class Endpoint(Protocol):
    """A datagram transport that can be used by any transfer strategy."""

    @property
    def local_addr(self) -> Addr:
        """Return the local IPv4 address and port."""

    async def send(self, data: bytes, addr: Addr) -> None:
        """Send one datagram."""

    async def recv(self, timeout: float | None = None) -> Datagram | None:
        """Receive a datagram, or return ``None`` on timeout or close."""

    def close(self) -> None:
        """Close the endpoint."""
