"""In-memory, deterministic two-endpoint datagram network."""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass

from lossylink.emulator.link import LinkConfig, LinkModel
from lossylink.transport.base import Addr, Datagram


@dataclass(slots=True)
class DirectionStats:
    """Wire traffic counters for one direction, including network duplicates."""

    packets: int = 0
    bytes: int = 0


class MemoryNetwork:
    """Connect one sender and receiver through independently seeded link models."""

    def __init__(
        self,
        cfg_fwd: LinkConfig,
        cfg_rev: LinkConfig,
        seed: int | str,
    ) -> None:
        self.forward_stats = DirectionStats()
        self.reverse_stats = DirectionStats()
        self._links = {
            "fwd": LinkModel(cfg_fwd, random.Random(f"{seed}:fwd")),
            "rev": LinkModel(cfg_rev, random.Random(f"{seed}:rev")),
        }
        self.sender = MemoryEndpoint(self, "fwd", ("memory", 1), ("memory", 2))
        self.receiver = MemoryEndpoint(self, "rev", ("memory", 2), ("memory", 1))

    def endpoints(self) -> tuple[MemoryEndpoint, MemoryEndpoint]:
        """Return the sender and receiver endpoints in that order."""
        return self.sender, self.receiver


class MemoryEndpoint:
    """A datagram endpoint that schedules delivery through a MemoryNetwork."""

    def __init__(
        self,
        network: MemoryNetwork,
        direction: str,
        local_address: Addr,
        peer_address: Addr,
    ) -> None:
        self._network = network
        self._direction = direction
        self._local_address = local_address
        self._peer_address = peer_address
        self._queue: asyncio.Queue[Datagram | None] = asyncio.Queue()
        self._closed = False

    @property
    def local_addr(self) -> Addr:
        return self._local_address

    async def send(self, data: bytes, addr: Addr) -> None:
        if self._closed:
            raise RuntimeError("memory endpoint is closed")
        if addr != self._peer_address:
            raise ValueError(f"unknown memory-network peer: {addr!r}")

        loop = asyncio.get_running_loop()
        link = self._network._links[self._direction]
        delivery_times = link.transmit(len(data), loop.time())
        stats = (
            self._network.forward_stats
            if self._direction == "fwd"
            else self._network.reverse_stats
        )
        copies_on_wire = 1 + max(0, len(delivery_times) - 1)
        stats.packets += copies_on_wire
        stats.bytes += len(data) * copies_on_wire

        peer = self._network.receiver if self._direction == "fwd" else self._network.sender
        for delivery_time in delivery_times:
            loop.call_at(delivery_time, peer._deliver, bytes(data), self._local_address)

    async def recv(self, timeout: float | None = None) -> Datagram | None:
        if self._closed and self._queue.empty():
            return None
        if timeout is None:
            return await self._queue.get()
        if timeout < 0.0:
            raise ValueError("timeout cannot be negative")
        try:
            return await asyncio.wait_for(self._queue.get(), timeout)
        except TimeoutError:
            return None

    def _deliver(self, data: bytes, addr: Addr) -> None:
        if not self._closed:
            self._queue.put_nowait((data, addr))

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._queue.put_nowait(None)


class LoopClock:
    """Clock adapter that reads time from the currently running event loop."""

    def now(self) -> float:
        return asyncio.get_running_loop().time()
