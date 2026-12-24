"""In-memory datagram endpoints connected through directional link models."""

import asyncio
import random
from dataclasses import dataclass

from lossylink.emulator.link import LinkConfig, LinkModel
from lossylink.transport.base import Addr, Endpoint


@dataclass(slots=True)
class WireCounters:
    """Packet and byte totals counted at each direction's sender."""

    packets_fwd: int = 0
    bytes_fwd: int = 0
    packets_rev: int = 0
    bytes_rev: int = 0


class MemoryEndpoint:
    """One side of an in-memory UDP-style connection."""

    def __init__(
        self,
        local_addr: Addr,
        outgoing_link: LinkModel,
        loop: asyncio.AbstractEventLoop,
        counters: WireCounters,
        direction: str,
    ) -> None:
        self._local_addr = local_addr
        self._peer: MemoryEndpoint | None = None
        self._outgoing_link = outgoing_link
        self._loop = loop
        self._counters = counters
        self._direction = direction
        self._queue: asyncio.Queue[tuple[bytes, Addr]] = asyncio.Queue()
        self._waiter: asyncio.Future[tuple[bytes, Addr] | None] | None = None
        self._closed = False
        self._scheduled_deliveries: dict[float, list[tuple[bytes, Addr]]] = {}

    @property
    def local_addr(self) -> Addr:
        return self._local_addr

    async def send(self, data: bytes, addr: Addr) -> None:
        if self._closed:
            raise RuntimeError("memory endpoint is closed")
        peer = self._peer
        if peer is None or addr != peer.local_addr:
            raise ValueError(f"unknown memory peer address: {addr}")
        delivery_times = self._outgoing_link.transmit(len(data), self._loop.time())
        self._count_wire(len(data))
        for delivery_time in delivery_times:
            peer._schedule_delivery(delivery_time, data, self.local_addr)

    def _schedule_delivery(self, when: float, data: bytes, addr: Addr) -> None:
        # asyncio does not preserve insertion order for equal-time timers.
        if when not in self._scheduled_deliveries:
            self._scheduled_deliveries[when] = []
            self._loop.call_at(when, self._deliver_scheduled, when)
        self._scheduled_deliveries[when].append((data, addr))

    def _deliver_scheduled(self, when: float) -> None:
        for data, addr in self._scheduled_deliveries.pop(when):
            self._deliver(data, addr)

    async def recv(self, timeout: float | None = None) -> tuple[bytes, Addr] | None:
        if timeout is not None and timeout < 0.0:
            raise ValueError("timeout cannot be negative")
        if not self._queue.empty():
            return self._queue.get_nowait()
        if self._closed:
            return None
        if self._waiter is not None:
            raise RuntimeError("MemoryEndpoint supports one pending recv at a time")
        waiter: asyncio.Future[tuple[bytes, Addr] | None] = self._loop.create_future()
        self._waiter = waiter
        timeout_handle = None
        if timeout is not None:
            timeout_handle = self._loop.call_later(timeout, self._resolve_waiter, waiter, None)
        try:
            return await waiter
        finally:
            if timeout_handle is not None:
                timeout_handle.cancel()
            if self._waiter is waiter:
                self._waiter = None

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._waiter is not None:
            self._resolve_waiter(self._waiter, None)

    def _deliver(self, data: bytes, addr: Addr) -> None:
        if not self._closed:
            if self._waiter is not None and not self._waiter.done():
                self._resolve_waiter(self._waiter, (data, addr))
            else:
                self._queue.put_nowait((data, addr))

    @staticmethod
    def _resolve_waiter(
        waiter: asyncio.Future[tuple[bytes, Addr] | None],
        result: tuple[bytes, Addr] | None,
    ) -> None:
        if not waiter.done():
            waiter.set_result(result)

    def _count_wire(self, size: int) -> None:
        if self._direction == "fwd":
            self._counters.packets_fwd += 1
            self._counters.bytes_fwd += size
        else:
            self._counters.packets_rev += 1
            self._counters.bytes_rev += size


class MemoryNetwork:
    """Connect two memory endpoints through forward and reverse link models."""

    def __init__(
        self,
        cfg_fwd: LinkConfig,
        cfg_rev: LinkConfig,
        seed: int,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        self.loop = loop or asyncio.get_running_loop()
        self.counters = WireCounters()
        self.link_fwd = LinkModel(cfg_fwd, random.Random(f"{seed}:fwd"))
        self.link_rev = LinkModel(cfg_rev, random.Random(f"{seed}:rev"))
        self.endpoint_a = MemoryEndpoint(
            ("127.0.0.1", 20001),
            self.link_fwd,
            self.loop,
            self.counters,
            "fwd",
        )
        self.endpoint_b = MemoryEndpoint(
            ("127.0.0.1", 20002),
            self.link_rev,
            self.loop,
            self.counters,
            "rev",
        )
        self.endpoint_a._peer = self.endpoint_b
        self.endpoint_b._peer = self.endpoint_a

    @property
    def a(self) -> Endpoint:
        return self.endpoint_a

    @property
    def b(self) -> Endpoint:
        return self.endpoint_b

    def close(self) -> None:
        self.endpoint_a.close()
        self.endpoint_b.close()
