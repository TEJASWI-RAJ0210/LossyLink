"""Virtual-time loop and memory-network behavior."""

import asyncio
import time

import pytest

from lossylink.emulator.link import LinkConfig
from lossylink.emulator.virtual_loop import VirtualTimeLoop
from lossylink.transport.memory import MemoryNetwork


def test_sleep_advances_virtual_time_without_waiting() -> None:
    async def sleeper() -> tuple[float, float]:
        loop = asyncio.get_running_loop()
        start = loop.time()
        await asyncio.sleep(1000)
        return start, loop.time()

    real_start = time.monotonic()
    with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
        start, end = runner.run(sleeper())
    assert end - start == pytest.approx(1000.0)
    assert time.monotonic() - real_start < 0.5


def test_memory_network_applies_delay_and_tracks_traffic() -> None:
    async def exchange() -> tuple[float, tuple[bytes, tuple[str, int]] | None, int, int]:
        loop = asyncio.get_running_loop()
        network = MemoryNetwork(
            LinkConfig(delay_ms=20), LinkConfig(delay_ms=30), seed=7
        )
        sender, receiver = network.endpoints()
        started = loop.time()
        await sender.send(b"payload", receiver.local_addr)
        datagram = await receiver.recv(timeout=1.0)
        elapsed = loop.time() - started
        return (
            elapsed,
            datagram,
            network.forward_stats.packets,
            network.forward_stats.bytes,
        )

    with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
        elapsed, datagram, packets, byte_count = runner.run(exchange())
    assert elapsed == pytest.approx(0.02)
    assert datagram is not None and datagram[0] == b"payload"
    assert packets == 1
    assert byte_count == len(b"payload")
