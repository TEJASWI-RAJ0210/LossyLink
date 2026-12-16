"""Tests for memory-network endpoint delivery and counters."""

import asyncio

from lossylink.emulator.link import LinkConfig
from lossylink.emulator.virtual_loop import run
from lossylink.transport.memory import MemoryNetwork


def test_memory_endpoints_deliver_with_virtual_delay_and_count_wire_bytes() -> None:
    async def scenario() -> tuple[tuple[bytes, tuple[str, int]] | None, float, int, int]:
        loop = asyncio.get_running_loop()
        network = MemoryNetwork(
            LinkConfig(delay_ms=50),
            LinkConfig(delay_ms=50),
            seed=7,
            loop=loop,
        )
        try:
            start = loop.time()
            await network.endpoint_a.send(b"abc", network.endpoint_b.local_addr)
            received = await network.endpoint_b.recv(timeout=1.0)
            return (
                received,
                loop.time() - start,
                network.counters.packets_fwd,
                network.counters.bytes_fwd,
            )
        finally:
            network.close()

    received, elapsed, packets, bytes_sent = run(scenario())
    assert received is not None
    assert received[0] == b"abc"
    assert elapsed == 0.05
    assert packets == 1
    assert bytes_sent == 3
