"""Run high-level file transfers on a virtual-time in-memory network."""

import asyncio
import random
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from lossylink.arq.base import TransferStats
from lossylink.emulator.link import LinkConfig
from lossylink.emulator.virtual_loop import VirtualTimeLoop
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.clock import Clock
from lossylink.transport.memory import MemoryNetwork


@dataclass(frozen=True, slots=True)
class SimulationConfig:
    """Inputs for one memory-network file transfer."""

    file_bytes: int = 1024 * 1024
    cfg_fwd: LinkConfig = field(default_factory=lambda: LinkConfig(delay_ms=50.0))
    cfg_rev: LinkConfig = field(default_factory=lambda: LinkConfig(delay_ms=50.0))
    seed: int = 1
    arq: str = "saw"
    window: int | None = None
    trace: bool = False
    cc: str = "fixed"
    fec_k: int = 0


class _LoopClock(Clock):
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def now(self) -> float:
        return self._loop.time()


async def _simulate(config: SimulationConfig, loop: VirtualTimeLoop) -> TransferStats:
    if config.file_bytes < 0:
        raise ValueError("file_bytes cannot be negative")
    network = MemoryNetwork(config.cfg_fwd, config.cfg_rev, config.seed, loop=loop)
    try:
        with tempfile.TemporaryDirectory(prefix=".lossylink-virtual-", dir=Path.cwd()) as temp_dir:
            root = Path(temp_dir)
            source = root / "source.bin"
            source.write_bytes(random.Random(config.seed).randbytes(config.file_bytes))
            clock = _LoopClock(loop)
            receiver_task = asyncio.create_task(
                receive_file(
                    network.endpoint_b,
                    root / "received",
                    clock=clock,
                    offload_io=False,
                )
            )
            try:
                stats = await send_file(
                    source,
                    network.endpoint_a,
                    network.endpoint_b.local_addr,
                    arq=config.arq,
                    window=config.window,
                    cc=config.cc,
                    fec_k=config.fec_k,
                    stats=TransferStats(trace_enabled=config.trace),
                    clock=clock,
                    rng=random.Random(config.seed),
                    offload_io=False,
                )
                result = await receiver_task
                if not result.verified:
                    raise RuntimeError("virtual-time transfer failed verification")
                stats.wire_bytes_fwd = network.counters.bytes_fwd
                stats.wire_bytes_rev = network.counters.bytes_rev
                return stats
            finally:
                if not receiver_task.done():
                    receiver_task.cancel()
                    try:
                        await receiver_task
                    except asyncio.CancelledError:
                        pass
    finally:
        network.close()


def run_transfer(config: SimulationConfig | None = None) -> TransferStats:
    """Run one deterministic transfer and return its simulated statistics."""
    simulation_config = config or SimulationConfig()
    loop = VirtualTimeLoop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(_simulate(simulation_config, loop))
    finally:
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()
            asyncio.set_event_loop(None)
