"""Synchronous wrapper for deterministic virtual-time file transfers."""

import asyncio
import random
from pathlib import Path

from lossylink.arq.base import TransferStats
from lossylink.emulator.link import LinkConfig
from lossylink.emulator.virtual_loop import VirtualTimeLoop
from lossylink.transfer.receiver import TransferResult, receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.memory import LoopClock, MemoryNetwork


def run_transfer(
    source: str | Path,
    output_dir: str | Path,
    cfg_fwd: LinkConfig | None = None,
    cfg_rev: LinkConfig | None = None,
    seed: int = 1,
) -> tuple[TransferStats, TransferResult, MemoryNetwork]:
    """Run one file transfer in virtual time and return stats, result, and wire counts."""
    async def transfer() -> tuple[TransferStats, TransferResult, MemoryNetwork]:
        network = MemoryNetwork(cfg_fwd or LinkConfig(), cfg_rev or LinkConfig(), seed)
        sender, receiver = network.endpoints()
        receive_task = asyncio.create_task(
            receive_file(receiver, output_dir, clock=LoopClock())
        )
        try:
            stats = await send_file(
                source,
                sender,
                receiver.local_addr,
                clock=LoopClock(),
                rng=random.Random(f"{seed}:session"),
            )
            result = await receive_task
            return stats, result, network
        finally:
            if not receive_task.done():
                receive_task.cancel()
                try:
                    await receive_task
                except asyncio.CancelledError:
                    pass
            sender.close()
            receiver.close()

    with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
        return runner.run(transfer())
