"""Exercise Go-Back-N over deterministic virtual links."""

import asyncio
import random
from pathlib import Path

import pytest

from lossylink.arq.base import TransferStats
from lossylink.cli.main import _run_send
from lossylink.emulator.link import LinkConfig
from lossylink.emulator.virtual_loop import run
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.memory import MemoryNetwork
from lossylink.transport.udp import UdpEndpoint


class _LoopClock:
    def now(self) -> float:
        return asyncio.get_running_loop().time()


def _transfer(
    source: Path, output: Path, link: LinkConfig, seed: int, arq: str = "gbn"
) -> TransferStats:
    async def transfer() -> TransferStats:
        network = MemoryNetwork(link, link, seed)
        clock = _LoopClock()
        receiver = asyncio.create_task(
            receive_file(network.b, output, clock=clock, offload_io=False)
        )
        try:
            stats = await send_file(
                source,
                network.a,
                network.b.local_addr,
                arq=arq,
                clock=clock,
                rng=random.Random(seed),
                offload_io=False,
            )
            result = await receiver
            assert result.verified
            assert result.path is not None
            assert result.path.read_bytes() == source.read_bytes()
            return stats
        finally:
            if not receiver.done():
                receiver.cancel()
                try:
                    await receiver
                except asyncio.CancelledError:
                    pass
            network.close()

    return run(transfer())


@pytest.mark.parametrize("loss", [0.0, 0.05, 0.20])
@pytest.mark.parametrize("reorder", [False, True])
@pytest.mark.parametrize("duplicate", [False, True])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_gbn_transfer_under_impairments(
    tmp_path: Path, loss: float, reorder: bool, duplicate: bool, seed: int
) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(random.Random(seed).randbytes(96 * 1024 + 17))
    link = LinkConfig(
        delay_ms=25,
        loss=loss,
        reorder_prob=0.1 if reorder else 0.0,
        duplicate_prob=0.1 if duplicate else 0.0,
    )
    stats = _transfer(source, tmp_path / "out", link, seed)
    assert stats.bytes_sent == source.stat().st_size


def test_gbn_window_limited_goodput(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(random.Random(1).randbytes(4 * 1024 * 1024))
    link = LinkConfig(delay_ms=25, bandwidth_bps=20_000_000, queue_bytes=128 * 1024)
    stats = _transfer(source, tmp_path / "out", link, 1)
    expected = min(20_000_000 / 8, 64 * 1024 / 0.05)
    assert stats.retransmissions == 0
    assert abs(stats.goodput_bytes_per_s - expected) / expected < 0.10


@pytest.mark.asyncio
@pytest.mark.parametrize("arq", ["gbn", "sr"])
async def test_windowed_cli_send_over_udp(tmp_path: Path, arq: str) -> None:
    source = tmp_path / "source.bin"
    contents = random.Random(4).randbytes(96 * 1024 + 7)
    source.write_bytes(contents)
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    task = asyncio.create_task(receive_file(receiver, tmp_path / "out"))
    try:
        status = await _run_send(source, receiver.local_addr, 0.0, 4, arq, 32)
        result = await task
        assert status == 0
        assert result.verified
        assert result.path is not None
        assert result.path.read_bytes() == contents
    finally:
        if not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        receiver.close()
