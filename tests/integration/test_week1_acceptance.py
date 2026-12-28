"""Larger Week 1 acceptance checks and seeded repeatability coverage."""

import asyncio
import random

import pytest

from lossylink.arq.stop_and_wait import StopAndWaitSender
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import UdpEndpoint
from scripts.make_testfile import generate_testfile

_TEN_MIB = 10 * 1024 * 1024


@pytest.mark.asyncio
@pytest.mark.slow
@pytest.mark.parametrize("drop_rate", [0.0, 0.2])
async def test_ten_mib_file_transfers_at_acceptance_loss_rates(tmp_path, drop_rate: float) -> None:
    source_path = generate_testfile(tmp_path / "ten-mib.bin", _TEN_MIB, seed=1)
    output_dir = tmp_path / "received"
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0), drop_rate=drop_rate, seed=42)
    receive_task = asyncio.create_task(receive_file(receiver, output_dir))
    try:
        stats = await send_file(
            source_path,
            sender,
            receiver.local_addr,
            strategy=StopAndWaitSender(rto=0.05),
            rng=random.Random(1),
        )
        result = await receive_task
        assert result.verified
        assert result.path is not None
        assert result.path.read_bytes() == source_path.read_bytes()
        # Real loopback can time out under scheduler load even with no injected loss.
        assert stats.data_packets_sent == stats.unique_chunks + stats.retransmissions
        if drop_rate > 0.0:
            assert stats.retransmissions > 0
    finally:
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        sender.close()
        receiver.close()


@pytest.mark.asyncio
async def test_same_seed_repeats_retransmission_count(tmp_path) -> None:
    source_path = generate_testfile(tmp_path / "repeat.bin", 64 * 1024, seed=7)

    async def transfer_once(output_name: str) -> int:
        sender = await UdpEndpoint.bind(("127.0.0.1", 0))
        receiver = await UdpEndpoint.bind(("127.0.0.1", 0), drop_rate=0.05, seed=42)
        receive_task = asyncio.create_task(receive_file(receiver, tmp_path / output_name))
        try:
            stats = await send_file(
                source_path,
                sender,
                receiver.local_addr,
                strategy=StopAndWaitSender(rto=0.05),
                rng=random.Random(99),
            )
            result = await receive_task
            assert result.verified
            return stats.retransmissions
        finally:
            if not receive_task.done():
                receive_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await receive_task
            sender.close()
            receiver.close()

    first_count = await transfer_once("first-output")
    second_count = await transfer_once("second-output")
    assert first_count > 0
    assert first_count == second_count
