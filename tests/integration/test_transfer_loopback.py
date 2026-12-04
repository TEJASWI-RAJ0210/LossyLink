"""Loopback coverage for the sender, receiver, and seeded loss hook."""

import asyncio
import random

import pytest

from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import UdpEndpoint


@pytest.mark.asyncio
async def test_transfer_succeeds_under_seeded_packet_loss(tmp_path) -> None:
    source_path = tmp_path / "payload.bin"
    content = random.Random(4).randbytes(12 * 1024 + 37)
    source_path.write_bytes(content)
    output_dir = tmp_path / "received"
    output_dir.mkdir()
    (output_dir / source_path.name).write_bytes(b"existing file")

    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0), drop_rate=0.05, seed=42)
    receive_task = asyncio.create_task(receive_file(receiver, output_dir))
    try:
        sender_stats = await send_file(
            source_path,
            sender,
            receiver.local_addr,
            rng=random.Random(3),
        )
        result = await receive_task
        assert result.verified
        assert result.path == output_dir / "payload (1).bin"
        assert result.path.read_bytes() == content
        assert sender_stats.retransmissions > 0
    finally:
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        sender.close()
        receiver.close()


@pytest.mark.asyncio
async def test_zero_byte_file_transfers_and_verifies(tmp_path) -> None:
    source_path = tmp_path / "empty.bin"
    source_path.write_bytes(b"")
    output_dir = tmp_path / "received-empty"
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    receive_task = asyncio.create_task(receive_file(receiver, output_dir))
    try:
        await send_file(source_path, sender, receiver.local_addr, rng=random.Random(3))
        result = await receive_task
        assert result.verified
        assert result.path is not None
        assert result.path.read_bytes() == b""
    finally:
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        sender.close()
        receiver.close()
