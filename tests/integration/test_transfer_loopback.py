"""Loopback coverage for file sizes around transfer chunk boundaries."""

import asyncio
import random

import pytest

from lossylink.arq.stop_and_wait import StopAndWaitSender
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import UdpEndpoint


@pytest.mark.asyncio
@pytest.mark.parametrize("size", [0, 1, 1023, 1024, 1025, 1024 * 1024])
async def test_loopback_file_sizes(tmp_path, size: int) -> None:
    source_path = tmp_path / f"sample-{size}.bin"
    content = random.Random(size + 1).randbytes(size)
    source_path.write_bytes(content)
    output_dir = tmp_path / "received"
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    receive_task = asyncio.create_task(receive_file(receiver, output_dir))
    try:
        await send_file(
            source_path,
            sender,
            receiver.local_addr,
            strategy=StopAndWaitSender(rto=0.05),
            rng=random.Random(3),
        )
        result = await receive_task
        assert result.verified
        assert result.path is not None
        assert result.path.read_bytes() == content
    finally:
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        sender.close()
        receiver.close()
