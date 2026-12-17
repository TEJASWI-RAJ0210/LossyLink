"""End-to-end transfer coverage through the real-time UDP proxy."""

import asyncio
import random
from pathlib import Path

import pytest

from lossylink.arq.stop_and_wait import StopAndWaitSender
from lossylink.emulator.profiles import profile_pair
from lossylink.emulator.proxy import UdpProxy
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import UdpEndpoint


@pytest.mark.asyncio
async def test_transfer_verifies_through_proxy_with_five_percent_loss(
    tmp_path: Path,
) -> None:
    source = tmp_path / "proxy-source.bin"
    contents = random.Random(5).randbytes(64 * 1024)
    source.write_bytes(contents)

    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    cfg_fwd, cfg_rev = profile_pair("bad_hotspot")
    proxy = await UdpProxy.bind(
        ("127.0.0.1", 0),
        receiver.local_addr,
        cfg_fwd,
        cfg_rev,
        seed=7,
    )
    receive_task = asyncio.create_task(receive_file(receiver, tmp_path / "received"))
    try:
        stats = await send_file(
            source,
            sender,
            proxy.local_addr,
            strategy=StopAndWaitSender(rto=0.05),
            rng=random.Random(6),
        )
        result = await receive_task

        assert result.verified
        assert result.path is not None
        assert result.path.read_bytes() == contents
        assert stats.retransmissions > 0
        assert proxy.packets_dropped > 0
        assert proxy.packets_forwarded > 0
    finally:
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        proxy.close()
        sender.close()
        receiver.close()
