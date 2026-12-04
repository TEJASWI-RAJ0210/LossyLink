"""Seeded-loss and ACK-ordering coverage for Stop-and-Wait."""

import asyncio
import random

import pytest

from lossylink.arq.stop_and_wait import StopAndWaitSender
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import Address, UdpEndpoint


@pytest.mark.asyncio
@pytest.mark.parametrize("drop_rate", [0.0, 0.05, 0.2])
async def test_transfer_is_verified_at_seeded_loss_rates(tmp_path, drop_rate: float) -> None:
    source_path = tmp_path / "loss-test.bin"
    content = random.Random(8).randbytes(64 * 1024)
    source_path.write_bytes(content)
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
            rng=random.Random(9),
        )
        result = await receive_task
        assert result.verified
        assert result.path is not None
        assert result.path.read_bytes() == content
        if drop_rate > 0.0:
            assert stats.retransmissions > 0
    finally:
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        sender.close()
        receiver.close()


class AckNoiseFilter:
    """Inject duplicate and out-of-order ACKs through an endpoint wrapper."""

    def __init__(self, endpoint: UdpEndpoint) -> None:
        self.endpoint = endpoint
        self.duplicate_injected = False
        self.reordered_injected = False

    @property
    def local_addr(self) -> Address:
        return self.endpoint.local_addr

    async def recv(self, timeout: float | None = None):
        return await self.endpoint.recv(timeout)

    async def send(self, data: bytes, addr: Address) -> None:
        packet = decode(data)
        if packet.type == PacketType.ACK and packet.seq == 0 and not self.duplicate_injected:
            await self.endpoint.send(data, addr)
            await self.endpoint.send(data, addr)
            self.duplicate_injected = True
            return
        if packet.type == PacketType.ACK and packet.seq == 1 and not self.reordered_injected:
            future_ack = Packet(PacketType.ACK, packet.session_id, 2, b"")
            await self.endpoint.send(encode(future_ack), addr)
            self.reordered_injected = True
        await self.endpoint.send(data, addr)


@pytest.mark.asyncio
async def test_sender_ignores_duplicate_and_out_of_order_acks(tmp_path) -> None:
    source_path = tmp_path / "ack-order.bin"
    content = random.Random(10).randbytes(4 * 1024)
    source_path.write_bytes(content)
    output_dir = tmp_path / "received"
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    filter_endpoint = AckNoiseFilter(receiver)
    receive_task = asyncio.create_task(receive_file(filter_endpoint, output_dir))
    try:
        await send_file(
            source_path,
            sender,
            receiver.local_addr,
            strategy=StopAndWaitSender(rto=0.05),
            rng=random.Random(11),
        )
        result = await receive_task
        assert result.verified
        assert result.path is not None
        assert result.path.read_bytes() == content
        assert filter_endpoint.duplicate_injected
        assert filter_endpoint.reordered_injected
    finally:
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        sender.close()
        receiver.close()
