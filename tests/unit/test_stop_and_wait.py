"""Tests for Stop-and-Wait receiver duplicate handling."""

import io

import pytest

from lossylink.arq.stop_and_wait import StopAndWaitReceiver
from lossylink.protocol.packet import Packet, PacketType, decode
from lossylink.transport.udp import UdpEndpoint


@pytest.mark.asyncio
async def test_duplicate_data_is_acked_but_not_written_twice() -> None:
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    writer = io.BytesIO()
    strategy = StopAndWaitReceiver(chunk_size=4)
    try:
        first = Packet(PacketType.DATA, 99, 0, b"good")
        duplicate = Packet(PacketType.DATA, 99, 0, b"evil")
        await strategy.handle_data(first, writer, receiver, sender.local_addr)
        await strategy.handle_data(duplicate, writer, receiver, sender.local_addr)

        first_ack = await sender.recv(timeout=1.0)
        second_ack = await sender.recv(timeout=1.0)
        assert first_ack is not None and second_ack is not None
        decoded_first = decode(first_ack[0])
        decoded_second = decode(second_ack[0])
        assert decoded_first.type == PacketType.ACK
        assert decoded_first.seq == decoded_second.seq == 1
        assert len(decoded_first.payload) == 8
        assert writer.getvalue() == b"good"
        assert strategy.duplicates == 1
    finally:
        sender.close()
        receiver.close()
