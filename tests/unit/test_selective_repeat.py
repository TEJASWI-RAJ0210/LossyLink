"""Selective Repeat receiver bitmap and window behavior."""

import io

from lossylink.arq.selective_repeat import SelectiveRepeatReceiver
from lossylink.emulator.link import LinkConfig
from lossylink.emulator.virtual_loop import run
from lossylink.protocol.packet import Packet, PacketType, decode
from lossylink.protocol.sack import parse_sack
from lossylink.transport.memory import MemoryNetwork


def test_receiver_acknowledges_out_of_order_and_drops_outside_window() -> None:
    async def scenario() -> None:
        network = MemoryNetwork(LinkConfig(), LinkConfig(), 1)
        receiver = SelectiveRepeatReceiver(1, offload_io=False)
        writer = io.BytesIO()
        try:
            for seq in (2, 1, 2, 64):
                await receiver.handle_data(
                    Packet(PacketType.DATA, 1, seq, b"x"),
                    writer,
                    network.b,
                    network.a.local_addr,
                )
                reply = await network.a.recv(timeout=1)
                assert reply is not None
                ack = decode(reply[0])
                assert ack.seq == 0
                assert parse_sack(ack.seq, ack.payload) == (
                    {2} if seq == 2 and receiver.duplicates == 0 else {1, 2}
                )
            await receiver.handle_data(
                Packet(PacketType.DATA, 1, 0, b"a"), writer, network.b, network.a.local_addr
            )
            reply = await network.a.recv(timeout=1)
            assert reply is not None
            assert decode(reply[0]).seq == 3
            assert receiver.duplicates == 1
            assert writer.getvalue() == b"axx"
        finally:
            network.close()

    run(scenario())
