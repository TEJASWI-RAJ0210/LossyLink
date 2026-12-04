"""Stop-and-Wait ARQ sender and receiver strategies."""

import asyncio
import json
import logging
from collections.abc import Iterable
from typing import BinaryIO

from lossylink.arq.base import TransferStats
from lossylink.config import MAX_RETRIES, RTO
from lossylink.protocol.errors import PacketError
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.transfer.errors import TransferError
from lossylink.transport.clock import Clock
from lossylink.transport.udp import Address, UdpEndpoint

logger = logging.getLogger(__name__)


class StopAndWaitSender:
    """Send one data chunk at a time and retry it until its ACK arrives."""

    def __init__(self, rto: float = RTO, max_retries: int = MAX_RETRIES) -> None:
        if rto <= 0.0:
            raise ValueError("rto must be positive")
        if max_retries < 1:
            raise ValueError("max_retries must be at least one")
        self.rto = rto
        self.max_retries = max_retries

    async def send_chunks(
        self,
        chunks: Iterable[bytes],
        endpoint: UdpEndpoint,
        peer: Address,
        session_id: int,
        clock: Clock,
        stats: TransferStats,
    ) -> None:
        iterator = iter(chunks)
        sequence = 0
        while chunk := await asyncio.to_thread(next, iterator, None):
            packet = Packet(PacketType.DATA, session_id, sequence, chunk)
            stats.bytes_sent += len(chunk)
            timeouts = 0
            while True:
                await endpoint.send(encode(packet), peer)
                stats.packets_sent += 1
                ack = await self._wait_for_ack(
                    endpoint, peer, session_id, sequence, clock, stats
                )
                if ack:
                    break
                timeouts += 1
                if timeouts >= self.max_retries:
                    raise TransferError(
                        f"No ACK for data chunk {sequence} after {timeouts} timeouts"
                    )
                stats.retransmissions += 1
                logger.debug("Retrying DATA sequence %d (timeout %d)", sequence, timeouts)
            sequence += 1

    async def _wait_for_ack(
        self,
        endpoint: UdpEndpoint,
        peer: Address,
        session_id: int,
        sequence: int,
        clock: Clock,
        stats: TransferStats,
    ) -> bool:
        deadline = clock.now() + self.rto
        while True:
            remaining = deadline - clock.now()
            if remaining <= 0.0:
                return False
            datagram = await endpoint.recv(timeout=remaining)
            if datagram is None:
                return False
            data, address = datagram
            if address != peer:
                continue
            try:
                packet = decode(data)
            except PacketError:
                continue
            if packet.session_id != session_id:
                continue
            if packet.type == PacketType.ERROR:
                raise TransferError(_error_message(packet.payload))
            if packet.type != PacketType.ACK:
                continue
            stats.acks_received += 1
            if packet.seq == sequence:
                return True
            # An old or reordered ACK is ignored without advancing the sender.


class StopAndWaitReceiver:
    """Write each chunk once while ACKing every copy, including duplicates."""

    def __init__(self, chunk_size: int) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.chunk_size = chunk_size
        self.received_sequences: set[int] = set()

    async def handle_data(
        self,
        packet: Packet,
        writer: BinaryIO,
        endpoint: UdpEndpoint,
        peer: Address,
    ) -> None:
        if packet.type != PacketType.DATA:
            raise ValueError("StopAndWaitReceiver can only handle DATA packets")
        if packet.seq not in self.received_sequences:
            await asyncio.to_thread(
                _write_chunk, writer, packet.seq * self.chunk_size, packet.payload
            )
            self.received_sequences.add(packet.seq)
        ack = Packet(PacketType.ACK, packet.session_id, packet.seq, b"")
        await endpoint.send(encode(ack), peer)


def _write_chunk(writer: BinaryIO, offset: int, payload: bytes) -> None:
    writer.seek(offset)
    writer.write(payload)


def _error_message(payload: bytes) -> str:
    try:
        error = json.loads(payload)
        if isinstance(error, dict) and isinstance(error.get("message"), str):
            message = error["message"]
            if isinstance(message, str):
                return message
    except (UnicodeDecodeError, ValueError):
        pass
    return "The remote peer reported a transfer error"
