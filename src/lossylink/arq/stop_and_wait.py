"""Stop-and-Wait ARQ sender and receiver strategies."""

import asyncio
import json
import logging
from collections.abc import Iterable
from typing import BinaryIO

from lossylink.arq.base import TransferStats
from lossylink.arq.rto import INITIAL_RTO, RtoEstimator
from lossylink.config import MAX_RETRIES
from lossylink.protocol.errors import PacketError
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.protocol.sack import build_sack
from lossylink.transfer.errors import TransferError
from lossylink.transport.base import Addr, Endpoint
from lossylink.transport.clock import Clock

logger = logging.getLogger(__name__)


class StopAndWaitSender:
    """Send one data chunk at a time and retry it until its ACK arrives."""

    def __init__(
        self,
        rto: float = INITIAL_RTO,
        max_retries: int = MAX_RETRIES,
        offload_io: bool = True,
    ) -> None:
        if max_retries < 1:
            raise ValueError("max_retries must be at least one")
        self.rto_estimator = RtoEstimator(initial_rto=rto)
        self.max_retries = max_retries
        self.offload_io = offload_io

    @property
    def rto(self) -> float:
        """Return the current retransmission timeout in seconds."""
        return self.rto_estimator.rto

    async def send_chunks(
        self,
        chunks: Iterable[bytes],
        endpoint: Endpoint,
        peer: Addr,
        session_id: int,
        clock: Clock,
        stats: TransferStats,
    ) -> None:
        iterator = iter(chunks)
        sequence = 0
        while True:
            if self.offload_io:
                chunk = await asyncio.to_thread(next, iterator, None)
            else:
                chunk = next(iterator, None)
            if not chunk:
                break
            packet = Packet(PacketType.DATA, session_id, sequence, chunk)
            stats.bytes_sent += len(chunk)
            stats.unique_chunks += 1
            timeouts = 0
            sent_at = clock.now()
            while True:
                await endpoint.send(encode(packet), peer)
                stats.packets_sent += 1
                stats.data_packets_sent += 1
                stats.timing(self.rto, self.rto_estimator.srtt, 1, sequence, 1)
                ack = await self._wait_for_ack(
                    endpoint, peer, session_id, sequence, clock, stats
                )
                if ack:
                    # A retransmitted packet makes the ACK's RTT ambiguous.
                    if timeouts == 0:
                        self.rto_estimator.add_sample(clock.now() - sent_at)
                    stats.timing(self.rto, self.rto_estimator.srtt, 1, sequence + 1, 0,
                                 sample=timeouts == 0)
                    break
                timeouts += 1
                self.rto_estimator.on_timeout()
                stats.timing(self.rto, self.rto_estimator.srtt, 1, sequence, 1)
                if timeouts >= self.max_retries:
                    raise TransferError(
                        f"No ACK for data chunk {sequence} after {timeouts} timeouts"
                    )
                stats.retransmissions += 1
                logger.debug("Retrying DATA sequence %d (timeout %d)", sequence, timeouts)
            sequence += 1

    async def _wait_for_ack(
        self,
        endpoint: Endpoint,
        peer: Addr,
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
            if packet.seq > sequence:
                return True
            # ACK.seq is the next missing chunk, so equality is not an ACK for sequence.


class StopAndWaitReceiver:
    """Write each chunk once while ACKing every copy, including duplicates."""

    def __init__(self, chunk_size: int, offload_io: bool = True) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.chunk_size = chunk_size
        self.offload_io = offload_io
        self.received_sequences: set[int] = set()
        self.rcv_next = 0
        self.duplicates = 0
        self.out_of_order = 0

    async def handle_data(
        self,
        packet: Packet,
        writer: BinaryIO,
        endpoint: Endpoint,
        peer: Addr,
    ) -> None:
        if packet.type != PacketType.DATA:
            raise ValueError("StopAndWaitReceiver can only handle DATA packets")
        if packet.seq == self.rcv_next:
            if self.offload_io:
                await asyncio.to_thread(
                    _write_chunk, writer, packet.seq * self.chunk_size, packet.payload
                )
            else:
                _write_chunk(writer, packet.seq * self.chunk_size, packet.payload)
            self.received_sequences.add(packet.seq)
            self.rcv_next += 1
        elif packet.seq < self.rcv_next:
            self.duplicates += 1
        else:
            self.out_of_order += 1
        ack = Packet(
            PacketType.ACK,
            packet.session_id,
            self.rcv_next,
            build_sack(self.received_sequences, self.rcv_next),
        )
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
