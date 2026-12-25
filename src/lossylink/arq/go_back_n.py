"""Go-Back-N sender and in-order receiver."""

import asyncio
from collections.abc import Iterable
from typing import BinaryIO

from lossylink.arq.base import TransferStats
from lossylink.arq.rto import INITIAL_RTO, RtoEstimator
from lossylink.arq.stop_and_wait import _error_message, _write_chunk
from lossylink.cc.base import WindowController
from lossylink.cc.fixed import MAX_WINDOW, FixedWindow
from lossylink.config import MAX_RETRIES
from lossylink.protocol.errors import PacketError
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.transfer.errors import TransferError
from lossylink.transport.base import Addr, Endpoint
from lossylink.transport.clock import Clock


class GoBackNSender:
    """Keep one timer for the oldest unacknowledged chunk."""

    def __init__(
        self,
        cc: WindowController | None = None,
        *,
        rto: float = INITIAL_RTO,
        max_retries: int = MAX_RETRIES,
        offload_io: bool = True,
    ) -> None:
        if max_retries < 1:
            raise ValueError("max_retries must be at least one")
        self.cc = cc if cc is not None else FixedWindow()
        self.rto_estimator = RtoEstimator(rto)
        self.max_retries = max_retries
        self.offload_io = offload_io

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
        base = next_seq = timeouts = 0
        exhausted = False
        deadline: float | None = None
        pending: dict[int, bytes] = {}
        send_time: dict[int, float] = {}
        retransmitted: dict[int, bool] = {}
        ack_queue: asyncio.Queue[tuple[int, float] | Exception | None] = asyncio.Queue()
        reader = asyncio.create_task(
            _collect_acks(endpoint, peer, session_id, clock, stats, ack_queue)
        )
        try:
            while not exhausted or base < next_seq:
                window = max(1, min(self.cc.window(), MAX_WINDOW))
                while not exhausted and next_seq < base + window:
                    if self.offload_io:
                        chunk = await asyncio.to_thread(next, iterator, None)
                    else:
                        chunk = next(iterator, None)
                    if not chunk:
                        exhausted = True
                        break
                    pending[next_seq] = chunk
                    send_time[next_seq] = clock.now()
                    retransmitted[next_seq] = False
                    if base == next_seq:
                        deadline = send_time[next_seq] + self.rto_estimator.rto
                    await endpoint.send(
                        encode(Packet(PacketType.DATA, session_id, next_seq, chunk)), peer
                    )
                    stats.bytes_sent += len(chunk)
                    stats.packets_sent += 1
                    stats.unique_chunks += 1
                    stats.data_packets_sent += 1
                    next_seq += 1
                    stats.timing(self.rto_estimator.rto, self.rto_estimator.srtt,
                                 window, base, next_seq - base)
                if base == next_seq:
                    continue
                assert deadline is not None
                try:
                    ack = await asyncio.wait_for(
                        ack_queue.get(), timeout=max(0.0, deadline - clock.now())
                    )
                except TimeoutError:
                    timeouts += 1
                    self.rto_estimator.on_timeout()
                    self.cc.on_timeout()
                    stats.timing(self.rto_estimator.rto, self.rto_estimator.srtt,
                                 window, base, next_seq - base)
                    if timeouts >= self.max_retries:
                        raise TransferError(
                            f"No ACK for data chunk {base} after {timeouts} timeouts"
                        ) from None
                    # A cumulative ACK cannot identify which retransmission arrived.
                    for seq in range(base, next_seq):
                        retransmitted[seq] = True
                        await endpoint.send(
                            encode(Packet(PacketType.DATA, session_id, seq, pending[seq])), peer
                        )
                        stats.packets_sent += 1
                        stats.data_packets_sent += 1
                        stats.retransmissions += 1
                    deadline = clock.now() + self.rto_estimator.rto
                    continue
                if isinstance(ack, Exception):
                    raise ack
                if ack is None:
                    raise TransferError("UDP endpoint closed before the transfer completed")
                cum, received_at = ack
                if not base < cum <= next_seq:
                    continue
                sample = next(
                    (
                        received_at - send_time[seq]
                        for seq in range(cum - 1, base - 1, -1)
                        if not retransmitted[seq]
                    ),
                    None,
                )
                if sample is not None:
                    self.rto_estimator.add_sample(sample)
                self.cc.on_ack(cum - base, sample)
                for seq in range(base, cum):
                    del pending[seq], send_time[seq], retransmitted[seq]
                base = cum
                stats.timing(self.rto_estimator.rto, self.rto_estimator.srtt,
                             window, base, next_seq - base, sample=sample is not None)
                timeouts = 0
                deadline = clock.now() + self.rto_estimator.rto if base < next_seq else None
        finally:
            reader.cancel()
            try:
                await reader
            except asyncio.CancelledError:
                pass


async def _collect_acks(
    endpoint: Endpoint,
    peer: Addr,
    session_id: int,
    clock: Clock,
    stats: TransferStats,
    queue: asyncio.Queue[tuple[int, float] | Exception | None],
) -> None:
    try:
        while True:
            datagram = await endpoint.recv()
            if datagram is None:
                queue.put_nowait(None)
                return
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
            if packet.type == PacketType.ACK:
                stats.acks_received += 1
                queue.put_nowait((packet.seq, clock.now()))
    # Relay background receive failures to the sender waiting on the queue.
    except Exception as error:  # noqa: BLE001
        queue.put_nowait(error)


class GoBackNReceiver:
    """Accept only the next chunk and acknowledge every DATA packet."""

    def __init__(self, chunk_size: int, offload_io: bool = True) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.chunk_size = chunk_size
        self.offload_io = offload_io
        self.rcv_next = 0
        self.received_sequences: set[int] = set()
        self.duplicates = 0
        self.out_of_order = 0

    async def handle_data(
        self, packet: Packet, writer: BinaryIO, endpoint: Endpoint, peer: Addr
    ) -> None:
        if packet.type != PacketType.DATA:
            raise ValueError("GoBackNReceiver can only handle DATA packets")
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
        await endpoint.send(
            encode(Packet(PacketType.ACK, packet.session_id, self.rcv_next, b"")), peer
        )
