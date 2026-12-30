"""Selective Repeat with per-chunk timers and cumulative/SACK acknowledgements."""

import asyncio
import heapq
from collections.abc import Iterable
from dataclasses import dataclass
from typing import BinaryIO

from lossylink.arq.base import TransferStats
from lossylink.arq.rto import INITIAL_RTO, RtoEstimator
from lossylink.arq.stop_and_wait import _error_message, _write_chunk
from lossylink.cc.base import WindowController
from lossylink.cc.fixed import MAX_WINDOW, FixedWindow
from lossylink.config import MAX_RETRIES
from lossylink.protocol.errors import PacketError
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.protocol.sack import build_sack, parse_sack
from lossylink.transfer.errors import TransferError
from lossylink.transport.base import Addr, Endpoint
from lossylink.transport.clock import Clock


@dataclass(slots=True)
class _Chunk:
    data: bytes
    send_time: float
    deadline: float
    acked: bool = False
    retx_count: int = 0
    fast_retransmitted: bool = False


class SelectiveRepeatSender:
    """Retransmit individual missing chunks using a heap of deadlines."""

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
        base = next_seq = 0
        exhausted = False
        pending: dict[int, _Chunk] = {}
        deadlines: list[tuple[float, int]] = []
        queue: asyncio.Queue[tuple[Packet, float] | Exception | None] = asyncio.Queue()
        reader = asyncio.create_task(
            _collect_sacks(endpoint, peer, session_id, clock, stats, queue)
        )

        async def transmit(seq: int, chunk: _Chunk, retry: bool) -> None:
            if chunk.acked:
                raise AssertionError("Cannot retransmit an acknowledged chunk")
            now = clock.now()
            if retry:
                chunk.retx_count += 1
                if chunk.retx_count >= self.max_retries:
                    raise TransferError(
                        f"No ACK for data chunk {seq} after {chunk.retx_count} retries"
                    )
                stats.retransmissions += 1
            else:
                chunk.send_time = now
                stats.bytes_sent += len(chunk.data)
                stats.unique_chunks += 1
            await endpoint.send(encode(Packet(PacketType.DATA, session_id, seq, chunk.data)), peer)
            stats.packets_sent += 1
            stats.data_packets_sent += 1
            chunk.deadline = now + self.rto_estimator.rto
            heapq.heappush(deadlines, (chunk.deadline, seq))

        try:
            while not exhausted or base < next_seq:
                window = max(1, min(self.cc.window(), MAX_WINDOW))
                while not exhausted and next_seq < base + window:
                    if self.offload_io:
                        data = await asyncio.to_thread(next, iterator, None)
                    else:
                        data = next(iterator, None)
                    if not data:
                        exhausted = True
                        break
                    chunk = _Chunk(data, clock.now(), 0.0)
                    pending[next_seq] = chunk
                    await transmit(next_seq, chunk, False)
                    next_seq += 1
                    stats.timing(self.rto_estimator.rto, self.rto_estimator.srtt,
                                 self.cc.window(), base, sum(not c.acked for c in pending.values()))
                if base == next_seq:
                    continue
                # ACKs and retransmissions leave obsolete entries in the heap.
                while deadlines:
                    deadline, seq = deadlines[0]
                    current = pending.get(seq)
                    if current is not None and not current.acked and current.deadline == deadline:
                        break
                    heapq.heappop(deadlines)
                assert deadlines
                deadline, seq = deadlines[0]
                try:
                    response = await asyncio.wait_for(queue.get(), max(0.0, deadline - clock.now()))
                except TimeoutError:
                    heapq.heappop(deadlines)
                    self.rto_estimator.on_timeout()
                    self.cc.on_timeout()
                    stats.timing(self.rto_estimator.rto, self.rto_estimator.srtt,
                                 self.cc.window(), base, sum(not c.acked for c in pending.values()))
                    await transmit(seq, pending[seq], True)
                    continue
                if isinstance(response, Exception):
                    raise response
                if response is None:
                    raise TransferError("UDP endpoint closed before the transfer completed")
                packet, received_at = response
                cum = packet.seq
                if not base <= cum <= next_seq:
                    continue
                try:
                    selective = parse_sack(cum, packet.payload)
                except ValueError:
                    continue
                acked = [i for i in range(base, cum) if not pending[i].acked]
                acked.extend(i for i in sorted(selective) if i in pending and not pending[i].acked)
                if not acked:
                    continue
                sample = None
                for i in sorted(acked, reverse=True):
                    if pending[i].retx_count == 0:
                        sample = received_at - pending[i].send_time
                        break
                for i in acked:
                    pending[i].acked = True
                if sample is not None:
                    self.rto_estimator.add_sample(sample)
                self.cc.on_ack(len(acked), sample)
                # Three distinct later SACKed chunks indicate a likely loss.
                later_acked = sorted(i for i in pending if pending[i].acked)
                for i in range(base, next_seq):
                    chunk = pending[i]
                    if (
                        not chunk.acked
                        and not chunk.fast_retransmitted
                        and sum(j > i for j in later_acked) >= 3
                    ):
                        chunk.fast_retransmitted = True
                        self.cc.on_loss()
                        await transmit(i, chunk, True)
                while base < next_seq and pending[base].acked:
                    del pending[base]
                    base += 1
                stats.timing(self.rto_estimator.rto, self.rto_estimator.srtt,
                             self.cc.window(), base, sum(not c.acked for c in pending.values()),
                             sample=sample is not None)
        finally:
            reader.cancel()
            try:
                await reader
            except asyncio.CancelledError:
                pass


async def _collect_sacks(
    endpoint: Endpoint,
    peer: Addr,
    session_id: int,
    clock: Clock,
    stats: TransferStats,
    queue: asyncio.Queue[tuple[Packet, float] | Exception | None],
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
                queue.put_nowait((packet, clock.now()))
    except Exception as error:  # noqa: BLE001
        queue.put_nowait(error)


class SelectiveRepeatReceiver:
    """Store in-window chunks once and acknowledge them with a bitmap."""

    def __init__(self, chunk_size: int, offload_io: bool = True) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.chunk_size = chunk_size
        self.offload_io = offload_io
        self.rcv_base = 0
        self.bitmap = 0
        self.received_sequences: set[int] = set()
        self.duplicates = 0
        self.out_of_order = 0

    async def handle_data(
        self, packet: Packet, writer: BinaryIO, endpoint: Endpoint, peer: Addr
    ) -> None:
        if packet.type != PacketType.DATA:
            raise ValueError("SelectiveRepeatReceiver can only handle DATA packets")
        offset = packet.seq - self.rcv_base
        if offset < 0 or (offset < MAX_WINDOW and self.bitmap & (1 << offset)):
            self.duplicates += 1
        elif offset < MAX_WINDOW:
            if self.offload_io:
                await asyncio.to_thread(
                    _write_chunk, writer, packet.seq * self.chunk_size, packet.payload
                )
            else:
                _write_chunk(writer, packet.seq * self.chunk_size, packet.payload)
            self.received_sequences.add(packet.seq)
            self.bitmap |= 1 << offset
            if offset:
                self.out_of_order += 1
            while self.bitmap & 1:
                self.bitmap >>= 1
                self.rcv_base += 1
        # Bit zero of the wire bitmap represents rcv_base + 1.
        ack = Packet(
            PacketType.ACK,
            packet.session_id,
            self.rcv_base,
            build_sack(self.bitmap >> 1, self.rcv_base),
        )
        await endpoint.send(encode(ack), peer)
