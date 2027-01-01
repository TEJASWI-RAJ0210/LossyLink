"""High-level sender for a Stop-and-Wait file transfer."""

import asyncio
import json
import random
from pathlib import Path

from lossylink.arq.base import SenderStrategy, TransferStats
from lossylink.arq.go_back_n import GoBackNSender
from lossylink.arq.selective_repeat import SelectiveRepeatSender
from lossylink.arq.stop_and_wait import StopAndWaitSender
from lossylink.cc.fixed import MAX_WINDOW, FixedWindow
from lossylink.cc.reno import RenoWindow
from lossylink.config import MAX_PAYLOAD, MAX_RETRIES, RTO
from lossylink.protocol.errors import PacketError
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.transfer.chunker import iter_chunks
from lossylink.transfer.errors import TransferError
from lossylink.transfer.hashing import sha256_file
from lossylink.transport.base import Addr, Endpoint
from lossylink.transport.clock import Clock, RealClock


class _CountingEndpoint:
    def __init__(self, endpoint: Endpoint, stats: TransferStats) -> None:
        self.endpoint = endpoint
        self.stats = stats

    @property
    def local_addr(self) -> Addr:
        return self.endpoint.local_addr

    async def send(self, data: bytes, addr: Addr) -> None:
        await self.endpoint.send(data, addr)
        self.stats.wire_bytes_fwd += len(data)

    async def recv(self, timeout: float | None = None) -> tuple[bytes, Addr] | None:
        result = await self.endpoint.recv(timeout)
        if result is not None:
            self.stats.wire_bytes_rev += len(result[0])
        return result

    def close(self) -> None:
        self.endpoint.close()


async def send_file(
    file_path: str | Path,
    endpoint: Endpoint,
    peer: Addr,
    *,
    strategy: SenderStrategy | None = None,
    clock: Clock | None = None,
    stats: TransferStats | None = None,
    rng: random.Random | None = None,
    arq: str = "saw",
    window: int | None = None,
    fec_k: int = 0,
    cc: str = "fixed",
    offload_io: bool = True,
) -> TransferStats:
    """Send a file and return counters after the receiver verifies its hash."""
    path = Path(file_path)
    is_file = await asyncio.to_thread(path.is_file) if offload_io else path.is_file()
    if not is_file:
        raise TransferError(f"File does not exist: {path}")
    file_stat = await asyncio.to_thread(path.stat) if offload_io else path.stat()
    file_size = file_stat.st_size
    checksum = await asyncio.to_thread(sha256_file, path) if offload_io else sha256_file(path)
    transfer_clock = clock or RealClock()
    transfer_stats = stats or TransferStats()
    endpoint = _CountingEndpoint(endpoint, transfer_stats)
    if arq not in {"saw", "gbn", "sr"}:
        raise ValueError("arq must be one of: saw, gbn, sr")
    if window is None:
        window = 1 if arq == "saw" else MAX_WINDOW
    if not 1 <= window <= 64:
        raise ValueError("window must be between 1 and 64")
    if not 0 <= fec_k <= window or (fec_k and arq != "sr"):
        raise ValueError("FEC requires Selective Repeat and 1 <= fec_k <= window")
    if cc not in {"fixed", "reno"} or (cc == "reno" and arq != "sr"):
        raise ValueError("Reno-like (UDP) requires Selective Repeat")
    if strategy is not None:
        sender_strategy = strategy
    elif arq == "saw":
        sender_strategy = StopAndWaitSender(offload_io=offload_io)
    elif arq == "gbn":
        sender_strategy = GoBackNSender(FixedWindow(window), offload_io=offload_io)
    else:
        controller = RenoWindow(transfer_clock, window) if cc == "reno" else FixedWindow(window)
        sender_strategy = SelectiveRepeatSender(
            controller, offload_io=offload_io, fec_k=fec_k,
            total_chunks=(file_size + MAX_PAYLOAD - 1) // MAX_PAYLOAD,
        )
    session_id = (rng or random.SystemRandom()).getrandbits(32)
    transfer_stats.start(transfer_clock)
    sampler = (
        asyncio.create_task(transfer_stats.sample_trace(transfer_clock))
        if transfer_stats.trace_enabled else None
    )

    hello = Packet(
        PacketType.HELLO,
        session_id,
        0,
        json.dumps(
            {
                "filename": path.name,
                "size": file_size,
                "chunk_size": MAX_PAYLOAD,
                "total_chunks": (file_size + MAX_PAYLOAD - 1) // MAX_PAYLOAD,
                "sha256": checksum,
                "arq": arq,
                "window": window,
                "fec_k": fec_k,
            },
            separators=(",", ":"),
        ).encode("utf-8"),
    )

    try:
        hello_ack = await _send_control_and_wait(
            hello, PacketType.HELLO_ACK, endpoint, peer, transfer_clock, transfer_stats
        )
        hello_data = _json_object(hello_ack.payload, "HELLO_ACK")
        if hello_data.get("accept") is not True:
            raise TransferError("The receiver declined the transfer")
        for name, expected in (("arq", arq), ("window", window), ("fec_k", fec_k)):
            if hello_data.get(name) != expected:
                raise TransferError(f"Receiver did not echo requested {name} setting")

        source = await asyncio.to_thread(path.open, "rb") if offload_io else path.open("rb")  # noqa: ASYNC230
        try:
            await sender_strategy.send_chunks(
                iter_chunks(source),
                endpoint,
                peer,
                session_id,
                transfer_clock,
                transfer_stats,
            )
        finally:
            if offload_io:
                await asyncio.to_thread(source.close)
            else:
                source.close()

        fin = Packet(PacketType.FIN, session_id, 0, checksum.encode("ascii"))
        fin_ack = await _send_control_and_wait(
            fin, PacketType.FIN_ACK, endpoint, peer, transfer_clock, transfer_stats
        )
        fin_data = _json_object(fin_ack.payload, "FIN_ACK")
        if fin_data.get("ok") is not True:
            raise TransferError("The receiver could not verify the transferred file")
        for field in ("recovered_by_fec", "duplicates", "out_of_order"):
            value = fin_data.get(field)
            if type(value) is not int or value < 0:
                raise TransferError(f"FIN_ACK contains an invalid {field} count")
            setattr(transfer_stats, field, value)
        transfer_stats.completed = True
        transfer_stats.verified = True
        return transfer_stats
    finally:
        transfer_stats.finish(transfer_clock)
        if sampler is not None:
            sampler.cancel()
            try:
                await sampler
            except asyncio.CancelledError:
                pass


async def _send_control_and_wait(
    packet: Packet,
    expected_type: PacketType,
    endpoint: Endpoint,
    peer: Addr,
    clock: Clock,
    stats: TransferStats,
) -> Packet:
    timeouts = 0
    while True:
        await endpoint.send(encode(packet), peer)
        stats.packets_sent += 1
        response = await _wait_for_type(
            endpoint, peer, packet.session_id, expected_type, RTO, clock, stats
        )
        if response is not None:
            return response
        timeouts += 1
        if timeouts >= MAX_RETRIES:
            raise TransferError(
                f"No {expected_type.name} received after {timeouts} timeouts"
            )
        # Control retries are excluded from the data retransmission ratio.


async def _wait_for_type(
    endpoint: Endpoint,
    peer: Addr,
    session_id: int,
    expected_type: PacketType,
    timeout: float,
    clock: Clock,
    stats: TransferStats,
) -> Packet | None:
    deadline = clock.now() + timeout
    while True:
        remaining = deadline - clock.now()
        if remaining <= 0.0:
            return None
        datagram = await endpoint.recv(timeout=remaining)
        if datagram is None:
            return None
        data, address = datagram
        if address != peer:
            continue
        try:
            response = decode(data)
        except PacketError:
            continue
        if response.session_id != session_id:
            continue
        if response.type == PacketType.ERROR:
            raise TransferError(_remote_error(response.payload))
        if response.type == expected_type:
            stats.acks_received += 1
            return response


def _json_object(payload: bytes, packet_name: str) -> dict[str, object]:
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise TransferError(f"Malformed {packet_name} payload") from error
    if not isinstance(value, dict):
        raise TransferError(f"Malformed {packet_name} payload")
    return value


def _remote_error(payload: bytes) -> str:
    try:
        value = _json_object(payload, "ERROR")
    except TransferError:
        return "The receiver reported a transfer error"
    message = value.get("message")
    return message if isinstance(message, str) else "The receiver reported a transfer error"
