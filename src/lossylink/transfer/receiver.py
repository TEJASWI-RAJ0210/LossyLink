"""High-level receiver for a Stop-and-Wait file transfer."""

import asyncio
import json
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, TypedDict, cast

from lossylink.arq.base import ReceiverStrategy, TransferStats
from lossylink.arq.go_back_n import GoBackNReceiver
from lossylink.arq.selective_repeat import SelectiveRepeatReceiver
from lossylink.arq.stop_and_wait import StopAndWaitReceiver
from lossylink.config import MAX_PAYLOAD, MAX_RETRIES, RTO
from lossylink.protocol.errors import PacketError
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.transfer.errors import TransferError
from lossylink.transfer.hashing import sha256_file
from lossylink.transport.base import Addr, Endpoint
from lossylink.transport.clock import Clock, RealClock

_SHA256_PATTERN = re.compile(r"[0-9a-fA-F]{64}\Z")


class HelloMetadata(TypedDict):
    filename: str
    size: int
    chunk_size: int
    total_chunks: int
    sha256: str
    arq: str
    window: int
    fec_k: int


@dataclass(slots=True)
class TransferResult:
    """Outcome and statistics for one received file."""

    filename: str
    size: int
    path: Path | None
    verified: bool
    stats: TransferStats


async def receive_file(
    endpoint: Endpoint,
    output_dir: str | Path,
    *,
    strategy: ReceiverStrategy | None = None,
    clock: Clock | None = None,
    stats: TransferStats | None = None,
    offload_io: bool = True,
) -> TransferResult:
    """Receive one file, verify its hash, and rename it only on success."""
    destination_dir = Path(output_dir)
    if offload_io:
        await asyncio.to_thread(destination_dir.mkdir, parents=True, exist_ok=True)
    else:
        destination_dir.mkdir(parents=True, exist_ok=True)
    transfer_clock = clock or RealClock()
    transfer_stats = stats or TransferStats()

    hello_packet, peer = await _wait_for_hello(endpoint)
    metadata = _parse_hello(hello_packet.payload)
    safe_name = _safe_filename(metadata["filename"])
    size = metadata["size"]
    chunk_size = metadata["chunk_size"]
    total_chunks = metadata["total_chunks"]
    expected_sha256 = metadata["sha256"].lower()
    destination = _available_destination(destination_dir, safe_name)
    partial_path = destination.with_name(f"{destination.name}.part")
    receiver_strategy: ReceiverStrategy
    if strategy is not None:
        receiver_strategy = strategy
    elif metadata["arq"] == "gbn":
        receiver_strategy = GoBackNReceiver(chunk_size, offload_io=offload_io)
    elif metadata["arq"] == "sr":
        receiver_strategy = SelectiveRepeatReceiver(
            chunk_size, offload_io=offload_io, fec_k=metadata["fec_k"],
            total_chunks=total_chunks, file_size=size,
        )
    else:
        receiver_strategy = StopAndWaitReceiver(chunk_size, offload_io=offload_io)
    session_id = hello_packet.session_id
    hello_ack = Packet(
        PacketType.HELLO_ACK,
        session_id,
        0,
        json.dumps(
            {
                "accept": metadata["fec_k"] == 0 or (
                    metadata["arq"] == "sr" and metadata["fec_k"] <= metadata["window"]
                ),
                "have_chunks": [],
                "arq": metadata["arq"],
                "window": metadata["window"],
                "fec_k": metadata["fec_k"],
            },
            separators=(",", ":"),
        ).encode(),
    )
    transfer_stats.start(transfer_clock)

    if metadata["fec_k"] and (
        metadata["arq"] != "sr" or metadata["fec_k"] > metadata["window"]
    ):
        try:
            await _send(endpoint, hello_ack, peer, transfer_stats)
        finally:
            transfer_stats.finish(transfer_clock)
        raise TransferError("FEC requires Selective Repeat and fec_k <= window")

    verified = False
    final_ack = Packet(
        PacketType.FIN_ACK,
        session_id,
        0,
        b'{"ok":false}',
    )
    try:
        async with _open_binary(partial_path, offload_io) as writer:
            await _send(endpoint, hello_ack, peer, transfer_stats)
            while True:
                datagram = await endpoint.recv()
                if datagram is None:
                    raise TransferError("UDP endpoint closed before the transfer completed")
                data, address = datagram
                if address != peer:
                    continue
                try:
                    packet = decode(data)
                except PacketError:
                    continue
                if packet.session_id != session_id:
                    continue

                if packet.type == PacketType.HELLO:
                    # The original HELLO_ACK may have been lost; repeat it idempotently.
                    await _send(endpoint, hello_ack, peer, transfer_stats)
                elif packet.type == PacketType.DATA:
                    expected_length = _expected_chunk_length(
                        packet.seq, size, chunk_size
                    )
                    if expected_length is None or len(packet.payload) != expected_length:
                        await _send_error(
                            endpoint,
                            session_id,
                            peer,
                            "invalid_data",
                            "Received a data chunk with an invalid sequence or length",
                            transfer_stats,
                        )
                        raise TransferError("Received a data chunk with an invalid sequence or length")
                    received_sequences: set[int] = getattr(
                        receiver_strategy, "received_sequences", set()
                    )
                    is_duplicate = packet.seq in received_sequences
                    await receiver_strategy.handle_data(packet, writer, endpoint, peer)
                    transfer_stats.packets_sent += 1
                    if is_duplicate:
                        transfer_stats.retransmissions += 1
                    else:
                        transfer_stats.bytes_sent += len(packet.payload)
                elif packet.type == PacketType.REPAIR and isinstance(
                    receiver_strategy, SelectiveRepeatReceiver
                ):
                    await receiver_strategy.handle_repair(packet, writer, endpoint, peer)
                elif packet.type == PacketType.FIN:
                    if offload_io:
                        await asyncio.to_thread(writer.flush)
                    else:
                        writer.flush()
                    completed_sequences: set[int] = getattr(
                        receiver_strategy, "received_sequences", set()
                    )
                    all_chunks_present = len(completed_sequences) == total_chunks
                    if offload_io:
                        actual_sha256 = await asyncio.to_thread(sha256_file, partial_path)
                    else:
                        actual_sha256 = sha256_file(partial_path)
                    fin_sha256 = packet.payload.decode("ascii", errors="ignore").lower()
                    verified = (
                        all_chunks_present
                        and fin_sha256 == expected_sha256
                        and actual_sha256 == expected_sha256
                    )
                    transfer_stats.duplicates = getattr(receiver_strategy, "duplicates", 0)
                    transfer_stats.recovered_by_fec = getattr(receiver_strategy, "recovered_by_fec", 0)
                    transfer_stats.out_of_order = getattr(receiver_strategy, "out_of_order", 0)
                    final_ack = Packet(
                        PacketType.FIN_ACK,
                        session_id,
                        0,
                        json.dumps(
                            {
                                "ok": verified,
                                "recovered_by_fec": transfer_stats.recovered_by_fec,
                                "duplicates": transfer_stats.duplicates,
                                "out_of_order": transfer_stats.out_of_order,
                            },
                            separators=(",", ":"),
                        ).encode(),
                    )
                    await _send(endpoint, final_ack, peer, transfer_stats)
                    break

        if verified:
            if offload_io:
                await asyncio.to_thread(partial_path.rename, destination)
            else:
                partial_path.rename(destination)
            transfer_stats.bytes_sent = size
        transfer_stats.finish(transfer_clock)
        await _reply_to_duplicate_fin(
            endpoint,
            peer,
            session_id,
            hello_ack,
            final_ack,
            transfer_clock,
            transfer_stats,
        )
        return TransferResult(
            filename=safe_name,
            size=size,
            path=destination if verified else None,
            verified=verified,
            stats=transfer_stats,
        )
    except BaseException:
        transfer_stats.finish(transfer_clock)
        raise


async def _wait_for_hello(endpoint: Endpoint) -> tuple[Packet, Addr]:
    while True:
        datagram = await endpoint.recv()
        if datagram is None:
            raise TransferError("UDP endpoint closed before a transfer started")
        data, peer = datagram
        try:
            packet = decode(data)
        except PacketError:
            continue
        if packet.type != PacketType.HELLO:
            continue
        return packet, peer


def _parse_hello(payload: bytes) -> HelloMetadata:
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise TransferError("Received a malformed HELLO payload") from error
    if not isinstance(value, dict):
        raise TransferError("Received a malformed HELLO payload")

    filename = value.get("filename")
    size = value.get("size")
    chunk_size = value.get("chunk_size")
    total_chunks = value.get("total_chunks")
    sha256 = value.get("sha256")
    arq = value.get("arq")
    window = value.get("window")
    fec_k = value.get("fec_k")
    if not isinstance(filename, str) or not filename.strip():
        raise TransferError("HELLO is missing a valid filename")
    if type(size) is not int or size < 0:
        raise TransferError("HELLO is missing a valid file size")
    if type(chunk_size) is not int or not 1 <= chunk_size <= MAX_PAYLOAD:
        raise TransferError("HELLO has an invalid chunk size")
    expected_total = (size + chunk_size - 1) // chunk_size
    if type(total_chunks) is not int or total_chunks != expected_total:
        raise TransferError("HELLO has an invalid total chunk count")
    if not isinstance(sha256, str) or _SHA256_PATTERN.fullmatch(sha256) is None:
        raise TransferError("HELLO has an invalid SHA-256 digest")
    if not isinstance(arq, str) or arq not in {"saw", "gbn", "sr"}:
        raise TransferError("HELLO has an unsupported ARQ strategy")
    if type(window) is not int or not 1 <= window <= 64:
        raise TransferError("HELLO has an invalid window size")
    if type(fec_k) is not int or fec_k < 0:
        raise TransferError("HELLO has an invalid FEC block size")
    return {
        "filename": filename,
        "size": size,
        "chunk_size": chunk_size,
        "total_chunks": total_chunks,
        "sha256": sha256,
        "arq": arq,
        "window": window,
        "fec_k": fec_k,
    }


def _safe_filename(filename: str) -> str:
    # Normalize both separators so Windows paths cannot escape the output directory.
    safe_name = Path(filename.replace("\\", "/")).name
    if safe_name in {"", ".", ".."} or any(char in safe_name for char in '<>:"|?*'):
        raise TransferError("The requested filename is not valid on Windows")
    if safe_name.endswith((" ", ".")):
        raise TransferError("The requested filename is not valid on Windows")
    return safe_name


def _available_destination(output_dir: Path, filename: str) -> Path:
    original = Path(filename)
    candidate = output_dir / filename
    suffix_number = 1
    while candidate.exists() or candidate.with_name(f"{candidate.name}.part").exists():
        candidate = output_dir / f"{original.stem} ({suffix_number}){original.suffix}"
        suffix_number += 1
    return candidate


def _expected_chunk_length(sequence: int, size: int, chunk_size: int) -> int | None:
    total_chunks = (size + chunk_size - 1) // chunk_size
    if sequence >= total_chunks:
        return None
    return min(chunk_size, size - sequence * chunk_size)


@asynccontextmanager
async def _open_binary(
    path: Path, offload_io: bool
) -> AsyncIterator[BinaryIO]:
    def open_writer() -> BinaryIO:
        return cast(BinaryIO, path.open("x+b"))

    if offload_io:
        writer = await asyncio.to_thread(open_writer)
    else:
        writer = open_writer()
    try:
        yield writer
    finally:
        if offload_io:
            await asyncio.to_thread(writer.close)
        else:
            writer.close()


async def _send(
    endpoint: Endpoint,
    packet: Packet,
    peer: Addr,
    stats: TransferStats,
) -> None:
    await endpoint.send(encode(packet), peer)
    stats.packets_sent += 1


async def _send_error(
    endpoint: Endpoint,
    session_id: int,
    peer: Addr,
    code: str,
    message: str,
    stats: TransferStats,
) -> None:
    packet = Packet(
        PacketType.ERROR,
        session_id,
        0,
        json.dumps({"code": code, "message": message}, separators=(",", ":")).encode(),
    )
    await _send(endpoint, packet, peer, stats)


async def _reply_to_duplicate_fin(
    endpoint: Endpoint,
    peer: Addr,
    session_id: int,
    hello_ack: Packet,
    fin_ack: Packet,
    clock: Clock,
    stats: TransferStats,
) -> None:
    # Keep a short completion window so a lost FIN_ACK can be answered on retry.
    deadline = clock.now() + RTO * MAX_RETRIES
    while (remaining := deadline - clock.now()) > 0.0:
        datagram = await endpoint.recv(timeout=min(RTO, remaining))
        if datagram is None:
            continue
        data, address = datagram
        if address != peer:
            continue
        try:
            packet = decode(data)
        except PacketError:
            continue
        if packet.session_id != session_id:
            continue
        if packet.type == PacketType.FIN:
            await _send(endpoint, fin_ack, peer, stats)
            stats.retransmissions += 1
        elif packet.type == PacketType.HELLO:
            await _send(endpoint, hello_ack, peer, stats)
