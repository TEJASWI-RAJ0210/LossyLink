"""Encoding and decoding for the LossyLink wire packet format."""

import struct
from dataclasses import dataclass
from enum import IntEnum

from lossylink.config import MAGIC, MAX_PAYLOAD, PROTOCOL_VERSION
from lossylink.fec.xor_parity import REPAIR_SIZE
from lossylink.protocol.crc32 import crc32
from lossylink.protocol.errors import PacketError

_HEADER = struct.Struct("!HBBIIH")
_CRC = struct.Struct("!I")
HEADER_SIZE = _HEADER.size
TRAILER_SIZE = _CRC.size


class PacketType(IntEnum):
    """Packet kinds defined by wire protocol version 1."""

    HELLO = 1
    HELLO_ACK = 2
    DATA = 3
    ACK = 4
    FIN = 5
    FIN_ACK = 6
    ERROR = 7
    REPAIR = 8


@dataclass(frozen=True, slots=True)
class Packet:
    """A decoded or to-be-encoded protocol packet."""

    type: PacketType
    session_id: int
    seq: int
    payload: bytes


def encode(packet: Packet) -> bytes:
    """Serialize a packet and append CRC-32 over its header and payload."""
    try:
        packet_type = PacketType(packet.type)
    except (TypeError, ValueError) as error:
        raise PacketError(f"unknown packet type: {packet.type!r}") from error

    if not 0 <= packet.session_id <= 0xFFFFFFFF:
        raise PacketError("session_id must fit in an unsigned 32-bit integer")
    if not 0 <= packet.seq <= 0xFFFFFFFF:
        raise PacketError("seq must fit in an unsigned 32-bit integer")
    if not isinstance(packet.payload, bytes):
        raise PacketError("payload must be bytes")
    limit = REPAIR_SIZE if packet_type == PacketType.REPAIR else MAX_PAYLOAD
    if len(packet.payload) > limit:
        raise PacketError(f"payload exceeds maximum of {MAX_PAYLOAD} bytes")

    header = _HEADER.pack(
        MAGIC,
        PROTOCOL_VERSION,
        packet_type,
        packet.session_id,
        packet.seq,
        len(packet.payload),
    )
    body = header + packet.payload
    return body + _CRC.pack(crc32(body))


def decode(data: bytes) -> Packet:
    """Parse a packet, raising ``PacketError`` for invalid or corrupted input."""
    if len(data) < HEADER_SIZE + TRAILER_SIZE:
        raise PacketError("packet is too short")

    magic, version, packet_type_value, session_id, seq, payload_len = _HEADER.unpack_from(data)
    if magic != MAGIC:
        raise PacketError("wrong packet magic")
    if version != PROTOCOL_VERSION:
        raise PacketError(f"unsupported protocol version: {version}")
    limit = REPAIR_SIZE if packet_type_value == PacketType.REPAIR else MAX_PAYLOAD
    if payload_len > limit:
        raise PacketError(f"payload exceeds maximum of {MAX_PAYLOAD} bytes")
    expected_length = HEADER_SIZE + payload_len + TRAILER_SIZE
    if len(data) != expected_length:
        raise PacketError("packet length does not match payload length")

    body = data[:-TRAILER_SIZE]
    received_crc = _CRC.unpack_from(data, len(body))[0]
    if crc32(body) != received_crc:
        raise PacketError("packet CRC mismatch")

    try:
        packet_type = PacketType(packet_type_value)
    except ValueError as error:
        raise PacketError(f"unknown packet type: {packet_type_value}") from error

    payload = data[HEADER_SIZE:-TRAILER_SIZE]
    return Packet(packet_type, session_id, seq, payload)
