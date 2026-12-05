"""Helpers for the protocol v2 64-chunk selective acknowledgement bitmap."""

import struct

_SACK_SIZE = 8
_SACK_MASK = (1 << 64) - 1
_SACK_STRUCT = struct.Struct("!Q")


def build_sack(received: set[int] | int, cum: int) -> bytes:
    """Encode chunks after ``cum`` as an 8-byte big-endian SACK bitmap.

    ``cum`` is the next expected chunk and is therefore not represented in the
    bitmap. For integer input, bits are already positioned relative to ``cum+1``.
    """
    if cum < 0:
        raise ValueError("cumulative acknowledgement cannot be negative")
    if isinstance(received, int):
        if received < 0 or received > _SACK_MASK:
            raise ValueError("SACK bitset must fit in 64 bits")
        bitmap = received
    else:
        bitmap = 0
        for sequence in received:
            if sequence < 0:
                raise ValueError("received sequence numbers cannot be negative")
            offset = sequence - (cum + 1)
            if 0 <= offset < 64:
                bitmap |= 1 << offset
    return _SACK_STRUCT.pack(bitmap)


def parse_sack(cum: int, payload: bytes) -> set[int]:
    """Decode an optional 8-byte SACK bitmap to absolute chunk indexes."""
    if cum < 0:
        raise ValueError("cumulative acknowledgement cannot be negative")
    if not payload:
        return set()
    if len(payload) != _SACK_SIZE:
        raise ValueError("SACK payload must be empty or exactly 8 bytes")
    bitmap = _SACK_STRUCT.unpack(payload)[0]
    return {cum + 1 + bit for bit in range(64) if bitmap & (1 << bit)}
