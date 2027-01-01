"""Single-erasure XOR parity for blocks of data chunks."""

import struct
from collections.abc import Sequence
from dataclasses import dataclass

from lossylink.config import MAX_PAYLOAD

_HEADER = struct.Struct("!BH")
REPAIR_SIZE = _HEADER.size + MAX_PAYLOAD


@dataclass(frozen=True, slots=True)
class Repair:
    count: int
    length_xor: int
    data_xor: int

    def encode(self) -> bytes:
        return _HEADER.pack(self.count, self.length_xor) + self.data_xor.to_bytes(MAX_PAYLOAD, "big")

    @classmethod
    def decode(cls, payload: bytes) -> "Repair":
        if len(payload) != REPAIR_SIZE:
            raise ValueError("Invalid repair payload length")
        count, length_xor = _HEADER.unpack_from(payload)
        if not 1 <= count <= 64 or length_xor >= 2 * MAX_PAYLOAD:
            raise ValueError("Invalid repair header")
        return cls(count, length_xor, int.from_bytes(payload[_HEADER.size:], "big"))


def _value(data: bytes) -> int:
    if not 0 < len(data) <= MAX_PAYLOAD:
        raise ValueError("Invalid data chunk size")
    return int.from_bytes(data.ljust(MAX_PAYLOAD, b"\0"), "big")


def encode_block(chunks: Sequence[bytes]) -> Repair:
    """XOR zero-padded chunks and their original lengths."""
    if not 1 <= len(chunks) <= 64:
        raise ValueError("A block must contain 1 to 64 chunks")
    length_xor = data_xor = 0
    for chunk in chunks:
        length_xor ^= len(chunk)
        data_xor ^= _value(chunk)
    return Repair(len(chunks), length_xor, data_xor)


def recover(repair: Repair, known: Sequence[bytes]) -> bytes | None:
    """Recover one missing chunk when all other block chunks are available."""
    if len(known) != repair.count - 1:
        return None
    length, value = repair.length_xor, repair.data_xor
    for chunk in known:
        length ^= len(chunk)
        value ^= _value(chunk)
    if not 0 < length <= MAX_PAYLOAD:
        raise ValueError("Invalid recovered chunk length")
    return value.to_bytes(MAX_PAYLOAD, "big")[:length]
