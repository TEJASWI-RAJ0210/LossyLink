"""Handwritten CRC-32 (IEEE 802.3), compatible with ``zlib.crc32``."""

_POLYNOMIAL = 0xEDB88320
_MASK = 0xFFFFFFFF


def _make_table() -> tuple[int, ...]:
    """Build the reflected CRC lookup table once when this module is imported."""
    table: list[int] = []
    for byte in range(256):
        remainder = byte
        for _ in range(8):
            if remainder & 1:
                remainder = (remainder >> 1) ^ _POLYNOMIAL
            else:
                remainder >>= 1
        table.append(remainder & _MASK)
    return tuple(table)


_TABLE = _make_table()


def crc32_bitwise(data: bytes, value: int = 0) -> int:
    """Compute CRC-32 one bit at a time, supporting incremental updates."""
    remainder = (value ^ _MASK) & _MASK
    for byte in data:
        remainder ^= byte
        for _ in range(8):
            if remainder & 1:
                remainder = (remainder >> 1) ^ _POLYNOMIAL
            else:
                remainder >>= 1
    return (remainder ^ _MASK) & _MASK


def crc32(data: bytes, value: int = 0) -> int:
    """Compute table-driven CRC-32, matching ``zlib.crc32(data, value)``."""
    remainder = (value ^ _MASK) & _MASK
    for byte in data:
        remainder = _TABLE[(remainder ^ byte) & 0xFF] ^ (remainder >> 8)
    return (remainder ^ _MASK) & _MASK
