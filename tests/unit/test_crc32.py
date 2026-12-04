"""Tests for the handwritten CRC-32 implementations."""

import random
import zlib

from hypothesis import given
from hypothesis import strategies as st

from lossylink.protocol.crc32 import crc32, crc32_bitwise


def test_known_check_value() -> None:
    assert crc32(b"123456789") == 0xCBF43926
    assert crc32_bitwise(b"123456789") == 0xCBF43926


def test_empty_input() -> None:
    assert crc32(b"") == 0
    assert crc32_bitwise(b"") == 0


def test_matches_zlib_on_seeded_random_inputs() -> None:
    rng = random.Random(1)
    for _ in range(1000):
        data = rng.randbytes(rng.randint(0, 4096))
        expected = zlib.crc32(data)
        assert crc32(data) == expected
        assert crc32_bitwise(data) == expected


@given(
    first=st.binary(max_size=1024),
    second=st.binary(max_size=1024),
    third=st.binary(max_size=1024),
)
def test_incremental_updates_match_concatenated_data(
    first: bytes, second: bytes, third: bytes
) -> None:
    expected = crc32(first + second + third)
    assert crc32(second + third, crc32(first)) == expected
    assert crc32_bitwise(second + third, crc32_bitwise(first)) == expected
