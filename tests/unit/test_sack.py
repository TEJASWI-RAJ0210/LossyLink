"""Property tests for cumulative ACK and SACK bitmap helpers."""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from lossylink.protocol.sack import build_sack, parse_sack


@given(
    cum=st.integers(min_value=0, max_value=1_000_000),
    offsets=st.sets(st.integers(min_value=0, max_value=63)),
)
def test_sack_round_trips_received_chunks(cum: int, offsets: set[int]) -> None:
    received = {cum + 1 + offset for offset in offsets}
    assert parse_sack(cum, build_sack(received, cum)) == received


def test_sack_excludes_cumulative_and_out_of_window_chunks() -> None:
    cum = 100
    received = {cum, cum + 1, cum + 64, cum + 65}
    assert parse_sack(cum, build_sack(received, cum)) == {cum + 1, cum + 64}


def test_integer_bitset_is_encoded_as_big_endian_uint64() -> None:
    assert build_sack(1, 0) == b"\x00\x00\x00\x00\x00\x00\x00\x01"
    assert parse_sack(0, build_sack(1 << 3, 0)) == {4}


def test_empty_optional_bitmap_and_invalid_payload_length() -> None:
    assert parse_sack(8, b"") == set()
    with pytest.raises(ValueError):
        parse_sack(8, b"short")
