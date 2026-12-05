"""Unit and property tests for the packet codec."""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from lossylink.config import MAX_PAYLOAD, PROTOCOL_VERSION
from lossylink.protocol.errors import PacketError
from lossylink.protocol.packet import Packet, PacketType, decode, encode


@pytest.mark.parametrize("packet_type", list(PacketType))
def test_round_trip_all_types_and_payload_sizes(packet_type: PacketType) -> None:
    for size in range(MAX_PAYLOAD + 1):
        payload = bytes([size % 256]) * size
        packet = Packet(packet_type, session_id=0x12345678, seq=0x9ABCDEF0, payload=payload)
        assert decode(encode(packet)) == packet


def test_rejects_single_bit_corruption_at_each_packet_position() -> None:
    encoded = encode(Packet(PacketType.DATA, 17, 42, b"packet corruption check"))
    for bit_index in range(len(encoded) * 8):
        damaged = bytearray(encoded)
        damaged[bit_index // 8] ^= 1 << (bit_index % 8)
        with pytest.raises(PacketError):
            decode(bytes(damaged))


@st.composite
def encoded_packet_and_bit(draw: st.DrawFn) -> tuple[bytes, int]:
    packet = Packet(
        type=draw(st.sampled_from(list(PacketType))),
        session_id=draw(st.integers(min_value=0, max_value=0xFFFFFFFF)),
        seq=draw(st.integers(min_value=0, max_value=0xFFFFFFFF)),
        payload=draw(st.binary(max_size=MAX_PAYLOAD)),
    )
    encoded = encode(packet)
    bit_index = draw(st.integers(min_value=0, max_value=len(encoded) * 8 - 1))
    return encoded, bit_index


@given(encoded_packet_and_bit())
def test_hypothesis_single_bit_corruption_is_rejected(
    encoded_and_bit: tuple[bytes, int],
) -> None:
    encoded, bit_index = encoded_and_bit
    damaged = bytearray(encoded)
    damaged[bit_index // 8] ^= 1 << (bit_index % 8)
    with pytest.raises(PacketError):
        decode(bytes(damaged))


@given(st.binary(max_size=1200))
def test_garbage_input_never_raises_unexpected_errors(data: bytes) -> None:
    try:
        decode(data)
    except PacketError:
        pass


def test_rejects_payload_larger_than_limit() -> None:
    with pytest.raises(PacketError):
        encode(Packet(PacketType.DATA, 1, 0, bytes(MAX_PAYLOAD + 1)))


def test_protocol_version_is_two() -> None:
    encoded = encode(Packet(PacketType.ACK, 1, 0, b""))
    assert PROTOCOL_VERSION == 2
    assert encoded[2] == 2
