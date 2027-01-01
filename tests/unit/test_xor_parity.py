"""XOR parity recovery and independent-loss probability checks."""

import random

import pytest

from lossylink.fec.xor_parity import Repair, encode_block, recover
from lossylink.protocol.packet import Packet, PacketType, decode, encode


def test_recover_each_chunk_including_short_last_chunk() -> None:
    rng = random.Random(1)
    chunks = [rng.randbytes(1024) for _ in range(4)] + [rng.randbytes(731)]
    repair = encode_block(chunks)
    packet = Packet(PacketType.REPAIR, 1, 0, repair.encode())
    decoded = Repair.decode(decode(encode(packet)).payload)
    for missing in range(len(chunks)):
        known = chunks[:missing] + chunks[missing + 1:]
        assert recover(decoded, known) == chunks[missing]
    assert recover(decoded, chunks[:-2]) is None


@pytest.mark.parametrize("loss", [0.01, 0.02, 0.05, 0.10])
def test_block_success_probability(loss: float) -> None:
    rng = random.Random(42)
    trials = 100_000
    successful = 0
    for _ in range(trials):
        losses = sum(rng.random() < loss for _ in range(11))
        successful += losses <= 1
    expected = (1 - loss) ** 11 + 11 * loss * (1 - loss) ** 10
    assert successful / trials == pytest.approx(expected, abs=0.005)
