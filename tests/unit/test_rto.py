"""Tests for RFC 6298 timing and Karn's rule in Stop-and-Wait."""

from dataclasses import dataclass

import pytest

from lossylink.arq.base import TransferStats
from lossylink.arq.rto import MAX_RTO, MIN_RTO, RtoEstimator
from lossylink.arq.stop_and_wait import StopAndWaitSender
from lossylink.protocol.packet import Packet, PacketType, decode, encode
from lossylink.transport.base import Addr, Datagram


def test_hand_computed_rtt_sequence() -> None:
    estimator = RtoEstimator()
    assert estimator.rto == 0.5

    estimator.add_sample(0.1)
    assert estimator.srtt == pytest.approx(0.1)
    assert estimator.rttvar == pytest.approx(0.05)
    assert estimator.rto == pytest.approx(0.3)

    estimator.add_sample(0.12)
    assert estimator.srtt == pytest.approx(0.1025)
    assert estimator.rttvar == pytest.approx(0.0425)
    assert estimator.rto == pytest.approx(0.2725)

    estimator.add_sample(0.08)
    assert estimator.srtt == pytest.approx(0.0996875)
    assert estimator.rttvar == pytest.approx(0.0375)
    assert estimator.rto == pytest.approx(0.2496875)


def test_constant_rtt_reduces_variance() -> None:
    estimator = RtoEstimator()
    for _ in range(100):
        estimator.add_sample(0.1)
    assert estimator.rttvar is not None and estimator.rttvar < 1e-12
    assert estimator.rto == pytest.approx(0.101)


def test_backoff_and_clamps() -> None:
    estimator = RtoEstimator()
    for expected in (1.0, 2.0, 4.0, MAX_RTO, MAX_RTO):
        estimator.on_timeout()
        assert estimator.rto == expected
    estimator.add_sample(0.0)
    assert estimator.rto == MIN_RTO
    estimator.add_sample(100.0)
    assert estimator.rto == MAX_RTO


@pytest.mark.parametrize("value", [-1.0, float("nan"), float("inf")])
def test_invalid_rtt_is_rejected(value: float) -> None:
    with pytest.raises(ValueError):
        RtoEstimator().add_sample(value)


@dataclass
class _Clock:
    value: float = 0.0

    def now(self) -> float:
        return self.value


class _ScriptedEndpoint:
    def __init__(self, clock: _Clock, peer: Addr) -> None:
        self.clock = clock
        self.peer = peer
        self.sent_sequences: list[int] = []
        self.receives = 0

    @property
    def local_addr(self) -> Addr:
        return ("local", 1)

    async def send(self, data: bytes, addr: Addr) -> None:
        assert addr == self.peer
        self.sent_sequences.append(decode(data).seq)

    async def recv(self, timeout: float | None = None) -> Datagram | None:
        self.receives += 1
        if self.receives == 1:
            assert timeout is not None
            self.clock.value += timeout
            return None
        self.clock.value += 0.01 if self.receives == 2 else 0.02
        sequence = 1 if self.receives == 2 else 2
        return encode(Packet(PacketType.ACK, 42, sequence, b"")), self.peer

    def close(self) -> None:
        pass


@pytest.mark.asyncio
async def test_stop_and_wait_skips_rtt_for_retransmitted_chunk() -> None:
    clock = _Clock()
    peer = ("peer", 2)
    endpoint = _ScriptedEndpoint(clock, peer)
    sender = StopAndWaitSender(rto=0.05, offload_io=False)
    stats = TransferStats()

    await sender.send_chunks([b"a", b"b"], endpoint, peer, 42, clock, stats)

    assert endpoint.sent_sequences == [0, 0, 1]
    assert stats.retransmissions == 1
    assert sender.rto_estimator.srtt == pytest.approx(0.02)
    assert sender.rto_estimator.rttvar == pytest.approx(0.01)
    assert sender.rto == pytest.approx(0.06)
