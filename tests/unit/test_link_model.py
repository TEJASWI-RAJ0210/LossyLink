"""Determinism and behavior tests for the pure link model."""

import random
from itertools import pairwise

import pytest

from lossylink.emulator.link import GilbertElliott, LinkConfig, LinkModel


def _transmission_trace(cfg: LinkConfig, seed: int, count: int) -> list[list[float]]:
    link = LinkModel(cfg, random.Random(seed))
    return [link.transmit(100, index / 1000.0) for index in range(count)]


def test_seed_repeats_trace_and_different_seed_changes_it() -> None:
    config = LinkConfig(delay_ms=10, jitter_ms=5, loss=0.2, reorder_prob=0.1, duplicate_prob=0.1)
    first = _transmission_trace(config, 4, 100)
    assert first == _transmission_trace(config, 4, 100)
    assert first != _transmission_trace(config, 5, 100)


def test_random_loss_rate_is_within_tolerance() -> None:
    link = LinkModel(LinkConfig(loss=0.07), random.Random(11))
    dropped = sum(not link.transmit(100, 0.0) for _ in range(100_000))
    assert abs(dropped / 100_000 - 0.07) <= 0.003


def test_gilbert_elliott_mean_bad_burst_length() -> None:
    bad_to_good = 0.1
    link = LinkModel(
        LinkConfig(burst=GilbertElliott(0.03, bad_to_good)),
        random.Random(12),
    )
    bursts: list[int] = []
    current = 0
    for _ in range(100_000):
        dropped = not link.transmit(100, 0.0)
        if dropped:
            current += 1
        elif current:
            bursts.append(current)
            current = 0
    if current:
        bursts.append(current)
    mean = sum(bursts) / len(bursts)
    assert abs(mean - 1 / bad_to_good) / (1 / bad_to_good) <= 0.1


def test_bandwidth_serializes_back_to_back_packets() -> None:
    size = 1000
    packet_count = 1000
    bandwidth = 8_000_000
    link = LinkModel(LinkConfig(bandwidth_bps=bandwidth, queue_bytes=2_000_000), random.Random(1))
    last = link.transmit(size, 0.0)[0]
    for _ in range(packet_count - 1):
        last = link.transmit(size, 0.0)[0]
    expected = packet_count * size * 8 / bandwidth
    assert last == pytest.approx(expected)


def test_tiny_queue_tail_drops_excess_packets() -> None:
    link = LinkModel(
        LinkConfig(bandwidth_bps=8_000, queue_bytes=100), random.Random(1)
    )
    assert link.transmit(100, 0.0)
    assert link.transmit(100, 0.0) == []


def test_jitter_alone_does_not_reorder_delivery() -> None:
    link = LinkModel(LinkConfig(jitter_ms=100), random.Random(2))
    deliveries = [link.transmit(1, index / 1000)[0] for index in range(1000)]
    assert deliveries == sorted(deliveries)


def test_reorder_probability_reorders_near_configured_rate() -> None:
    link = LinkModel(
        LinkConfig(reorder_prob=0.1, reorder_extra_ms=10), random.Random(3)
    )
    deliveries = [link.transmit(1, index / 1000)[0] for index in range(100_000)]
    reordered = sum(right < left for left, right in pairwise(deliveries))
    assert abs(reordered / len(deliveries) - 0.1) <= 0.02


def test_duplicate_rate_is_near_configured_rate() -> None:
    link = LinkModel(LinkConfig(duplicate_prob=0.2), random.Random(4))
    duplicate_count = sum(
        len(link.transmit(100, index / 1000)) == 2 for index in range(100_000)
    )
    assert abs(duplicate_count / 100_000 - 0.2) <= 0.01


def test_invalid_link_config_is_rejected() -> None:
    with pytest.raises(ValueError, match="loss"):
        LinkConfig(loss=-0.1)
    with pytest.raises(ValueError, match="delay_ms"):
        LinkConfig(delay_ms=float("inf"))
    with pytest.raises(ValueError, match="bandwidth_bps"):
        LinkConfig(bandwidth_bps=0)
    with pytest.raises(ValueError, match="queue_bytes"):
        LinkConfig(queue_bytes=-1)
