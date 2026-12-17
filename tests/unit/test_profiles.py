"""Named profile definitions are complete and use one-way delay values."""

import random

import pytest

from lossylink.emulator.link import LinkModel
from lossylink.emulator.profiles import profile_names, profile_pair


@pytest.mark.parametrize(
    ("name", "expected_rtt_ms", "expected_bandwidth"),
    [
        ("good_wifi", 10.0, 50_000_000),
        ("hostel_wifi", 50.0, 20_000_000),
        ("bad_hotspot", 100.0, 5_000_000),
        ("satellite", 600.0, 10_000_000),
    ],
)
def test_profile_rtt_and_bandwidth(
    name: str, expected_rtt_ms: float, expected_bandwidth: int
) -> None:
    forward, reverse = profile_pair(name)
    assert forward.delay_ms + reverse.delay_ms == expected_rtt_ms
    assert forward.bandwidth_bps == reverse.bandwidth_bps == expected_bandwidth
    assert name in profile_names()


def test_unknown_profile_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown network profile"):
        profile_pair("unknown")


@pytest.mark.parametrize("direction", ["fwd", "rev"])
def test_bad_hotspot_seed_seven_has_five_percent_loss_without_long_bursts(
    direction: str,
) -> None:
    config, _ = profile_pair("bad_hotspot")
    link = LinkModel(config, random.Random(f"7:{direction}"))
    dropped = [not link.transmit(100, index / 1000.0) for index in range(10_000)]
    loss_rate = sum(dropped) / len(dropped)
    max_burst = max(
        len(run) for run in "".join("1" if is_dropped else "0" for is_dropped in dropped).split("0")
    )
    assert loss_rate == pytest.approx(0.05, abs=0.005)
    assert max_burst <= 10
