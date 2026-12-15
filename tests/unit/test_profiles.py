"""Named profile definitions are complete and use one-way delay values."""

import pytest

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
