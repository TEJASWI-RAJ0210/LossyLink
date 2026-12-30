"""Reno-like (UDP) window control tests."""

from dataclasses import dataclass

import pytest

from lossylink.cc.reno import RenoWindow
from lossylink.cli.main import _make_parser


@dataclass
class _Clock:
    t: float = 0.0

    def now(self) -> float:
        return self.t


def test_slow_start_and_congestion_avoidance() -> None:
    controller = RenoWindow(_Clock())
    assert controller.window() == 10
    for _ in range(10):
        controller.on_ack(1, 0.05)
    assert controller.window() == 20
    for _ in range(20):
        controller.on_ack(1, 0.05)
    assert controller.window() == 40
    controller.ssthresh = 40
    controller.on_ack(40, 0.05)
    assert controller.window() == 41


def test_loss_is_limited_to_once_per_rtt_and_timeout_resets() -> None:
    clock = _Clock()
    controller = RenoWindow(clock)
    controller.on_ack(10, 0.05)
    controller.on_loss()
    assert controller.cwnd == controller.ssthresh == 10
    clock.t = 0.04
    controller.on_loss()
    assert controller.window() == 10
    clock.t = 0.05
    controller.on_loss()
    assert controller.window() == 5
    controller.on_timeout()
    assert controller.window() == 1
    assert controller.ssthresh == 2.5


def test_window_cap() -> None:
    controller = RenoWindow(_Clock(), max_window=16)
    controller.on_ack(1000, None)
    assert controller.window() == 16
    assert controller.pacing_rate() is None
    with pytest.raises(ValueError):
        RenoWindow(_Clock(), 65)


def test_cli_selects_reno_like_udp() -> None:
    args = _make_parser().parse_args(
        ["send", "sample.bin", "--to", "127.0.0.1:9000", "--arq", "sr", "--cc", "reno"]
    )
    assert args.arq == "sr" and args.cc == "reno"
