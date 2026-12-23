"""Tests for the fixed window controller."""

import pytest

from lossylink.cc.fixed import FixedWindow


def test_fixed_window_is_unchanged_by_feedback() -> None:
    controller = FixedWindow(12)
    controller.on_ack(3, 0.05)
    controller.on_loss()
    controller.on_timeout()
    assert controller.window() == 12
    assert controller.pacing_rate() is None
    assert FixedWindow().window() == 64


@pytest.mark.parametrize("size", [0, 65])
def test_fixed_window_rejects_invalid_sizes(size: int) -> None:
    with pytest.raises(ValueError):
        FixedWindow(size)
