"""Tests for command-line argument validation."""

import argparse

import pytest

from lossylink.cli.main import _drop_rate, _parse_address, _port_number


@pytest.mark.parametrize("value", ["0", "0.05", "1"])
def test_drop_rate_accepts_values_in_range(value: str) -> None:
    assert 0.0 <= _drop_rate(value) <= 1.0


@pytest.mark.parametrize("value", ["-0.01", "1.01", "invalid"])
def test_drop_rate_rejects_invalid_values(value: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        _drop_rate(value)


def test_parse_address_splits_host_and_port() -> None:
    parser = argparse.ArgumentParser()
    assert _parse_address("127.0.0.1:9000", parser) == ("127.0.0.1", 9000)


def test_port_number_rejects_zero() -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        _port_number("0")
