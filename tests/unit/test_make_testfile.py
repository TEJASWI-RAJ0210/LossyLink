"""Tests for the deterministic test-file generator."""

import argparse

import pytest

from scripts.make_testfile import generate_testfile, parse_size


@pytest.mark.parametrize(
    ("text", "expected"),
    [("0", 0), ("10MB", 10 * 1024**2), ("2 GiB", 2 * 1024**3), ("17B", 17)],
)
def test_parse_size(text: str, expected: int) -> None:
    assert parse_size(text) == expected


def test_parse_size_rejects_unknown_units() -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        parse_size("4TB")


def test_generated_file_is_repeatable_for_same_seed(tmp_path) -> None:
    first = generate_testfile(tmp_path / "first.bin", 4097, seed=123)
    second = generate_testfile(tmp_path / "nested" / "second.bin", 4097, seed=123)
    assert first.stat().st_size == 4097
    assert first.read_bytes() == second.read_bytes()


def test_generated_zero_byte_file_is_empty(tmp_path) -> None:
    path = generate_testfile(tmp_path / "empty.bin", 0, seed=1)
    assert path.read_bytes() == b""
