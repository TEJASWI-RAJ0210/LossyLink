"""Selective Repeat impairment and comparative tests."""

import random
from pathlib import Path

import pytest

from lossylink.emulator.link import LinkConfig
from tests.integration.test_go_back_n import _transfer


@pytest.mark.parametrize("loss", [0.0, 0.05, 0.20])
@pytest.mark.parametrize("reorder", [False, True])
@pytest.mark.parametrize("duplicate", [False, True])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_sr_impairment_matrix(
    tmp_path: Path, loss: float, reorder: bool, duplicate: bool, seed: int
) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(random.Random(seed).randbytes(96 * 1024 + 17))
    link = LinkConfig(
        delay_ms=25,
        loss=loss,
        reorder_prob=0.1 if reorder else 0.0,
        duplicate_prob=0.1 if duplicate else 0.0,
    )
    stats = _transfer(source, tmp_path / "out", link, seed, "sr")
    assert stats.bytes_sent == source.stat().st_size
    if loss == 0 and not reorder:
        assert stats.retransmissions == 0


@pytest.mark.parametrize("loss", [0.05, 0.10])
def test_sr_retransmits_less_than_gbn(tmp_path: Path, loss: float) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(random.Random(42).randbytes(1024 * 1024))
    link = LinkConfig(delay_ms=25, loss=loss)
    sr = _transfer(source, tmp_path / "sr", link, 7, "sr")
    gbn = _transfer(source, tmp_path / "gbn", link, 7, "gbn")
    assert sr.retransmissions < gbn.retransmissions
    assert sr.goodput_bytes_per_s > gbn.goodput_bytes_per_s
    assert sr.retransmissions < 0.30 * 1024
