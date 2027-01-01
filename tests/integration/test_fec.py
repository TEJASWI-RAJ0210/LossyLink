"""Selective Repeat with XOR parity over seeded virtual links."""

import pytest

from lossylink.emulator.link import LinkConfig
from lossylink.helpers.sim import SimulationConfig, run_transfer


@pytest.mark.parametrize("fec_k", [0, 5, 10])
@pytest.mark.parametrize("loss", [0.0, 0.05, 0.20])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_fec_transfers(fec_k: int, loss: float, seed: int) -> None:
    link = LinkConfig(delay_ms=25, loss=loss, bandwidth_bps=20_000_000, queue_bytes=128 * 1024)
    stats = run_transfer(SimulationConfig(
        file_bytes=256 * 1024 + 731, cfg_fwd=link, cfg_rev=link,
        seed=seed, arq="sr", fec_k=fec_k,
    ))
    assert stats.verified
    if fec_k:
        assert stats.repair_packets == (257 + fec_k - 1) // fec_k
        if loss:
            assert stats.recovered_by_fec > 0
        else:
            assert stats.retransmissions == 0
    else:
        assert stats.repair_packets == stats.recovered_by_fec == 0
