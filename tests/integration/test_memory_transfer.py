"""End-to-end Stop-and-Wait transfers over the deterministic memory network."""

import random
from pathlib import Path

from lossylink.emulator.link import LinkConfig
from tests.helpers.sim import run_transfer


def test_simulated_transfer_verifies_file_with_seeded_loss(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    payload = random.Random(8).randbytes(8 * 1024)
    source.write_bytes(payload)

    stats, result, network = run_transfer(
        source,
        tmp_path / "received",
        cfg_fwd=LinkConfig(loss=0.2, delay_ms=5),
        cfg_rev=LinkConfig(loss=0.2, delay_ms=5),
        seed=42,
    )

    assert result.verified
    assert result.path is not None
    assert result.path.read_bytes() == payload
    assert stats.retransmissions > 0
    assert network.forward_stats.packets > 0
    assert network.reverse_stats.packets > 0


def test_simulation_stats_repeat_for_same_seed(tmp_path: Path) -> None:
    source = tmp_path / "repeat.bin"
    source.write_bytes(random.Random(91).randbytes(4 * 1024))
    forward = LinkConfig(loss=0.03, delay_ms=5)
    reverse = LinkConfig(loss=0.03, delay_ms=5)

    first, first_result, _ = run_transfer(
        source, tmp_path / "first", forward, reverse, seed=17
    )
    second, second_result, _ = run_transfer(
        source, tmp_path / "second", forward, reverse, seed=17
    )

    assert first_result.verified and second_result.verified
    assert first == second
