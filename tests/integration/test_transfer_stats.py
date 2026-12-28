"""Deterministic transfer metrics and trace coverage."""

import csv
from pathlib import Path

import pytest

from lossylink.emulator.link import LinkConfig
from lossylink.helpers.sim import SimulationConfig, run_transfer


@pytest.mark.parametrize("arq", ["saw", "gbn", "sr"])
def test_no_loss_virtual_link_needs_no_retransmissions(arq: str) -> None:
    link = LinkConfig(delay_ms=25, bandwidth_bps=20_000_000, queue_bytes=128 * 1024)
    stats = run_transfer(SimulationConfig(file_bytes=128 * 1024, cfg_fwd=link, cfg_rev=link, arq=arq))
    assert stats.verified
    assert stats.retransmissions == 0


@pytest.mark.parametrize("arq", ["saw", "gbn", "sr"])
def test_seeded_stats_and_trace_are_repeatable(tmp_path: Path, arq: str) -> None:
    link = LinkConfig(delay_ms=25, loss=0.05, bandwidth_bps=20_000_000)
    cfg = SimulationConfig(
        file_bytes=64 * 1024 + 7, cfg_fwd=link, cfg_rev=link, seed=7, arq=arq, trace=True
    )
    first = run_transfer(cfg)
    second = run_transfer(cfg)
    assert first == second
    assert first.completed and first.verified
    assert first.unique_chunks == 65
    assert first.data_packets_sent == first.unique_chunks + first.retransmissions
    assert first.wire_bytes_fwd > first.bytes_sent
    assert first.wire_bytes_rev > 0
    assert first.retransmission_ratio == pytest.approx(first.retransmissions / 65)
    assert first.overhead_ratio == pytest.approx(
        (first.wire_bytes_fwd + first.wire_bytes_rev) / first.bytes_sent
    )
    assert first.rto_samples and len(first.rto_samples) == len(first.srtt_samples)
    assert len(first.trace) > 1
    assert all(b.t - a.t == pytest.approx(0.05) for a, b in zip(first.trace, first.trace[1:]))
    trace = tmp_path / "trace.csv"
    first.write_trace(trace)
    with trace.open(newline="", encoding="utf-8") as handle:
        assert len(list(csv.DictReader(handle))) == len(first.trace)
