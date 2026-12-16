"""Smoke test a file transfer using virtual time and memory endpoints."""

import time

from lossylink.emulator.link import LinkConfig
from lossylink.helpers.sim import SimulationConfig, run_transfer


def test_one_mib_stop_and_wait_transfer_at_100ms_rtt_is_fast_in_wall_time() -> None:
    config = SimulationConfig(
        file_bytes=1024 * 1024,
        cfg_fwd=LinkConfig(delay_ms=50),
        cfg_rev=LinkConfig(delay_ms=50),
        seed=3,
    )
    started = time.perf_counter()
    stats = run_transfer(config)
    wall_seconds = time.perf_counter() - started

    assert stats.bytes_sent == 1024 * 1024
    assert stats.retransmissions == 0
    assert stats.elapsed >= 100.0
    assert wall_seconds < 2.0
