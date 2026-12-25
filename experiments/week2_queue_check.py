"""Investigate GBN sensitivity to bottleneck queue size and window size."""

import csv
from pathlib import Path
from unittest.mock import patch

from lossylink.emulator.link import LinkConfig, LinkModel
from lossylink.helpers.sim import SimulationConfig, run_transfer


def main() -> None:
    original = LinkModel._queue_packet
    rows: list[dict[str, object]] = []
    for loss in (0, 5):
        for queue_kb, window in ((64, 64), (64, 32), (128, 64)):
            drops = 0

            def counted(link: LinkModel, size_bytes: int, now: float) -> float | None:
                nonlocal drops
                result = original(link, size_bytes, now)
                if result is None:
                    drops += 1
                return result

            cfg = LinkConfig(
                delay_ms=25, loss=loss / 100, bandwidth_bps=20_000_000, queue_bytes=queue_kb * 1024
            )
            with patch.object(LinkModel, "_queue_packet", counted):
                stats = run_transfer(SimulationConfig(1024 * 1024, cfg, cfg, 1, "gbn", window))
            rows.append(
                {
                    "loss_pct": loss,
                    "queue_kb": queue_kb,
                    "window": window,
                    "queue_drops": drops,
                    "goodput_MBps": stats.goodput_bytes_per_s / 1e6,
                    "retransmissions": stats.retransmissions,
                }
            )
    out = Path("experiments/results/week2_queue_check.csv")
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
