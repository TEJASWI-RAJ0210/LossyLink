"""Measure XOR parity against SR without FEC at 5% loss and 200 ms RTT."""

import csv
from pathlib import Path

from lossylink.emulator.link import LinkConfig
from lossylink.helpers.sim import SimulationConfig, run_transfer


def main() -> None:
    link = LinkConfig(delay_ms=100, loss=0.05, bandwidth_bps=20_000_000,
                      queue_bytes=128 * 1024)
    rows = []
    for k in (0, 5, 10):
        stats = run_transfer(SimulationConfig(
            file_bytes=2 * 1024 * 1024, cfg_fwd=link, cfg_rev=link,
            seed=1, arq="sr", fec_k=k,
        ))
        rows.append({"mode": "virtual", "fec_k": k, "seed": 1, "loss_pct": 5,
                     "rtt_ms": 200, "file_bytes": 2 * 1024 * 1024,
                     "elapsed_s": stats.elapsed, "retransmissions": stats.retransmissions,
                     "repair_packets": stats.repair_packets,
                     "recovered_by_fec": stats.recovered_by_fec, "verified": stats.verified})
    path = Path("experiments/results/fec_compare.csv")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
