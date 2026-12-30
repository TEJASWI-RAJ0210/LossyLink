"""Capture the Reno-like (UDP) congestion window at 1% virtual loss."""

import argparse
from pathlib import Path

import matplotlib.pyplot as plt

from lossylink.emulator.link import LinkConfig
from lossylink.helpers.sim import SimulationConfig, run_transfer

plt.switch_backend("Agg")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("experiments/plots/reno"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    link = LinkConfig(delay_ms=100, loss=0.01, bandwidth_bps=20_000_000, queue_bytes=64 * 1024)
    stats = run_transfer(SimulationConfig(
        file_bytes=2 * 1024 * 1024, cfg_fwd=link, cfg_rev=link,
        seed=1, arq="sr", trace=True, cc="reno",
    ))
    stats.write_trace(args.out / "window.csv")
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.step([p.t for p in stats.trace], [p.window for p in stats.trace], where="post")
    ax.set(xlabel="Elapsed (s)", ylabel="Window (chunks)",
           title="Reno-like (UDP) · 1% loss · RTT 200 ms · 20 Mbps · 2 MiB")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(args.out / "window.png", dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    main()
