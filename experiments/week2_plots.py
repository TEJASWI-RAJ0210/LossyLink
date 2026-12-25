"""Plot measured Week 2 CSV results and representative timing traces."""

import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean, stdev

import matplotlib.pyplot as plt

plt.switch_backend("Agg")


def plot_results(source: Path, directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    with source.open(newline="", encoding="utf-8") as handle:
        rows = [r for r in csv.DictReader(handle) if r["verified"] == "True"]
    for xkey, fixed_key, fixed_value, metric, ylabel, filename in (
        ("loss_pct", "rtt_ms", "50", "goodput_MBps", "Goodput (MB/s)", "goodput_loss.png"),
        ("rtt_ms", "loss_pct", "2", "goodput_MBps", "Goodput (MB/s)", "goodput_rtt.png"),
        (
            "loss_pct",
            "rtt_ms",
            "50",
            "retransmission_ratio",
            "Retransmissions / chunk",
            "retransmission_loss.png",
        ),
    ):
        fig, ax = plt.subplots(figsize=(8, 5))
        for arq in ("saw", "gbn", "sr"):
            groups: dict[float, list[float]] = defaultdict(list)
            for row in rows:
                if row["arq"] == arq and row[fixed_key] == fixed_value:
                    groups[float(row[xkey])].append(float(row[metric]))
            xs = sorted(groups)
            if xs:
                ax.errorbar(
                    xs,
                    [mean(groups[x]) for x in xs],
                    yerr=[stdev(groups[x]) if len(groups[x]) > 1 else 0 for x in xs],
                    marker="o",
                    capsize=3,
                    label=arq.upper(),
                )
        ax.set_xlabel("Loss (%)" if xkey == "loss_pct" else "RTT (ms)")
        ax.set_ylabel(ylabel)
        ax.set_title(f"Week 2 virtual links, {fixed_key}={fixed_value}")
        ax.grid(alpha=0.3)
        ax.legend()
        fig.tight_layout()
        fig.savefig(directory / filename, dpi=150)
        plt.close(fig)

    fig, axes = plt.subplots(3, 1, figsize=(9, 8), sharex=False)
    found = False
    for ax, arq in zip(axes, ("saw", "gbn", "sr"), strict=True):
        trace = directory / f"trace_{arq}.csv"
        if trace.exists():
            with trace.open(newline="", encoding="utf-8") as handle:
                points = list(csv.DictReader(handle))
            times = [float(p["t"]) for p in points]
            ax.plot(times, [1000 * float(p["rto"]) for p in points], label="RTO")
            ax.plot(
                times,
                [1000 * float(p["srtt"]) if p["srtt"] else float("nan") for p in points],
                label="SRTT",
            )
            ax.legend()
            found = True
        ax.set_title(arq.upper())
        ax.set_ylabel("Time (ms)")
        ax.set_xlabel("Elapsed (s)")
        ax.grid(alpha=0.3)
    if found:
        fig.suptitle("Virtual timing at 5% loss, RTT 50 ms, seed 1")
        fig.tight_layout()
        fig.savefig(directory / "timing_trace.png", dpi=150)
    plt.close(fig)
