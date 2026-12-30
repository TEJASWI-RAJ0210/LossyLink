"""Summarize Week 3 experiment CSVs and plot measured goodput and overhead."""

import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean, stdev

import matplotlib.pyplot as plt

plt.switch_backend("Agg")

PARAMS = (
    "mode",
    "arq",
    "cc",
    "window",
    "fec_k",
    "loss_model",
    "loss",
    "rtt_ms",
    "bw_mbps",
    "queue_kb",
    "file_bytes",
    "chunk_size",
)


def group_cells(rows: list[dict[str, str]]) -> dict[tuple[str, ...], list[dict[str, str]]]:
    cells: dict[tuple[str, ...], list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        cells[tuple(row[key] for key in PARAMS)].append(row)
    return dict(cells)


def summarize(source: Path, directory: Path, summary: Path) -> None:
    with source.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    cells = group_cells(rows)
    directory.mkdir(parents=True, exist_ok=True)
    summary.parent.mkdir(parents=True, exist_ok=True)
    with summary.open("w", encoding="utf-8") as handle:
        handle.write("# Week 3 experiment summary\n\n")
        handle.write(
            "Goodput averages exclude unverified runs. SD is the sample standard deviation.\n\n"
        )
        if any(row["cc"] == "reno" for row in rows):
            handle.write("Reno-like (UDP) is capped at 64 chunks, about 64 KiB per RTT.\n\n")
        handle.write(
            "| ARQ | CC | W | FEC | Loss % | RTT ms | Mbps | KiB queue | Bytes | Seeds | Verified | Success | Goodput MB/s | SD |\n"
        )
        handle.write("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
        for key, group in sorted(cells.items()):
            cell = dict(zip(PARAMS, key, strict=True))
            values = [
                float(row["goodput_MBps"])
                for row in group
                if row["verified"] == "True" and row["goodput_MBps"]
            ]
            avg = f"{mean(values):.6f}" if values else "—"
            sd = f"{stdev(values):.6f}" if len(values) > 1 else "—"
            cc_label = "Reno-like (UDP)" if cell["cc"] == "reno" else cell["cc"]
            handle.write(
                f"| {cell['arq']} | {cc_label} | {cell['window']} | {cell['fec_k']} "
                f"| {cell['loss']} | {cell['rtt_ms']} | {cell['bw_mbps']} "
                f"| {cell['queue_kb']} | {cell['file_bytes']} | {len(group)} "
                f"| {len(values)} | {len(values) / len(group):.1%} | {avg} | {sd} |\n"
            )
    for xfield, metric, ylabel, filename in (
        ("loss", "goodput_MBps", "Goodput (MB/s)", "goodput_loss.png"),
        ("rtt_ms", "goodput_MBps", "Goodput (MB/s)", "goodput_rtt.png"),
        ("loss", "overhead_ratio", "Wire bytes / file bytes", "overhead_loss.png"),
    ):
        series: dict[tuple[str, ...], dict[float, list[float]]] = defaultdict(
            lambda: defaultdict(list)
        )
        series_fields = tuple(field for field in PARAMS if field != xfield)
        for row in rows:
            if row["verified"] == "True" and row[metric]:
                series[tuple(row[field] for field in series_fields)][float(row[xfield])].append(
                    float(row[metric])
                )
        fig, ax = plt.subplots(figsize=(9, 5))
        for key, points in sorted(series.items()):
            xs = sorted(points)
            settings = dict(zip(series_fields, key, strict=True))
            label = (
                f"{settings['arq']} / {'Reno-like (UDP)' if settings['cc'] == 'reno' else settings['cc']} / W={settings['window']} / "
                f"FEC={settings['fec_k']} / "
                f"{'RTT=' + settings['rtt_ms'] + ' ms' if xfield == 'loss' else 'loss=' + settings['loss'] + '%'}"
            )
            ax.errorbar(
                xs,
                [mean(points[x]) for x in xs],
                yerr=[stdev(points[x]) if len(points[x]) > 1 else 0 for x in xs],
                marker="o",
                capsize=3,
                label=label,
            )
        ax.set_xlabel("Loss (%)" if xfield == "loss" else "RTT (ms)")
        ax.set_ylabel(ylabel)
        sizes = sorted({r["file_bytes"] for r in rows})
        bandwidths = sorted({r["bw_mbps"] for r in rows})
        ax.set_title(f"Virtual links · {', '.join(sizes)} B · {', '.join(bandwidths)} Mbps")
        ax.grid(alpha=0.3)
        if series:
            ax.legend(fontsize="small")
        fig.tight_layout()
        fig.savefig(directory / filename, dpi=150)
        plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=Path("experiments/results/week3.csv"))
    parser.add_argument("--plots", type=Path, default=Path("experiments/plots/week3"))
    parser.add_argument("--summary", type=Path, default=Path("experiments/results/summary.md"))
    args = parser.parse_args()
    summarize(args.csv, args.plots, args.summary)


if __name__ == "__main__":
    main()
