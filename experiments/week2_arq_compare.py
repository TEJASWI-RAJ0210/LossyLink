"""Run the seeded Week 2 virtual-time ARQ comparison and produce plots."""

import argparse
import csv
import itertools
import sys
from pathlib import Path

from lossylink.emulator.link import LinkConfig
from lossylink.helpers.sim import SimulationConfig, run_transfer
from lossylink.transfer.errors import TransferError

FIELDS = (
    "arq",
    "loss_pct",
    "rtt_ms",
    "seed",
    "file_bytes",
    "bandwidth_bps",
    "queue_bytes",
    "completed",
    "verified",
    "elapsed_s",
    "goodput_MBps",
    "unique_chunks",
    "data_packets_sent",
    "retransmissions",
    "retransmission_ratio",
    "wire_bytes_fwd",
    "wire_bytes_rev",
    "overhead_ratio",
    "srtt_mean_ms",
    "rto_mean_ms",
    "error",
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("experiments/results/week2.csv"))
    parser.add_argument("--plots", type=Path, default=Path("experiments/plots"))
    parser.add_argument("--plot-only", action="store_true")
    parser.add_argument("--limit", type=int, help="stop after this many new runs")
    parser.add_argument("--arq", choices=("saw", "gbn", "sr"), help="run one strategy")
    parser.add_argument("--no-plots", action="store_true")
    parser.add_argument("--merge", nargs="+", type=Path, help="merge complete strategy shards")
    args = parser.parse_args()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.plots.mkdir(parents=True, exist_ok=True)
    if args.merge:
        merge_shards(args.merge, args.out)
        if not args.no_plots:
            from experiments.week2_plots import plot_results

            plot_results(args.out, args.plots)
        return
    if not args.plot_only:
        run_grid(args.out, args.plots, args.limit, args.arq)
    if args.out.exists() and not args.no_plots:
        from experiments.week2_plots import plot_results

        plot_results(args.out, args.plots)


def merge_shards(paths: list[Path], out: Path) -> None:
    rows: dict[tuple[str, str, str, str], dict[str, str]] = {}
    for path in paths:
        with path.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                key = (row["arq"], row["loss_pct"], row["rtt_ms"], row["seed"])
                if key in rows:
                    raise ValueError(f"Duplicate grid row: {key}")
                rows[key] = row
    keys = list(
        itertools.product(
            ("saw", "gbn", "sr"),
            ("0", "1", "2", "5", "10", "20"),
            ("20", "50", "200"),
            ("1", "2", "3", "4", "5"),
        )
    )
    if set(rows) != set(keys):
        raise ValueError("The shards do not contain the complete Week 2 grid")
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows[key] for key in keys)


def run_grid(out: Path, plots: Path, limit: int | None, only_arq: str | None = None) -> None:
    done: set[tuple[str, str, str, str]] = set()
    if out.exists() and out.stat().st_size:
        with out.open(newline="", encoding="utf-8") as source:
            for row in csv.DictReader(source):
                done.add((row["arq"], row["loss_pct"], row["rtt_ms"], row["seed"]))
    new = 0
    fresh = not out.exists() or out.stat().st_size == 0
    with out.open("a", newline="", encoding="utf-8") as target:
        writer = csv.DictWriter(target, fieldnames=FIELDS)
        if fresh:
            writer.writeheader()
        for arq, loss, rtt, seed in itertools.product(
            ("saw", "gbn", "sr"), (0, 1, 2, 5, 10, 20), (20, 50, 200), range(1, 6)
        ):
            if only_arq is not None and arq != only_arq:
                continue
            key = (arq, str(loss), str(rtt), str(seed))
            if key in done:
                continue
            if limit is not None and new >= limit:
                break
            cfg = LinkConfig(
                delay_ms=rtt / 2, loss=loss / 100, bandwidth_bps=20_000_000, queue_bytes=64 * 1024
            )
            row_out: dict[str, object] = {
                "arq": arq,
                "loss_pct": loss,
                "rtt_ms": rtt,
                "seed": seed,
                "file_bytes": 10 * 1024 * 1024,
                "bandwidth_bps": 20_000_000,
                "queue_bytes": 64 * 1024,
                "completed": False,
                "verified": False,
            }
            try:
                stats = run_transfer(
                    SimulationConfig(
                        file_bytes=10 * 1024 * 1024,
                        cfg_fwd=cfg,
                        cfg_rev=cfg,
                        seed=seed,
                        arq=arq,
                        trace=(loss == 5 and rtt == 50 and seed == 1),
                    )
                )
                row_out.update(
                    completed=stats.completed,
                    verified=stats.verified,
                    elapsed_s=stats.elapsed,
                    goodput_MBps=stats.goodput_bytes_per_s / 1_000_000,
                    unique_chunks=stats.unique_chunks,
                    data_packets_sent=stats.data_packets_sent,
                    retransmissions=stats.retransmissions,
                    retransmission_ratio=stats.retransmission_ratio,
                    wire_bytes_fwd=stats.wire_bytes_fwd,
                    wire_bytes_rev=stats.wire_bytes_rev,
                    overhead_ratio=stats.overhead_ratio,
                    srtt_mean_ms=1000 * sum(stats.srtt_samples) / len(stats.srtt_samples)
                    if stats.srtt_samples
                    else "",
                    rto_mean_ms=1000 * sum(stats.rto_samples) / len(stats.rto_samples)
                    if stats.rto_samples
                    else "",
                )
                if stats.trace:
                    stats.write_trace(plots / f"trace_{arq}.csv")
            except (TransferError, OSError, RuntimeError) as error:
                row_out["error"] = str(error)
            writer.writerow(row_out)
            target.flush()
            new += 1
            print(f"{len(done) + new}/270 {key}", file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
