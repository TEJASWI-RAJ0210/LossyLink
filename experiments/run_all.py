"""Run resumable, sequential virtual-time experiment grids."""

import argparse
import csv
import hashlib
import importlib
import itertools
import json
import math
import platform
import subprocess
import sys
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from lossylink.config import MAX_PAYLOAD
from lossylink.emulator.link import LinkConfig
from lossylink.helpers.sim import SimulationConfig, run_transfer
from lossylink.transfer.errors import TransferError

FIELDS = (
    "run_id",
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
    "seed",
    "completed",
    "verified",
    "elapsed_s",
    "goodput_MBps",
    "unique_chunks",
    "data_packets_sent",
    "retransmissions",
    "repair_packets",
    "fec_recovered",
    "wire_bytes_fwd",
    "wire_bytes_rev",
    "overhead_ratio",
    "srtt_mean_ms",
    "rto_mean_ms",
    "git_commit",
    "python_version",
    "timestamp",
    "error",
)


@dataclass(frozen=True, slots=True)
class RunSpec:
    mode: str
    arq: str
    cc: str
    window: int
    fec_k: int
    loss_model: str
    loss: float
    rtt_ms: float
    bw_mbps: float
    queue_kb: int
    file_bytes: int
    chunk_size: int
    seed: int

    @property
    def run_id(self) -> str:
        encoded = json.dumps(asdict(self), sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()[:20]


def load_specs(path: Path) -> list[RunSpec]:
    """Expand grids in file order, removing duplicate parameter combinations."""
    yaml = importlib.import_module("yaml")
    with path.open(encoding="utf-8") as handle:
        document: Any = yaml.safe_load(handle)
    if not isinstance(document, dict) or not isinstance(document.get("defaults"), dict):
        raise TypeError("Scenarios require a defaults mapping and grids list")
    grids = document.get("grids")
    if not isinstance(grids, list):
        raise TypeError("Scenarios require a grids list")
    defaults = document["defaults"]
    specs: dict[str, RunSpec] = {}
    fields = tuple(RunSpec.__dataclass_fields__)
    for grid in grids:
        if not isinstance(grid, dict):
            raise TypeError("Each grid must be a mapping")
        values = {**defaults, **grid}
        seeds = values.get("seeds")
        if not isinstance(seeds, list) or len(set(seeds)) < 5:
            raise ValueError("Each grid requires at least five distinct seeds")
        values["bw_mbps"] = values.get("bandwidth_mbps", values.get("bw_mbps"))
        axes = []
        for name in fields:
            value = values.get("seeds" if name == "seed" else name)
            if value is None:
                raise ValueError(f"Missing scenario parameter {name}")
            axis = value if isinstance(value, list) else [value]
            if not axis:
                raise ValueError(f"Empty scenario parameter {name}")
            axes.append(axis)
        for combination in itertools.product(*axes):
            params = dict(zip(fields, combination, strict=True))
            for name in ("window", "fec_k", "queue_kb", "file_bytes", "chunk_size", "seed"):
                if type(params[name]) is not int:
                    raise ValueError(f"{name} must be an integer")
            for name in ("loss", "rtt_ms", "bw_mbps"):
                if type(params[name]) not in (int, float) or not math.isfinite(params[name]):
                    raise ValueError(f"{name} must be a finite number")
                params[name] = float(params[name])
            for name in ("mode", "arq", "cc", "loss_model"):
                if not isinstance(params[name], str):
                    raise TypeError(f"{name} must be a string")
            spec = RunSpec(**params)
            validate_spec(spec)
            specs.setdefault(spec.run_id, spec)
    return list(specs.values())


def validate_spec(spec: RunSpec) -> None:
    if spec.mode != "virtual" or spec.arq not in {"saw", "gbn", "sr"}:
        raise ValueError("Only virtual mode and saw, gbn or sr are supported")
    if not 1 <= spec.window <= 64 or spec.fec_k < 0:
        raise ValueError("Invalid window or FEC block size")
    if spec.arq == "saw" and spec.window != 1:
        raise ValueError("Stop-and-Wait requires window: 1")
    if not 0 <= spec.loss <= 100 or spec.rtt_ms <= 0 or spec.bw_mbps <= 0:
        raise ValueError("Invalid loss, RTT or bandwidth")
    if spec.queue_kb <= 0 or spec.file_bytes < 0 or spec.chunk_size <= 0:
        raise ValueError("Invalid queue, file or chunk size")


def git_commit() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def run_one(spec: RunSpec, commit: str) -> dict[str, object]:
    row: dict[str, object] = {
        **asdict(spec),
        "run_id": spec.run_id,
        "git_commit": commit,
        "python_version": platform.python_version(),
        "timestamp": datetime.now(UTC).isoformat(),
        "completed": False,
        "verified": False,
    }
    # Later tasks supply these controllers and FEC. Never label a fixed-window
    # run as a different controller or claim FEC was enabled when it was absent.
    if (
        spec.cc not in {"fixed", "reno"}
        or (spec.cc == "reno" and spec.arq != "sr")
        or (spec.fec_k > 0 and (spec.arq != "sr" or spec.fec_k > spec.window))
        or spec.loss_model != "random"
        or spec.chunk_size != MAX_PAYLOAD
    ):
        row["error"] = (
            "Configuration requires an unavailable controller, FEC, loss model or chunk size"
        )
        return row
    try:
        link = LinkConfig(
            delay_ms=spec.rtt_ms / 2,
            loss=spec.loss / 100,
            bandwidth_bps=spec.bw_mbps * 1_000_000,
            queue_bytes=spec.queue_kb * 1024,
        )
        stats = run_transfer(
            SimulationConfig(
                file_bytes=spec.file_bytes,
                cfg_fwd=link,
                cfg_rev=link,
                seed=spec.seed,
                arq=spec.arq,
                window=spec.window,
                cc=spec.cc,
                fec_k=spec.fec_k,
            )
        )
        row.update(
            completed=stats.completed,
            verified=stats.verified,
            elapsed_s=stats.elapsed,
            goodput_MBps=stats.goodput_bytes_per_s / 1_000_000 if stats.verified else "",
            unique_chunks=stats.unique_chunks,
            data_packets_sent=stats.data_packets_sent,
            retransmissions=stats.retransmissions,
            repair_packets=stats.repair_packets,
            fec_recovered=stats.recovered_by_fec,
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
    except (OSError, RuntimeError, TransferError, ValueError) as error:
        row["error"] = str(error)
    return row


def run_grid(specs: list[RunSpec], output: Path, limit: int | None = None) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    done: set[str] = set()
    if output.exists() and output.stat().st_size:
        with output.open(newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            if reader.fieldnames != list(FIELDS):
                raise ValueError("Existing CSV has a different schema")
            done = {row["run_id"] for row in reader}
    fresh = not output.exists() or output.stat().st_size == 0
    commit = git_commit()
    count = 0
    with output.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        if fresh:
            writer.writeheader()
        for spec in specs:
            if spec.run_id in done:
                continue
            if limit is not None and count >= limit:
                break
            writer.writerow(run_one(spec, commit))
            handle.flush()
            count += 1
            print(f"{len(done) + count}/{len(specs)} {spec.run_id}", file=sys.stderr, flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenarios", type=Path, default=Path("experiments/scenarios.yaml"))
    parser.add_argument("--out", type=Path, default=Path("experiments/results/week3.csv"))
    parser.add_argument("--limit", type=int, help="stop after this many new runs")
    parser.add_argument("--no-plots", action="store_true")
    args = parser.parse_args()
    run_grid(load_specs(args.scenarios), args.out, args.limit)
    if not args.no_plots:
        subprocess.run(
            [sys.executable, str(Path(__file__).with_name("plot.py")), "--csv", str(args.out)],
            check=True,
        )


if __name__ == "__main__":
    main()
