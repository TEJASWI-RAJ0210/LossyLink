"""Measure Week 1 Stop-and-Wait goodput and retransmissions on loopback."""

import argparse
import asyncio
import csv
import random
import tempfile
from pathlib import Path
from typing import TypedDict

from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import UdpEndpoint
from scripts.make_testfile import generate_testfile

_LOSS_RATES = (0.0, 0.01, 0.05, 0.10)
_DEFAULT_OUTPUT = Path("experiments/results/week1_baseline.csv")
_DEFAULT_SIZE = 1024 * 1024
_SEED = 42


class BaselineRow(TypedDict):
    loss_percent: int
    seed: int
    file_size_bytes: int
    elapsed_seconds: float
    goodput_mb_per_s: float
    packets_sent: int
    retransmissions: int
    verified: bool
    environment: str


async def _measure_case(source: Path, loss_rate: float, seed: int) -> BaselineRow:
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0), drop_rate=loss_rate, seed=seed)
    with tempfile.TemporaryDirectory(prefix="lossylink-week1-received-") as out_dir:
        receive_task = asyncio.create_task(receive_file(receiver, Path(out_dir)))
        try:
            stats = await send_file(
                source,
                sender,
                receiver.local_addr,
                rng=random.Random(seed),
            )
            result = await receive_task
            if not result.verified:
                raise RuntimeError(f"Transfer failed verification at {loss_rate:.0%} loss")
            return {
                "loss_percent": round(loss_rate * 100),
                "seed": seed,
                "file_size_bytes": source.stat().st_size,
                "elapsed_seconds": stats.elapsed,
                "goodput_mb_per_s": stats.goodput_bytes_per_s / 1_000_000,
                "packets_sent": stats.packets_sent,
                "retransmissions": stats.retransmissions,
                "verified": True,
                "environment": "loopback_seeded_drop_filter",
            }
        finally:
            if not receive_task.done():
                receive_task.cancel()
                try:
                    await receive_task
                except asyncio.CancelledError:
                    pass
            sender.close()
            receiver.close()


async def _measure_all(source: Path, seed: int) -> list[BaselineRow]:
    rows: list[BaselineRow] = []
    for loss_rate in _LOSS_RATES:
        rows.append(await _measure_case(source, loss_rate, seed))
    return rows


def run_baseline(
    output: str | Path = _DEFAULT_OUTPUT,
    size: int = _DEFAULT_SIZE,
    seed: int = _SEED,
) -> Path:
    """Run each seeded loss scenario and write its measured results to CSV."""
    if size < 0:
        raise ValueError("size must be non-negative")
    output_path = Path(output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="lossylink-week1-source-") as temp_dir:
        source = generate_testfile(Path(temp_dir) / "baseline.bin", size, seed=1)
        rows = asyncio.run(_measure_all(source, seed))

    fieldnames = list(BaselineRow.__annotations__)
    with output_path.open("w", newline="", encoding="utf-8") as result_file:
        writer = csv.DictWriter(result_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return output_path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=_DEFAULT_OUTPUT)
    parser.add_argument("--size", type=int, default=_DEFAULT_SIZE, help="file size in bytes")
    parser.add_argument("--seed", type=int, default=_SEED)
    args = parser.parse_args()
    output = run_baseline(args.out, args.size, args.seed)
    print(f"Wrote measured Week 1 results to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
