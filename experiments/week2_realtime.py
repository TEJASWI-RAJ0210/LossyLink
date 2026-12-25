"""Compare virtual and real-time UDP-proxy transfers on a small Week 2 subset."""

import argparse
import asyncio
import csv
import random
import tempfile
from pathlib import Path

from lossylink.emulator.link import LinkConfig
from lossylink.emulator.proxy import UdpProxy
from lossylink.helpers.sim import SimulationConfig, run_transfer
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import UdpEndpoint

FIELDS = (
    "arq",
    "loss_pct",
    "rtt_ms",
    "seed",
    "file_bytes",
    "virtual_MBps",
    "realtime_proxy_MBps",
    "relative_difference",
    "verified",
)


async def real_transfer(
    source: Path, destination: Path, cfg: LinkConfig, arq: str, seed: int
) -> float:
    sender = await UdpEndpoint.bind(("127.0.0.1", 0))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    proxy = await UdpProxy.bind(("127.0.0.1", 0), receiver.local_addr, cfg, cfg, seed)
    task = asyncio.create_task(receive_file(receiver, destination))
    try:
        stats = await send_file(source, sender, proxy.local_addr, arq=arq, rng=random.Random(seed))
        result = await task
        if not result.verified:
            raise RuntimeError("Real-time transfer failed verification")
        return stats.goodput_bytes_per_s / 1_000_000
    finally:
        if not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        proxy.close()
        sender.close()
        receiver.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("experiments/results/week2_realtime.csv"))
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    done: set[tuple[str, str, str]] = set()
    if args.out.exists():
        with args.out.open(newline="", encoding="utf-8") as handle:
            done = {(r["arq"], r["loss_pct"], r["seed"]) for r in csv.DictReader(handle)}
    fresh = not args.out.exists() or args.out.stat().st_size == 0
    count = 0
    with args.out.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        if fresh:
            writer.writeheader()
        for arq in ("saw", "gbn", "sr"):
            for loss in (0, 2, 5):
                for seed in (1, 2):
                    if (arq, str(loss), str(seed)) in done:
                        continue
                    if args.limit is not None and count >= args.limit:
                        return
                    cfg = LinkConfig(
                        delay_ms=25,
                        loss=loss / 100,
                        bandwidth_bps=20_000_000,
                        queue_bytes=64 * 1024,
                    )
                    size = 2 * 1024 * 1024
                    virtual = run_transfer(SimulationConfig(size, cfg, cfg, seed, arq))
                    with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
                        root = Path(temp)
                        source = root / "source.bin"
                        source.write_bytes(random.Random(seed).randbytes(size))
                        real = asyncio.run(real_transfer(source, root / "out", cfg, arq, seed))
                    v = virtual.goodput_bytes_per_s / 1_000_000
                    writer.writerow(
                        {
                            "arq": arq,
                            "loss_pct": loss,
                            "rtt_ms": 50,
                            "seed": seed,
                            "file_bytes": size,
                            "virtual_MBps": v,
                            "realtime_proxy_MBps": real,
                            "relative_difference": abs(real - v) / v,
                            "verified": True,
                        }
                    )
                    handle.flush()
                    count += 1
                    print(
                        f"{arq} loss={loss}% seed={seed}: virtual={v:.4f} real={real:.4f}",
                        flush=True,
                    )


if __name__ == "__main__":
    main()
