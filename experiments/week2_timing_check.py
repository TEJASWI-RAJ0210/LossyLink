"""Measure real send-burst duration to investigate virtual/proxy differences."""

import asyncio
import csv
import random
import tempfile
from pathlib import Path

from lossylink.emulator.link import LinkConfig
from lossylink.emulator.proxy import UdpProxy
from lossylink.helpers.sim import SimulationConfig, run_transfer
from lossylink.protocol.packet import PacketType, decode
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.base import Addr
from lossylink.transport.udp import UdpEndpoint


class _TimedSender:
    def __init__(self, endpoint: UdpEndpoint) -> None:
        self.endpoint = endpoint
        self.first_burst: list[float] = []

    @property
    def local_addr(self) -> Addr:
        return self.endpoint.local_addr

    async def send(self, data: bytes, addr: Addr) -> None:
        packet = decode(data)
        if packet.type == PacketType.DATA and packet.seq < 64 and len(self.first_burst) < 64:
            self.first_burst.append(asyncio.get_running_loop().time())
        await self.endpoint.send(data, addr)

    async def recv(self, timeout: float | None = None) -> tuple[bytes, Addr] | None:
        return await self.endpoint.recv(timeout)

    def close(self) -> None:
        self.endpoint.close()


async def measure(
    source: Path, out: Path, cfg: LinkConfig, arq: str
) -> tuple[float, float, int, float]:
    sender = _TimedSender(await UdpEndpoint.bind(("127.0.0.1", 0)))
    receiver = await UdpEndpoint.bind(("127.0.0.1", 0))
    proxy = await UdpProxy.bind(("127.0.0.1", 0), receiver.local_addr, cfg, cfg, 1)
    task = asyncio.create_task(receive_file(receiver, out))
    try:
        stats = await send_file(source, sender, proxy.local_addr, arq=arq, rng=random.Random(1))
        assert (await task).verified
        span = (sender.first_burst[-1] - sender.first_burst[0]) * 1000
        srtt = 1000 * sum(stats.srtt_samples) / len(stats.srtt_samples)
        return stats.goodput_bytes_per_s / 1e6, span, proxy.packets_dropped, srtt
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
    rows: list[dict[str, object]] = []
    for arq in ("saw", "gbn", "sr"):
        for loss in (0, 5):
            cfg = LinkConfig(
                delay_ms=25, loss=loss / 100, bandwidth_bps=20_000_000, queue_bytes=64 * 1024
            )
            size = 256 * 1024
            virtual = run_transfer(SimulationConfig(size, cfg, cfg, 1, arq))
            with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
                root = Path(temp)
                source = root / "source.bin"
                source.write_bytes(random.Random(1).randbytes(size))
                real, span, drops, srtt = asyncio.run(measure(source, root / "out", cfg, arq))
            rows.append(
                {
                    "arq": arq,
                    "loss_pct": loss,
                    "virtual_MBps": virtual.goodput_bytes_per_s / 1e6,
                    "realtime_proxy_MBps": real,
                    "first_64_send_span_ms": span if arq != "saw" else "",
                    "virtual_srtt_mean_ms": 1000
                    * sum(virtual.srtt_samples)
                    / len(virtual.srtt_samples),
                    "realtime_srtt_mean_ms": srtt,
                    "proxy_drops": drops,
                }
            )
    with Path("experiments/results/week2_timing_check.csv").open(
        "w", newline="", encoding="utf-8"
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
