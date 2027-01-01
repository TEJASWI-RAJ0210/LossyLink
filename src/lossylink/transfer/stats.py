"""Transfer counters and optional time-series samples."""

import asyncio
import csv
from dataclasses import asdict, dataclass, field
from pathlib import Path

from lossylink.transport.clock import Clock


@dataclass(frozen=True, slots=True)
class TraceSample:
    t: float
    chunks_acked: int
    in_flight: int
    window: int
    rto: float
    srtt: float | None


@dataclass(slots=True)
class TransferStats:
    """Counters for one transfer. Wire sizes include protocol headers and CRC."""

    bytes_sent: int = 0
    packets_sent: int = 0
    retransmissions: int = 0
    acks_received: int = 0
    recovered_by_fec: int = 0
    duplicates: int = 0
    out_of_order: int = 0
    elapsed: float = 0.0
    goodput_bytes_per_s: float = 0.0
    unique_chunks: int = 0
    data_packets_sent: int = 0
    repair_packets: int = 0
    wire_bytes_fwd: int = 0
    wire_bytes_rev: int = 0
    rto_samples: list[float] = field(default_factory=list)
    srtt_samples: list[float] = field(default_factory=list)
    completed: bool = False
    verified: bool = False
    trace_enabled: bool = False
    trace: list[TraceSample] = field(default_factory=list)
    chunks_acked: int = 0
    in_flight: int = 0
    window: int = 1
    rto: float = 0.5
    srtt: float | None = None
    _started_at: float | None = field(default=None, repr=False)

    @property
    def retransmission_ratio(self) -> float:
        return self.retransmissions / self.unique_chunks if self.unique_chunks else 0.0

    @property
    def overhead_ratio(self) -> float:
        return (
            (self.wire_bytes_fwd + self.wire_bytes_rev) / self.bytes_sent
            if self.bytes_sent
            else 0.0
        )

    def start(self, clock: Clock) -> None:
        self._started_at = clock.now()

    def finish(self, clock: Clock) -> None:
        if self._started_at is None:
            return
        self.elapsed = max(0.0, clock.now() - self._started_at)
        self.goodput_bytes_per_s = self.bytes_sent / self.elapsed if self.elapsed else 0.0
        self._started_at = None

    def timing(
        self,
        rto: float,
        srtt: float | None,
        window: int,
        acked: int,
        flight: int,
        *,
        sample: bool = False,
    ) -> None:
        self.rto, self.srtt, self.window = rto, srtt, window
        self.chunks_acked, self.in_flight = acked, flight
        if sample and srtt is not None:
            self.rto_samples.append(rto)
            self.srtt_samples.append(srtt)

    async def sample_trace(self, clock: Clock) -> None:
        """Sample state on a 50 ms schedule until the transfer finishes."""
        if self._started_at is None:
            return
        start = self._started_at
        tick = 0
        while True:
            t = tick * 0.05
            await asyncio.sleep(max(0.0, start + t - clock.now()))
            self.trace.append(
                TraceSample(t, self.chunks_acked, self.in_flight, self.window, self.rto, self.srtt)
            )
            tick += 1

    def write_trace(self, path: Path) -> None:
        with path.open("w", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=list(TraceSample.__dataclass_fields__))
            writer.writeheader()
            writer.writerows(asdict(sample) for sample in self.trace)
