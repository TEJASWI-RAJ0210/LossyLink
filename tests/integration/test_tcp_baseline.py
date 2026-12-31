"""Verify the TCP baseline CLI on loopback."""

import csv
import io
import random
import subprocess
import sys
from pathlib import Path


def test_tcp_baseline_cli_verifies_file(tmp_path: Path) -> None:
    script = Path("experiments/baselines/tcp_real.py")
    source = tmp_path / "source.bin"
    content = random.Random(3).randbytes(1024 * 1024 + 17)
    source.write_bytes(content)
    output = tmp_path / "received"
    with subprocess.Popen(
        [sys.executable, str(script), "server", "--port", "0", "--out", str(output)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    ) as server:
        try:
            assert server.stderr is not None
            ready = server.stderr.readline().strip()
            assert ready.startswith("Listening on 127.0.0.1:")
            port = int(ready.rsplit(":", 1)[1])
            client = subprocess.run(
                [sys.executable, str(script), "client", str(source), "--to", f"127.0.0.1:{port}"],
                capture_output=True, text=True, timeout=30, check=True,
            )
            assert server.wait(timeout=30) == 0
            row = next(csv.reader(io.StringIO(client.stdout)))
            assert int(row[0]) == len(content)
            assert float(row[1]) > 0
            assert float(row[2]) > 0
            assert row[3] == "True"
            assert next(output.glob("*.bin")).read_bytes() == content
        finally:
            if server.poll() is None:
                server.kill()
                server.wait(timeout=10)
