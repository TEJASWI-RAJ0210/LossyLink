"""Measure a SHA-256-verified file transfer over real TCP sockets."""

import argparse
import csv
import hashlib
import socket
import struct
import sys
import tempfile
import time
from pathlib import Path
from typing import BinaryIO

_SIZE = struct.Struct("!Q")
_BUFFER = 1024 * 1024
_SOCKET_BUFFER = 4 * 1024 * 1024


def _configure(sock: socket.socket) -> None:
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, _SOCKET_BUFFER)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, _SOCKET_BUFFER)
    sock.settimeout(120)


def _read_exact(sock: socket.socket, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise EOFError("Connection closed before the message was complete")
        data.extend(part)
    return bytes(data)


def _hash_file(source: BinaryIO) -> bytes:
    digest = hashlib.sha256()
    while chunk := source.read(_BUFFER):
        digest.update(chunk)
    return digest.digest()


def receive_one(conn: socket.socket, output: Path) -> bool:
    """Receive one file, retaining it only when its digest matches."""
    size = _SIZE.unpack(_read_exact(conn, _SIZE.size))[0]
    expected = _read_exact(conn, 32)
    output.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    partial: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=output, suffix=".part", delete=False) as target:
            partial = Path(target.name)
            remaining = size
            while remaining:
                chunk = conn.recv(min(_BUFFER, remaining))
                if not chunk:
                    raise EOFError("Connection closed before the file was complete")
                target.write(chunk)
                digest.update(chunk)
                remaining -= len(chunk)
        verified = digest.digest() == expected
        if verified:
            partial.rename(partial.with_suffix(".bin"))
            partial = None
        conn.sendall(b"\x01" if verified else b"\x00")
        return verified
    finally:
        if partial is not None:
            partial.unlink(missing_ok=True)


def serve(host: str, port: int, output: Path, count: int) -> None:
    if count < 1:
        raise ValueError("count must be positive")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        _configure(listener)
        listener.settimeout(None)
        listener.bind((host, port))
        listener.listen(1)
        print(f"Listening on {host}:{listener.getsockname()[1]}", file=sys.stderr, flush=True)
        for _ in range(count):
            conn, _ = listener.accept()
            with conn:
                _configure(conn)
                if not receive_one(conn, output):
                    raise RuntimeError("Received file failed SHA-256 verification")


def send_file(source_path: Path, host: str, port: int) -> tuple[int, float, float, bool]:
    """Return bytes, elapsed seconds, decimal MB/s and verification status."""
    with source_path.open("rb") as source:
        size = source_path.stat().st_size
        digest = _hash_file(source)
        source.seek(0)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as conn:
            _configure(conn)
            started = time.perf_counter()
            conn.connect((host, port))
            conn.sendall(_SIZE.pack(size) + digest)
            while chunk := source.read(_BUFFER):
                conn.sendall(chunk)
            verified = _read_exact(conn, 1) == b"\x01"
            elapsed = time.perf_counter() - started
    return size, elapsed, size / elapsed / 1_000_000 if elapsed else 0.0, verified


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    server = commands.add_parser("server")
    server.add_argument("--host", default="127.0.0.1", help="bind address")
    server.add_argument("--port", type=int, default=9100)
    server.add_argument("--out", type=Path, required=True)
    server.add_argument("--count", type=int, default=1, help="number of transfers to accept")
    client = commands.add_parser("client")
    client.add_argument("file", type=Path)
    client.add_argument("--to", required=True, metavar="HOST:PORT")
    args = parser.parse_args()
    try:
        if args.command == "server":
            serve(args.host, args.port, args.out, args.count)
            return 0
        host, separator, port = args.to.rpartition(":")
        if not separator or not host or not 1 <= int(port) <= 65535:
            parser.error("--to must be HOST:PORT")
        result = send_file(args.file, host, int(port))
        csv.writer(sys.stdout, lineterminator="\n").writerow(result)
        return 0 if result[-1] else 1
    except (OSError, EOFError, ValueError, RuntimeError) as error:
        print(f"TCP baseline failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
