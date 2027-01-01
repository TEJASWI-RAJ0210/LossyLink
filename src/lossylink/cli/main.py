"""LossyLink command-line interface."""

import argparse
import asyncio
import sys
from collections.abc import Sequence
from pathlib import Path

from lossylink.arq.base import TransferStats
from lossylink.emulator.profiles import profile_names, profile_pair
from lossylink.emulator.proxy import UdpProxy, run_proxy
from lossylink.transfer.errors import TransferError
from lossylink.transfer.receiver import receive_file
from lossylink.transfer.sender import send_file
from lossylink.transport.udp import Address, UdpEndpoint


def main(argv: Sequence[str] | None = None) -> int:
    """Parse command-line arguments and run one send or receive operation."""
    parser = _make_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "emu":
            target = _parse_address(args.target, parser)
            return asyncio.run(
                _run_emulator(args.listen, target, args.profile, args.seed)
            )
        if args.command == "send":
            if args.cc == "reno" and args.arq != "sr":
                parser.error("--cc reno requires --arq sr")
            peer = _parse_address(args.to, parser)
            return asyncio.run(_run_send(args.file, peer, args.drop, args.seed, args.arq,
                                         args.window, args.trace, args.profile, args.cc, args.fec_k))
        return asyncio.run(_run_receive(args.port, args.out, args.drop, args.seed))
    except KeyboardInterrupt:
        message = "Proxy stopped." if args.command == "emu" else "Transfer interrupted."
        print(message, file=sys.stderr)
        return 130


def _make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="lossylink")
    commands = parser.add_subparsers(dest="command", required=True)

    receive = commands.add_parser("recv", help="receive one file")
    receive.add_argument("--port", type=_port_number, default=9000)
    receive.add_argument("--out", type=Path, required=True)
    receive.add_argument("--drop", type=_drop_rate, default=0.0)
    receive.add_argument("--seed", type=int)

    send = commands.add_parser("send", help="send one file")
    send.add_argument("file", type=Path)
    send.add_argument("--to", required=True, metavar="HOST:PORT")
    send.add_argument("--drop", type=_drop_rate, default=0.0)
    send.add_argument("--seed", type=int)
    send.add_argument("--arq", choices=("saw", "gbn", "sr"), default="saw")
    send.add_argument("--window", type=_window_size, default=None)
    send.add_argument("--fec-k", type=int, default=0, help="XOR block size for SR (0 disables)")
    send.add_argument("--cc", choices=("fixed", "reno"), default="fixed",
                      help="window controller; reno is Reno-like (UDP), for SR only")
    send.add_argument("--trace", type=Path, help="write a 50 ms transfer trace to CSV")
    send.add_argument("--profile", choices=profile_names(), help="apply a local impairment proxy")

    emulator = commands.add_parser("emu", help="run a real-time UDP impairment proxy")
    emulator.add_argument("--listen", type=_port_number, default=9001)
    emulator.add_argument("--target", required=True, metavar="HOST:PORT")
    emulator.add_argument("--profile", choices=profile_names(), default="hostel_wifi")
    emulator.add_argument("--seed", type=int, default=0)
    return parser


async def _run_send(
    file_path: Path,
    peer: Address,
    drop_rate: float,
    seed: int | None,
    arq: str,
    window: int | None = None,
    trace: Path | None = None,
    profile: str | None = None,
    cc: str = "fixed",
    fec_k: int = 0,
) -> int:
    endpoint: UdpEndpoint | None = None
    proxy: UdpProxy | None = None
    stats = TransferStats(trace_enabled=trace is not None)
    try:
        if profile is not None:
            fwd, rev = profile_pair(profile)
            proxy = await UdpProxy.bind(("0.0.0.0", 0), peer, fwd, rev, seed or 0)
            peer = ("127.0.0.1", proxy.local_addr[1])
        endpoint = await UdpEndpoint.bind(("0.0.0.0", 0), drop_rate=drop_rate, seed=seed)
        stats = await send_file(file_path, endpoint, peer, stats=stats, arq=arq,
                                window=window, cc=cc, fec_k=fec_k)
    except (OSError, TransferError) as error:
        _print_summary(file_path.name, _file_size(file_path), stats, False)
        print(f"Transfer failed: {error}", file=sys.stderr)
        return 1
    finally:
        if endpoint is not None:
            endpoint.close()
        if proxy is not None:
            proxy.close()
        if trace is not None:
            stats.write_trace(trace)
    _print_summary(file_path.name, _file_size(file_path), stats, True)
    return 0


async def _run_receive(
    port: int,
    output_dir: Path,
    drop_rate: float,
    seed: int | None,
) -> int:
    endpoint: UdpEndpoint | None = None
    stats = TransferStats()
    try:
        endpoint = await UdpEndpoint.bind(("0.0.0.0", port), drop_rate=drop_rate, seed=seed)
        result = await receive_file(endpoint, output_dir, stats=stats)
    except (OSError, TransferError) as error:
        print(f"Transfer failed: {error}", file=sys.stderr)
        return 1
    finally:
        if endpoint is not None:
            endpoint.close()

    _print_summary(result.filename, result.size, result.stats, result.verified)
    if result.path is not None:
        print(f"Saved to: {result.path}")
    return 0 if result.verified else 1


async def _run_emulator(
    listen_port: int,
    target: Address,
    profile: str,
    seed: int,
) -> int:
    try:
        cfg_fwd, cfg_rev = profile_pair(profile)
        await run_proxy(("0.0.0.0", listen_port), target, cfg_fwd, cfg_rev, seed)
    except OSError as error:
        print(f"Proxy failed: {error}", file=sys.stderr)
        return 1
    return 0


def _print_summary(filename: str, size: int, stats: TransferStats, verified: bool) -> None:
    print(f"File: {filename} ({size} bytes)")
    print(f"Time: {stats.elapsed:.3f} s")
    print(f"Goodput: {stats.goodput_bytes_per_s / 1_000_000:.3f} MB/s")
    print(f"Packets sent: {stats.packets_sent}")
    print(f"Retransmissions: {stats.retransmissions}")
    print("VERIFIED" if verified else "FAILED")


def _parse_address(value: str, parser: argparse.ArgumentParser) -> Address:
    host, separator, port_text = value.rpartition(":")
    if not separator or not host:
        parser.error("--to must use HOST:PORT format")
    try:
        port = _port_number(port_text)
    except argparse.ArgumentTypeError as error:
        parser.error(str(error))
    return host, port


def _port_number(value: str) -> int:
    try:
        port = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("port must be an integer") from error
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be between 1 and 65535")
    return port


def _drop_rate(value: str) -> float:
    try:
        drop_rate = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("drop rate must be a number") from error
    if not 0.0 <= drop_rate <= 1.0:
        raise argparse.ArgumentTypeError("drop rate must be between 0 and 1")
    return drop_rate


def _window_size(value: str) -> int:
    try:
        size = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("window must be an integer") from error
    if not 1 <= size <= 64:
        raise argparse.ArgumentTypeError("window must be between 1 and 64")
    return size


def _file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
