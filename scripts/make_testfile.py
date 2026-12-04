"""Generate deterministic binary files for local transfer experiments."""

import argparse
import random
import re
from collections.abc import Sequence
from pathlib import Path

_SIZE_PATTERN = re.compile(r"(\d+)\s*([A-Za-z]*)\Z")
_SIZE_MULTIPLIERS = {
    "": 1,
    "B": 1,
    "K": 1024,
    "KB": 1024,
    "KIB": 1024,
    "M": 1024**2,
    "MB": 1024**2,
    "MIB": 1024**2,
    "G": 1024**3,
    "GB": 1024**3,
    "GIB": 1024**3,
}
_WRITE_CHUNK_SIZE = 1024 * 1024


def parse_size(value: str) -> int:
    """Parse a byte count such as ``1024``, ``10MB``, or ``2 GiB``."""
    match = _SIZE_PATTERN.fullmatch(value.strip().replace(" ", ""))
    if match is None:
        raise argparse.ArgumentTypeError("size must be a number with optional B, KB, MB, or GB")
    number, unit = match.groups()
    multiplier = _SIZE_MULTIPLIERS.get(unit.upper())
    if multiplier is None:
        raise argparse.ArgumentTypeError(f"unsupported size unit: {unit}")
    return int(number) * multiplier


def generate_testfile(output: str | Path, size: int, seed: int) -> Path:
    """Write exactly ``size`` deterministic pseudorandom bytes to ``output``."""
    if size < 0:
        raise ValueError("size must be non-negative")
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    remaining = size
    with path.open("wb") as destination:
        while remaining:
            block_size = min(remaining, _WRITE_CHUNK_SIZE)
            destination.write(rng.randbytes(block_size))
            remaining -= block_size
    return path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=parse_size, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    output = generate_testfile(args.out, args.size, args.seed)
    print(f"Wrote {args.size} bytes to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
