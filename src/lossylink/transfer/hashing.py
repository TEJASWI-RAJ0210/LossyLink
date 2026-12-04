"""Streaming file-integrity helpers."""

import hashlib
from pathlib import Path


def sha256_file(path: str | Path, read_size: int = 1024 * 1024) -> str:
    """Return the lowercase SHA-256 hex digest of a file without loading it all."""
    if read_size <= 0:
        raise ValueError("read_size must be positive")
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        while block := source.read(read_size):
            digest.update(block)
    return digest.hexdigest()
