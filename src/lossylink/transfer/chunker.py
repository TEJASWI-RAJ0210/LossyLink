"""Fixed-size file chunking for the initial Stop-and-Wait transfer."""

from collections.abc import Iterator
from pathlib import Path
from typing import BinaryIO

from lossylink.config import MAX_PAYLOAD


def iter_chunks(source: BinaryIO, chunk_size: int = MAX_PAYLOAD) -> Iterator[bytes]:
    """Yield a binary stream in bounded chunks; empty streams yield no chunks."""
    if chunk_size <= 0 or chunk_size > MAX_PAYLOAD:
        raise ValueError(f"chunk_size must be between 1 and {MAX_PAYLOAD}")
    while chunk := source.read(chunk_size):
        yield chunk


def iter_file_chunks(path: str | Path, chunk_size: int = MAX_PAYLOAD) -> Iterator[bytes]:
    """Yield file contents in bounded chunks; an empty file yields no chunks."""
    with Path(path).open("rb") as source:
        yield from iter_chunks(source, chunk_size)
