"""Tests for fixed-size file chunking and streamed hashing."""

import hashlib

import pytest

from lossylink.transfer.chunker import iter_file_chunks
from lossylink.transfer.hashing import sha256_file


@pytest.mark.parametrize(
    ("content", "expected_sizes"),
    [
        (b"", []),
        (b"a", [1]),
        (b"a" * 1024, [1024]),
        (b"a" * 1025, [1024, 1]),
    ],
)
def test_file_chunks_respect_chunk_boundaries(
    tmp_path, content: bytes, expected_sizes: list[int]
) -> None:
    path = tmp_path / "chunk-source.bin"
    path.write_bytes(content)
    chunks = list(iter_file_chunks(path))
    assert [len(chunk) for chunk in chunks] == expected_sizes
    assert b"".join(chunks) == content


def test_sha256_file_streams_to_the_expected_digest(tmp_path) -> None:
    content = b"LossyLink" * 2000
    path = tmp_path / "hash-source.bin"
    path.write_bytes(content)
    assert sha256_file(path) == hashlib.sha256(content).hexdigest()


def test_chunk_size_must_fit_in_one_packet(tmp_path) -> None:
    path = tmp_path / "source.bin"
    path.write_bytes(b"data")
    with pytest.raises(ValueError):
        list(iter_file_chunks(path, 1025))
