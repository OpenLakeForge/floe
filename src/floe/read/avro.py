"""Avro reader: native column types, in chunks."""

from collections.abc import Iterator
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from typing import BinaryIO

import polars as pl

from floe.errors import FloeIoError


@dataclass(frozen=True)
class AvroChunk:
    """`offset` is the whole-file index of the chunk's first row."""

    offset: int
    df: pl.DataFrame


def read_avro(path: Path, chunk_rows: int = 1_000_000) -> Iterator[AvroChunk]:
    """Yield the file in chunks of at most `chunk_rows` rows; always at least one (maybe empty).

    Columns keep their native types (casting them is not done here).
    """
    # ponytail: Polars has no streaming Avro scan, so data blocks are grouped up to chunk_rows
    # and each group is decoded behind the file header: memory follows chunk_rows plus one block,
    # not the file. A file written as one huge block is still read whole; a streaming Avro
    # reader in Polars would lift that.
    try:
        with path.open("rb") as f:
            offset, df = 0, pl.DataFrame()
            for df in _decoded_groups(f, chunk_rows):
                for start in range(0, df.height, chunk_rows):
                    yield AvroChunk(offset + start, df.slice(start, chunk_rows))
                offset += df.height
            if offset == 0:
                yield AvroChunk(0, df)
    except (pl.exceptions.PolarsError, OSError, ValueError) as err:
        raise FloeIoError(f"avro read failed: {err}", code="io_read_error") from err


def _decoded_groups(f: BinaryIO, chunk_rows: int) -> Iterator[pl.DataFrame]:
    """Decode the data blocks in groups of up to `chunk_rows` rows (one block may exceed it)."""
    header = _header(f)
    group_start = data_start = f.tell()
    rows = 0
    while f.read(1):
        block_start = f.seek(-1, 1)
        count, size = _long(f), _long(f)
        if count < 0 or size < 0:
            raise ValueError("negative Avro block count or size")
        if size > _left(f):
            raise ValueError("truncated Avro file")
        f.seek(size, 1)
        if _bytes(f, 16) != header[-16:]:
            raise ValueError("Avro sync marker mismatch")
        if rows and rows + count > chunk_rows:
            block_end = f.tell()
            group = _group(f, header, group_start, block_start)
            f.seek(block_end)
            group_start, rows = block_start, 0
            yield pl.read_avro(group)
        rows += count
    if (
        group_start == data_start
    ):  # one group: Polars reads the file itself, no copy of its bytes
        f.seek(0)
        yield pl.read_avro(f)
    else:
        yield pl.read_avro(_group(f, header, group_start, f.tell()))


def _group(f: BinaryIO, header: bytes, start: int, end: int) -> BytesIO:
    """The header and the file's bytes `start:end`, read in pieces so they are copied only once."""
    group = BytesIO()
    group.write(header)
    f.seek(start)
    while (left := end - f.tell()) > 0:
        group.write(_bytes(f, min(left, 1 << 24)))
    group.seek(0)
    return group


def _header(f: BinaryIO) -> bytes:
    """The Object Container header: magic, metadata map and sync marker, as raw bytes."""
    if f.read(4) != b"Obj\x01":
        raise ValueError("not an Avro object container file")
    while count := _long(f):
        if count < 0:
            _long(f)  # a negative count is followed by the block's byte size
        for _ in range(abs(count) * 2):
            _bytes(f, _long(f))
    _bytes(f, 16)
    end = f.tell()
    f.seek(0)
    return f.read(end)


def _long(f: BinaryIO) -> int:
    """One zig-zag varint long."""
    shift = n = 0
    while True:
        (byte,) = _bytes(f, 1)
        n |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return (n >> 1) ^ -(n & 1)


def _left(f: BinaryIO) -> int:
    """Bytes from the current position to the end of the file."""
    here = f.tell()
    end = f.seek(0, 2)
    f.seek(here)
    return end - here


def _bytes(f: BinaryIO, size: int) -> bytes:
    # a corrupt length must not size the read: past 64 KiB it is checked against the file first
    data = f.read(size) if 0 <= size and (size < 1 << 16 or size <= _left(f)) else b""
    if len(data) != size:
        raise ValueError("truncated Avro file")
    return data
