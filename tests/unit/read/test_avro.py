"""Avro reader: native types from the conformance input, projection, chunking and read errors."""

from datetime import date
from pathlib import Path
from typing import Literal

import polars as pl
import pytest

from floe.errors import FloeIoError
from floe.read.avro import read_avro

Codec = Literal["uncompressed", "deflate", "snappy"]
INPUT = Path(__file__).parents[3] / "conformance/avro_read/in/avro_read.avro"


def test_conformance_input_keeps_native_types() -> None:
    (chunk,) = read_avro(INPUT)
    assert chunk.offset == 0
    assert chunk.df.schema == {
        "id": pl.String,
        "qty": pl.Int64,
        "price": pl.Float64,
        "active": pl.Boolean,
        "note": pl.String,
    }
    assert chunk.df.rows() == [
        ("r0", 1, 1.5, True, "plain"),
        ("r1", 2, 2.0, False, None),
        ("r2", None, None, None, "x"),
    ]


def test_date_and_nested_columns_stay_native(tmp_path: Path) -> None:
    path = tmp_path / "typed.avro"
    pl.DataFrame({"day": [date(2024, 2, 29)], "tags": [["a", "b"]]}).write_avro(path)
    (chunk,) = read_avro(path)
    assert chunk.df.rows() == [(date(2024, 2, 29), ["a", "b"])]


def test_chunks_carry_whole_file_offsets() -> None:
    chunks = list(read_avro(INPUT, chunk_rows=2))
    assert [(c.offset, c.df.height) for c in chunks] == [(0, 2), (2, 1)]


def test_not_avro_is_an_io_error(tmp_path: Path) -> None:
    bad = tmp_path / "bad.avro"
    bad.write_bytes(b"not avro")
    with pytest.raises(FloeIoError, match="avro read failed"):
        list(read_avro(bad))


def _blocks(path: Path, compression: Codec = "uncompressed") -> pl.DataFrame:
    """Four Avro data blocks of three rows each (Polars writes one block per frame chunk)."""
    df = pl.DataFrame({"id": range(12), "name": [f"n{i}" for i in range(12)]})
    pl.concat([df.slice(o, 3) for o in range(0, 12, 3)], rechunk=False).write_avro(path, compression=compression)  # fmt: skip
    return df


@pytest.mark.parametrize("compression", ["uncompressed", "deflate", "snappy"])
def test_chunks_group_whole_blocks_with_whole_file_offsets(tmp_path: Path, compression: Codec) -> None:  # fmt: skip
    df = _blocks(tmp_path / "blocks.avro", compression)
    chunks = list(read_avro(tmp_path / "blocks.avro", chunk_rows=7))
    assert [(c.offset, c.df.height) for c in chunks] == [(0, 6), (6, 6)]
    assert pl.concat([c.df for c in chunks]).equals(df)


def test_a_block_larger_than_chunk_rows_is_sliced(tmp_path: Path) -> None:
    df = _blocks(tmp_path / "blocks.avro")
    chunks = list(read_avro(tmp_path / "blocks.avro", chunk_rows=2))
    assert [(c.offset, c.df.height) for c in chunks] == [(o + s, h) for o in range(0, 12, 3) for s, h in [(0, 2), (2, 1)]]  # fmt: skip
    assert pl.concat([c.df for c in chunks]).equals(df)


def test_zero_rows_yield_one_empty_chunk_with_the_schema(tmp_path: Path) -> None:
    path = tmp_path / "empty.avro"
    pl.DataFrame({"id": pl.Series([], dtype=pl.Int64)}).write_avro(path)
    (chunk,) = read_avro(path)
    assert (chunk.offset, chunk.df.height, chunk.df.schema) == (0, 0, {"id": pl.Int64})


def test_first_chunk_comes_before_a_later_block_is_read(tmp_path: Path) -> None:
    path = tmp_path / "blocks.avro"
    _blocks(path)
    path.write_bytes(path.read_bytes()[:-1])
    chunks = read_avro(path, chunk_rows=3)
    assert next(chunks).df["id"].to_list() == [0, 1, 2]
    with pytest.raises(
        FloeIoError, match="avro read failed: truncated Avro file"
    ) as err:
        list(chunks)
    assert err.value.code == "io_read_error"


def test_a_wrong_sync_marker_is_an_io_error(tmp_path: Path) -> None:
    path = tmp_path / "blocks.avro"
    _blocks(path)
    data = bytearray(path.read_bytes())
    data[-1] ^= 0xFF
    path.write_bytes(bytes(data))
    with pytest.raises(
        FloeIoError, match="avro read failed: Avro sync marker mismatch"
    ):
        list(read_avro(path))


HUGE = b"\xff" * 8 + b"\x01"  # zig-zag varint tail of 2**63 - 1 after a 0xfe byte


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(b"Obj\x01\x02\xfe" + HUGE, id="metadata key of 2**63 - 1 bytes"),
        pytest.param(
            b"Obj\x01\x00" + b"\x00" * 16 + b"\x02\xfe" + HUGE,
            id="block of 2**63 - 1 bytes",
        ),
    ],
)
def test_a_huge_corrupt_length_is_an_io_error(tmp_path: Path, data: bytes) -> None:
    path = tmp_path / "corrupt.avro"
    path.write_bytes(data)
    with pytest.raises(FloeIoError) as err:
        list(read_avro(path))
    assert err.value.code == "io_read_error"
