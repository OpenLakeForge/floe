"""Parquet reader: native column types, in bounded chunks."""

from collections.abc import Iterator
from pathlib import Path

import polars as pl

from floe.errors import FloeIoError
from floe.read.chunk import Chunk


def read_parquet(path: Path, chunk_rows: int = 1_000_000) -> Iterator[Chunk]:
    """Yield the file in chunks of at most `chunk_rows` rows; always at least one (maybe empty).

    Columns keep their native types (casting them is not done here).
    """
    try:
        lf = pl.scan_parquet(path)
        lf.collect_schema()  # reads the footer now, so a corrupt file fails at scan time
    except (pl.exceptions.PolarsError, OSError) as err:
        raise FloeIoError(f"failed to scan parquet at {path}: {err}", code="io_read_error") from err
    try:
        done = 0
        for df in lf.collect_batches(chunk_size=chunk_rows):
            yield Chunk(done, df)
            done += df.height
        if done == 0:
            yield Chunk(0, lf.head(0).collect())
    except (pl.exceptions.PolarsError, OSError) as err:
        raise FloeIoError(f"parquet read failed: {err}", code="io_read_error") from err
