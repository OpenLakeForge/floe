"""What every reader yields."""

from typing import NamedTuple

import polars as pl


class Chunk(NamedTuple):
    """`offset` is the whole-file index of the chunk's first row (add it to the row index).

    `ragged` (CSV only) marks rows with more fields than the header: their values are
    truncated and the caller rejects just those rows with `RAGGED_MESSAGE`.
    """

    offset: int
    df: pl.DataFrame
    ragged: pl.Series | None = None
