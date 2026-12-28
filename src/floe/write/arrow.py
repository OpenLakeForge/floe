"""The Arrow stream of one table commit, shared by the Iceberg and Delta sinks; it needs neither optional extra."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

from collections.abc import Iterator
from itertools import chain
from typing import Literal

import polars as pl
import pyarrow as pa

from floe.config.types import EntityConfig
from floe.errors import FloeRunError

# neither format has unsigned integers, and delta-rs narrows them to the signed type of the same width: a value above
# its range corrupts the table
_WIDER: dict[pl.DataType, pl.DataType] = {pl.UInt8(): pl.Int32(), pl.UInt16(): pl.Int32(), pl.UInt32(): pl.Int64()}


def record_batches(
    entity: EntityConfig, frames: Iterator[pl.DataFrame], names: list[str], table: Literal["Iceberg", "Delta"]
) -> pa.RecordBatchReader:
    """Output columns in schema order, from at least one frame; `nullable: false` columns are required.

    The first frame is read here, so an error in it comes before the table is created.
    """
    first = next(frames)

    def arrow(df: pl.DataFrame) -> pa.Table:
        types = df.schema  # built on each access, so not once per column
        return df.select(pl.col(n).cast(_WIDER.get(types[n], types[n])) for n in names).to_arrow()

    types = first.schema
    for n in names:  # no signed type holds its range
        if types[n] == pl.UInt64:
            raise FloeRunError(
                f"entity.name={entity.name} sink.accepted.format={table.lower()} cannot store the uint64 column {n}: {table} has no unsigned integers",
                code="run_not_supported",
            )
    fields = zip(arrow(first.head(0)).schema, entity.schema_.columns, strict=True)
    schema = pa.schema([f.with_nullable(c.nullable is not False) for f, c in fields])
    frames = chain([first], frames)  # `batches` must not keep `first` alive

    def batches() -> Iterator[pa.RecordBatch]:
        for df in frames:
            yield from arrow(df).cast(schema).to_batches()

    return pa.RecordBatchReader.from_batches(schema, batches())
