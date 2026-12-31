"""Unique keys already in a Delta table, for append."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportMissingTypeStubs=false
# ^ deltalake ships no type stubs

from collections.abc import Mapping, Sequence
from pathlib import Path

import polars as pl
from deltalake import DeltaTable
from deltalake.exceptions import DeltaError

from floe.delta.write import without_token
from floe.errors import FloeRunError


def cache_table_keys(
    table: DeltaTable,
    keys: Sequence[Sequence[str]],
    stored: Mapping[str, str],
    path: Path,
) -> bool:
    """Write the key columns of `table` to `path` in one streamed scan; `stored` maps runtime to table names.

    `DeltaTable.scan` reads column-mapped tables and deletion vectors, which `pl.scan_delta` and the pyarrow dataset
    cannot (delta-sink.md Q5). A key with a column the table lacks is left out, as in the Iceberg seed.
    False when no key is left, and nothing is written.
    """
    present = {f.name for f in table.schema().fields}
    names = {n for k in keys if present.issuperset(ns := [stored.get(c, c) for c in k]) for n in ns}
    if not names:
        return False
    try:
        pl.scan_arrow_c_stream(table.scan(columns=sorted(names))).sink_parquet(path)
    except (DeltaError, OSError, pl.exceptions.PolarsError) as err:
        raise FloeRunError(f"delta unique seed scan failed: {without_token(err)}", code="run_catalog_error") from err
    return True
