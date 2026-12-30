"""SCD1 and SCD2 merges into Iceberg: the batch is staged as Parquet, then DuckDB `MERGE INTO`.

SCD1: match on the merge key, update every non-key, non-ignored column, insert unmatched rows
with every column. The update is guarded by a null-safe change predicate, so rerunning a batch
writes nothing. SCD2: see `scd2_sql`.

A bucket-partitioned target gets one MERGE per bucket in one transaction, so one catalog commit:
a single MERGE runs out of memory there.
"""

# ponytail: DuckDB only as the Iceberg MERGE writer (merge-on-read, bounded memory); switch to Polars/PyIceberg and drop duckdb once upstream supports it.
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

import datetime as dt
import tempfile
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import BucketTransform

from floe.config.validate import SCD2_DEFAULTS
from floe.errors import FloeRunError
from floe.iceberg.catalog import DUCKDB_CATALOG, run_error
from floe.iceberg.write import IcebergWriteResult, added_data_files, write_result
from floe.state import backoff

# (is_current, valid_from, valid_to)
SCD2_COLUMNS = tuple(SCD2_DEFAULTS.values())
MERGE_ATTEMPTS = 5


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


@dataclass(frozen=True)
class MergeResult:
    write: IcebergWriteResult
    inserted_count: int
    # SCD1: matched rows that changed. SCD2: closed rows.
    updated_count: int
    closed_count: int | None = None
    unchanged_count: int | None = None


def scd1_sql(target: str, columns: Sequence[str], key: Sequence[str], ignore: Collection[str]) -> tuple[str, str]:
    """(count, merge) statements: the source is `read_parquet($1)`, aliased `s`; the target is `t`.

    The count returns (inserted, updated) as the merge will apply them. `MERGE ... RETURNING`
    can't be aggregated in SQL, and returning every row would not stay bounded.
    """
    update = [c for c in columns if c not in key and c not in ignore]
    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in key)
    changed = " OR ".join(f"t.{_q(c)} IS DISTINCT FROM s.{_q(c)}" for c in update)
    matched = ""
    if update:
        assign = ", ".join(f"{_q(c)} = s.{_q(c)}" for c in update)
        matched = f"WHEN MATCHED AND ({changed}) THEN UPDATE SET {assign} "
    # a matched target key is never NULL, since NULL = x never holds
    unmatched = f"t.{_q(key[0])} IS NULL"
    count = (
        f"SELECT count(*) FILTER ({unmatched}), "
        f"count(*) FILTER (NOT {unmatched} AND ({changed or 'false'})) "
        f"FROM read_parquet($1) s LEFT JOIN {target} t ON {on}"
    )
    merge = (
        f"MERGE INTO {target} t USING read_parquet($1) s ON {on} {matched}"
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(map(_q, columns))}) "
        f"VALUES ({', '.join(f's.{_q(c)}' for c in columns)})"
    )
    return count, merge


def scd2_sql(
    target: str,
    columns: Sequence[str],
    key: Sequence[str],
    compare: Sequence[str],
    system: Sequence[str],
    now: dt.datetime,
) -> tuple[str, str, str]:
    """(count, changed, merge), as `scd1_sql`; the count returns (inserted, closed, unchanged).

    Changed current rows are closed and new versions inserted in one MERGE: each changed row is in
    the source twice, once with its key (it matches the current version and closes it) and once with a NULL key (it never matches, so it is inserted).
    `changed` copies the changed rows of the files `$1` to `$2` first, each with its file, so the MERGE's
    source never reads the target the MERGE is writing. The MERGE takes one file `$1` and its rows of `$2`.
    """
    is_current, valid_from, valid_to = map(_q, system)
    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in key) + f" AND t.{is_current}"
    changed = " OR ".join(f"t.{_q(c)} IS DISTINCT FROM s.{_q(c)}" for c in compare)
    changed = f"({changed or 'false'})"
    # the join keeps only current target rows, whose flag is never NULL
    unmatched = f"t.{is_current} IS NULL"
    count = (
        f"SELECT count(*) FILTER ({unmatched} OR {changed}), "
        f"count(*) FILTER (NOT {unmatched} AND {changed}), "
        f"count(*) FILTER (NOT {unmatched} AND NOT {changed}) "
        f"FROM read_parquet($1) s LEFT JOIN {target} t ON {on}"
    )
    values = ", ".join(f"s.{_q(c)}" for c in columns)
    # the column for the staged file of a changed row and those for the merge key: longer than any column of the batch, so never one of them
    file = "_" * (max(map(len, columns)) + 1)
    keys = [f"{file}{i}" for i in range(len(key))]
    copy = (
        f"COPY (SELECT {values}, s.{file} FROM read_parquet($1, filename = '{file}') s "
        f"JOIN {target} t ON {on} WHERE {changed}) TO $2 (FORMAT parquet)"
    )
    source = (
        f"SELECT {', '.join(f's.{_q(k)} AS {m}' for k, m in zip(key, keys, strict=True))}, {values} "
        f"FROM read_parquet($1) s UNION ALL "
        f"SELECT {', '.join(f'NULL AS {m}' for m in keys)}, {values} "
        f"FROM read_parquet($2) s WHERE s.{file} = $1"
    )
    merge_on = " AND ".join(f"t.{_q(k)} = s.{m}" for k, m in zip(key, keys, strict=True))
    ts = f"TIMESTAMP '{now.isoformat(sep=' ')}'"
    insert = ", ".join([*map(_q, columns), is_current, valid_from, valid_to])
    merge = (
        f"MERGE INTO {target} t USING ({source}) s ON {merge_on} AND t.{is_current} "
        f"WHEN MATCHED AND {changed} THEN UPDATE SET {is_current} = false, {valid_to} = {ts} "
        f"WHEN NOT MATCHED THEN INSERT ({insert}) VALUES ({values}, true, {ts}, NULL)"
    )
    return count, copy, merge


def stage_batch(directory: Path, reader: pa.RecordBatchReader, spec: PartitionSpec, schema: Schema) -> list[str]:
    """The batch as one Parquet file, or one per bucket when `spec` has a bucket field."""
    bucket = next((f for f in spec.fields if isinstance(f.transform, BucketTransform)), None)
    writers: dict[object, pq.ParquetWriter] = {}

    def write(value: object, batch: pa.RecordBatch) -> None:
        if value not in writers:
            path = directory / f"batch-{len(writers)}.parquet"
            writers[value] = pq.ParquetWriter(path, reader.schema)
        writers[value].write_batch(batch)

    try:
        for batch in reader:
            if bucket is None:
                write(None, batch)
                continue
            column = schema.find_column_name(bucket.source_id)
            source_type = schema.find_type(bucket.source_id)
            buckets = bucket.transform.pyarrow_transform(source_type)(batch.column(column))
            for value in buckets.unique().to_pylist():
                mask = (
                    buckets.is_null() if value is None else pc.equal(buckets, value)  # pyright: ignore[reportAttributeAccessIssue] -- pyarrow.compute builds its functions at import
                )
                write(value, batch.filter(mask))
        if not writers:  # an empty batch still needs a file to read
            write(None, pa.RecordBatch.from_pylist([], reader.schema))
    finally:
        for writer in writers.values():
            writer.close()
    return [str(directory / f"batch-{i}.parquet") for i in range(len(writers))]


def run_merge(
    con: duckdb.DuckDBPyConnection,
    count: str,
    merge: str,
    files: list[str],
    changed: str | None = None,
) -> tuple[int, ...]:
    """The counts, then one MERGE per staged file, all in one transaction (one catalog commit).

    With `changed` (SCD2), the changed rows of all files are copied next to them before any MERGE: one join with the
    target, not one per file. The counts and the copy read the snapshot the MERGE commits against, so a rival's commit
    in between is a conflict.
    """
    con.begin()
    try:
        counts = con.execute(count, [files]).fetchone()
        assert counts is not None  # an aggregate always returns one row
        # nothing to insert, update or close: no MERGE, so no snapshot
        if counts[0] or counts[1]:
            copied: list[str] = []
            if changed is not None:
                copied = [f"{files[0]}.changed.parquet"]
                con.execute(changed, [files, *copied])
            for f in files:
                con.execute(merge, [f, *copied])
    except BaseException:
        con.rollback()
        raise
    con.commit()  # a failed commit has already ended the transaction: no rollback
    return counts


def _is_conflict(e: FloeRunError) -> bool:
    """The catalog's 409 on commit: DuckDB raises it from `commit()` and does not retry it."""
    return isinstance(e.__cause__, duckdb.TransactionException) and "Conflict_409" in str(e)


def _merge(
    con: duckdb.DuckDBPyConnection,
    table: Table,
    reader: pa.RecordBatchReader,
    statements: Callable[[], tuple[str, str, str | None]],
) -> tuple[IcebergWriteResult, tuple[int, ...]]:
    """`statements` gives (count, merge, changed); it runs per attempt, so SCD2 stamps each retry's own time.

    On a commit conflict the whole MERGE runs again on the fresh table: the counts and
    the changed rows are recomputed, so a key both writers inserted becomes an update.
    """
    with tempfile.TemporaryDirectory(prefix="floe-merge-") as staging:
        with run_error("iceberg merge staging failed"):
            files = stage_batch(Path(staging), reader, table.spec(), table.schema())
        for attempt in range(MERGE_ATTEMPTS):
            if attempt:
                backoff(attempt - 1)
                with run_error("rest catalog load_table failed"):
                    table.refresh()
            before = table.current_snapshot()
            try:
                with run_error("duckdb merge failed"):
                    count, merge, changed = statements()
                    counts = run_merge(con, count, merge, files, changed)
            except FloeRunError as e:
                if not _is_conflict(e):
                    raise
                continue
            break
        else:
            raise FloeRunError(
                f"duckdb merge failed: conflicted {MERGE_ATTEMPTS} times in a row", code="run_commit_failed"
            )
    with run_error("rest catalog load_table failed"):
        table.refresh()
        added = added_data_files(table, None if before is None else before.snapshot_id)
    return write_result(table, added), counts


def _target(table: Table) -> str:
    return ".".join(map(_q, (DUCKDB_CATALOG, *table.name())))


def merge_scd1(
    con: duckdb.DuckDBPyConnection,
    table: Table,
    reader: pa.RecordBatchReader,
    merge_key: Sequence[str],
    ignore_columns: Collection[str] = (),
) -> MergeResult:
    """`con` comes from `open_duckdb` on the table's catalog; the table already has the batch's columns."""
    count, merge = scd1_sql(_target(table), reader.schema.names, merge_key, ignore_columns)
    write, counts = _merge(con, table, reader, lambda: (count, merge, None))
    return MergeResult(write, counts[0], counts[1])


def merge_scd2(
    con: duckdb.DuckDBPyConnection,
    table: Table,
    reader: pa.RecordBatchReader,
    merge_key: Sequence[str],
    compare_columns: Sequence[str] | None = None,
    ignore_columns: Collection[str] = (),
    system_columns: Sequence[str] = SCD2_COLUMNS,
) -> MergeResult:
    """As `merge_scd1`; the table also has the system columns (is_current, valid_from, valid_to).

    Compare columns default to every non-key, non-ignored batch column.
    """
    columns = reader.schema.names
    if compare_columns is None:
        compare_columns = [c for c in columns if c not in merge_key and c not in ignore_columns]

    def statements() -> tuple[str, str, str | None]:
        # both versions are stamped with the UTC time of the merge, as a naive timestamp
        now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
        count, changed, merge = scd2_sql(_target(table), columns, merge_key, compare_columns, system_columns, now)
        return count, merge, changed

    write, (inserted, closed, unchanged) = _merge(con, table, reader, statements)
    return MergeResult(write, inserted, closed, closed, unchanged)
