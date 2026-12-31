"""Overwrite and append of an Arrow stream to a Delta table in one `write_deltalake` call, one commit."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow and deltalake ship no usable type stubs

import re
from contextlib import suppress
from pathlib import PurePosixPath

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError, DeltaError, TableNotFoundError

from floe.delta.guard import committed, stamp
from floe.errors import FloeRunError
from floe.write.outputs import AcceptedWrite

_SMALL_FILE_BYTES = 16 * 1024 * 1024
# what delta-rs says when a table needs a feature it cannot write (`Unsupported table features required: [...]`)
_UNSUPPORTED = ("Unsupported table features", "is not supported", "catalog-managed")
_PARTITIONING = "Specified table partitioning does not match table partitioning"


def _plain(kind: pa.DataType) -> pa.DataType:
    """The form Delta stores: `string` for Polars' `large_string`, microseconds for a timestamp (Floe casts to `ms`); a zone stays, so naive vs zoned is still a change."""
    if pa.types.is_large_string(kind):
        return pa.string()
    return pa.timestamp("us", kind.tz) if pa.types.is_timestamp(kind) else kind


def _files(table: DeltaTable) -> dict[str, int]:
    actions = pa.table(table.get_add_actions(flatten=True))
    return dict(zip(actions["path"].to_pylist(), actions["size_bytes"].to_pylist(), strict=True))


def _refuse_drift(who: str, table: DeltaTable, schema: pa.Schema) -> None:
    """delta-rs casts a column to the table's type silently (`"3"` into an int64 column), so the columns must match first."""
    have = {f.name: _plain(f.type) for f in pa.schema(table.schema().to_arrow())}
    want = {f.name: _plain(f.type) for f in schema}
    if have.keys() != want.keys():
        missing, extra = sorted(have.keys() - want.keys()), sorted(want.keys() - have.keys())
        raise FloeRunError(
            f"{who} delta schema evolution failed: columns differ from the table (missing: {', '.join(missing) or 'none'}; new: {', '.join(extra) or 'none'})",
            code="run_schema_evolution",
        )
    for name, kind in want.items():
        if have[name] != kind:
            raise FloeRunError(
                f"{who} delta schema evolution failed: column {name} is {have[name]} in the table, {kind} in the batch",
                code="run_schema_evolution",
            )


def without_token(err: Exception) -> str:
    """The message of `err`, cut in `err` too: after its `<Message>` S3 can repeat the session token, and delta-rs quotes the answer."""
    text = re.sub(r"(</Message>).*?(</Error>)", r"\1\2", str(err), flags=re.DOTALL)
    if text != str(err):
        err.args = (text,)
    return text


def named(who: str, uri: str, err: DeltaError | OSError) -> FloeRunError:
    text = without_token(err)
    if any(s in text for s in _UNSUPPORTED):
        return FloeRunError(
            f"{who} cannot write the delta table at {uri}: it uses a table feature delta-rs cannot write ({text}); disable the feature or write another table",
            code="run_not_supported",
        )
    if _PARTITIONING in text:
        return FloeRunError(
            f"{who} sink.accepted.partition_by does not match the partitioning of the delta table at {uri} ({text.removeprefix('Generic error: ')}); the partition columns of an existing table cannot change",
            code="run_schema_evolution",
        )
    return FloeRunError(f"{who} delta write failed: {text}", code="run_commit_failed")


def write_table(
    who: str,
    uri: str,
    options: dict[str, str],
    reader: pa.RecordBatchReader,
    mode: str,
    run_id: str,
    input_hash: str | None,
    table: DeltaTable | None = None,
    partition_by: list[str] | None = None,
    claimed_ms: int | None = None,
) -> tuple[AcceptedWrite, int, bool]:
    """Write `reader` as one commit; returns the files it added, the version of that commit and whether a rival had committed this batch.

    Overwrite removes every live file in the same commit. A table Floe creates keeps delta-rs's minimal protocol; an
    existing table is never altered. The commit carries `run_id` and, with an `input_hash`, the retry guard's `txn`.
    `table` is the snapshot the guard checked: the write is based on it, so a rival's commit of the same `txn` after
    that raises `CommitFailedError`. A `txn` already in that snapshot is this batch's own earlier commit (a
    reload after `floe state reset`) and appends again; one that is new after it is a rival's: nothing is written.

    ponytail: `write_deltalake` is not memory-bounded: peak memory is about twice the entity's compressed size
    (measured in context/decisions/delta-sink.md). Upgrade path: chunked data files plus `DeltaTable.create_write_transaction`.
    """
    try:
        if table is None:
            with suppress(TableNotFoundError):
                table = DeltaTable(uri, storage_options=options)
        if table is not None:
            _refuse_drift(who, table, reader.schema)
        before = _files(table) if table is not None else {}
        base = table.version() if table is not None else -1
        seen = table is not None and input_hash is not None and committed(table, input_hash)
        try:
            write_deltalake(
                uri if table is None else table,
                reader,
                mode="overwrite" if mode == "overwrite" else "append",
                storage_options=options,
                partition_by=partition_by,
                commit_properties=stamp(run_id, input_hash, claimed_ms),
            )
        except CommitFailedError as err:
            current = DeltaTable(uri, storage_options=options)
            if seen is not False or input_hash is None or not committed(current, input_hash):
                raise named(who, uri, err) from err
            return AcceptedWrite(0, [], 0, 0.0, 0), current.version(), True
        after = DeltaTable(uri, storage_options=options)
        added = {p: s for p, s in _files(after).items() if p not in before}
        # the commit's own version: the newest commit since `base` that carries this run's id; no commit (nothing to write) leaves the current version
        version = next(
            (h["version"] for h in after.history(limit=after.version() - base) if h.get("floe.run_id") == run_id),
            after.version(),
        )
    except (DeltaError, OSError) as err:
        raise named(who, uri, err) from err
    names = [PurePosixPath(p).name for p in added]
    return AcceptedWrite.of(names, list(added.values()), _SMALL_FILE_BYTES), version, False
