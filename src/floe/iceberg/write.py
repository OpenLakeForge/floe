"""Overwrite and append of an Arrow stream in one catalog commit, one snapshot (the `single` path)."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

import itertools
import sys
import time
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import PurePosixPath
from typing import Literal

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.io import FileIO
from pyiceberg.io.pyarrow import (
    _check_pyarrow_schema_compatible,  # pyright: ignore[reportPrivateUsage] -- same check `Transaction.append` makes
    _dataframe_to_data_files,  # pyright: ignore[reportPrivateUsage] -- feeds one snapshot producer from many chunks
)
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    ManifestEntryStatus,
    ManifestFile,
)
from pyiceberg.table import Table, TableProperties
from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.snapshots import Operation, ancestors_of
from pyiceberg.table.update.snapshot import (
    _OverwriteFiles,  # pyright: ignore[reportPrivateUsage] -- PyIceberg 0.12 has no public hook on the manifest list
)

from floe.errors import FloeRunError
from floe.iceberg.catalog import run_error
from floe.state import backoff
from floe.write.outputs import AcceptedWrite

WriteMode = Literal["overwrite", "append"]

RUN_ID = "floe.run_id"
INPUT_HASH = "floe.input_hash"

# `metrics::DEFAULT_SMALL_FILE_THRESHOLD_BYTES`
SMALL_FILE_THRESHOLD_BYTES = 16 * 1024 * 1024
CHUNK_ROWS = 1_000_000
COMMIT_ATTEMPTS = 5
MISSING_BUCKET_WAIT_CAP_S = 300  # total sleep one chunk's upload rides out a fresh bucket answering NoSuchBucket
_MISSING_BUCKET_MAX_WAIT_S = 30


@dataclass(frozen=True)
class IcebergWriteResult:
    files: AcceptedWrite
    snapshot_id: int | None
    metadata_version: int | None
    already_committed: bool = False  # a conflict showed another run committed this batch


class _LiveOverwrite(_OverwriteFiles):
    """PyIceberg 0.12 keeps the all-DELETED manifest of every earlier overwrite in the manifest list, one more per
    overwrite, so the scan and the commit read more manifests each time; Java drops them, so do we."""

    def _existing_manifests(self) -> list[ManifestFile]:
        return [m for m in super()._existing_manifests() if m.has_added_files() or m.has_existing_files()]


def _chunks(reader: pa.RecordBatchReader, chunk_rows: int) -> Iterator[pa.Table]:
    pending: list[pa.RecordBatch] = []
    rows = 0
    for batch in reader:
        offset = 0
        while offset < batch.num_rows:
            part = batch.slice(offset, chunk_rows - rows)
            offset += part.num_rows
            pending.append(part)
            rows += part.num_rows
            if rows >= chunk_rows:
                yield pa.Table.from_batches(pending, reader.schema)
                pending, rows = [], 0
    if rows:
        yield pa.Table.from_batches(pending, reader.schema)


def _file_chunks(chunks: Iterator[pa.Table], target_bytes: int) -> Iterator[pa.Table]:
    """Join chunks up to one target-size data file, by Arrow size as PyIceberg measures it.

    ponytail: one file's rows sit in memory, so a failed upload can be replayed. PyIceberg 0.12 would take the whole
    reader, but it drains it into a queue faster than it writes, and a drained reader cannot be replayed.
    """
    pending: list[pa.Table] = []
    size = 0
    for chunk in chunks:
        if pending and size + chunk.nbytes > target_bytes:
            yield pa.concat_tables(pending)
            pending, size = [], 0
        pending.append(chunk)
        size += chunk.nbytes
    if pending:
        yield pa.concat_tables(pending)


def _data_files(
    metadata: TableMetadata, chunk: pa.Table, io: FileIO, write_uuid: uuid.UUID, counter: "itertools.count[int]"
) -> list[DataFile]:
    """Write one chunk, retrying while a freshly created bucket still answers NoSuchBucket (seen on Scaleway)."""
    waited, attempt = 0, 0
    while True:
        try:
            return list(_dataframe_to_data_files(metadata, chunk, io, write_uuid, counter))
        except OSError as e:
            wait = min(2**attempt, _MISSING_BUCKET_MAX_WAIT_S)
            if (
                not any(m in str(e) for m in ("NO_SUCH_BUCKET", "NoSuchBucket"))
                or waited + wait > MISSING_BUCKET_WAIT_CAP_S
            ):
                raise
            # files of a failed attempt are never committed: orphans that `floe maintain` removes
            print(f"warn: iceberg data write: bucket not found yet, retrying in {wait}s: {e}", file=sys.stderr)
            time.sleep(wait)
            waited, attempt = waited + wait, attempt + 1


def parquet_properties(compression: str | None, row_group_size: int | None) -> dict[str, str]:
    """The sink's `compression` and `row_group_size` as PyIceberg's write properties; unset keeps the table's."""
    props = {TableProperties.PARQUET_COMPRESSION: compression} if compression else {}
    if row_group_size:
        props[TableProperties.PARQUET_ROW_GROUP_LIMIT] = str(row_group_size)
    return props


def _metadata_version(location: str | None) -> int | None:
    prefix = PurePosixPath(location or "").name.split("-", 1)[0]
    return int(prefix) if prefix.isdigit() else None


def write_table(
    table: Table,
    reader: pa.RecordBatchReader,
    mode: WriteMode,
    run_id: str,
    input_hash: str | Callable[[], str],
    small_file_threshold_bytes: int = SMALL_FILE_THRESHOLD_BYTES,
    chunk_rows: int = CHUNK_ROWS,
    unique_keys: Sequence[Sequence[str]] = (),
    parquet: Mapping[str, str] | None = None,
    base: int | None = None,
) -> IcebergWriteResult:
    """Data files are written as the stream is read, then committed once: up to `write.target-file-size-bytes` each, or
    chunk by chunk into a partitioned table, which splits each chunk.

    Overwrite replaces every existing file in the same snapshot. An append of no rows commits nothing.
    `base` is the snapshot the caller checked the batch against (-1: the table was missing or empty), by default
    `table`'s own. Once the table is past it, before the first commit or on a conflict, an append looks for a
    rival's copy of this batch, then checks `unique_keys` (table column names) against the files added since,
    and fails closed, committing nothing, when a rival already holds a key.
    `parquet` holds `write.parquet.*` properties for these data files only; the table's own properties are not changed.
    """
    with run_error("iceberg data write failed"):
        _check_pyarrow_schema_compatible(table.schema(), reader.schema)
        metadata = table.metadata.model_copy(update={"properties": {**table.properties, **(parquet or {})}})
        counter = itertools.count()
        write_uuid = uuid.uuid4()
        chunks = _chunks(reader, chunk_rows)
        if table.spec().is_unpartitioned():
            target = metadata.properties.get(
                TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT
            )
            chunks = _file_chunks(chunks, int(target))
        data_files: list[DataFile] = []
        for chunk in chunks:
            data_files += _data_files(metadata, chunk, table.io, write_uuid, counter)
            del chunk  # else it stays in memory while the next one is read
    digest = input_hash() if callable(input_hash) else input_hash  # known once the stream has been read
    if base is None:
        base = table.metadata.current_snapshot_id
    for attempt in range(COMMIT_ATTEMPTS):
        if attempt:  # a conflict: the data files stay, only the transaction is rebuilt on the fresh table
            backoff(attempt - 1)
            with run_error("rest iceberg table refresh failed"):
                table.refresh()
        if mode == "append" and table.metadata.current_snapshot_id not in (base, None):
            if find_committed(table, digest, after=base):
                return replace(write_result(table, [], small_file_threshold_bytes), already_committed=True)
            _revalidate_unique(table, base, data_files, unique_keys)
        replaced: list[DataFile] = []
        if mode == "overwrite":
            with run_error("iceberg overwrite scan failed"):
                replaced = [task.file for task in table.scan().plan_files()]
        if not (data_files or replaced):
            break
        try:
            with run_error("rest iceberg commit failed", code="run_commit_failed"):
                # PyIceberg retries a 409 itself (refresh, rebuild) and would skip the guard; in memory only, never sent
                table.metadata = table.metadata.model_copy(
                    update={"properties": {**table.properties, TableProperties.COMMIT_NUM_RETRIES: "0"}}
                )
                tx = table.transaction()
                props = {RUN_ID: run_id, INPUT_HASH: digest}
                with (
                    _LiveOverwrite(
                        operation=Operation.OVERWRITE if table.current_snapshot() else Operation.APPEND,
                        transaction=tx,
                        io=table.io,
                        branch="main",
                        snapshot_properties=props,
                    )
                    if mode == "overwrite"
                    else tx.update_snapshot(snapshot_properties=props).fast_append() as snap
                ):
                    for old in replaced:
                        snap.delete_data_file(old)
                    for data_file in data_files:
                        snap.append_data_file(data_file)
                table = tx.commit_transaction()
        except FloeRunError as e:
            if not isinstance(e.__cause__, CommitFailedException):
                raise
            continue
        break
    else:
        raise FloeRunError(
            f"rest iceberg commit failed: conflicted {COMMIT_ATTEMPTS} times in a row", code="run_commit_failed"
        )
    return write_result(table, data_files, small_file_threshold_bytes)


def added_data_files(table: Table, since: int | None) -> list[DataFile]:
    """Data files added by the snapshots after `since` (a DuckDB MERGE commits two)."""
    files: list[DataFile] = []
    snapshot = table.current_snapshot()
    while snapshot is not None and snapshot.snapshot_id != since:
        files += [
            entry.data_file
            for manifest in snapshot.manifests(table.io)
            if manifest.added_snapshot_id == snapshot.snapshot_id
            for entry in manifest.fetch_manifest_entry(table.io)
            if entry.status == ManifestEntryStatus.ADDED and entry.data_file.content == DataFileContent.DATA
        ]
        parent = snapshot.parent_snapshot_id
        snapshot = None if parent is None else table.snapshot_by_id(parent)
    return files


def _keys(table: Table, file: DataFile, key: Sequence[str]) -> Iterator[tuple[object, ...]]:
    """The non-NULL key tuples of a data file; a file without a key column (evolved later) holds none."""
    with table.io.new_input(file.file_path).open() as f:
        parquet = pq.ParquetFile(f)
        if not set(key) <= set(parquet.schema_arrow.names):
            return
        for rows in parquet.iter_batches(columns=list(key)):  # a target-size file holds too many keys for one list
            columns = [
                # the tracker's float key: bit patterns, so NaN matches NaN and -0.0 differs from 0.0
                col.cast(pa.float64()).view(pa.uint64()) if pa.types.is_floating(col.type) else col
                for col in (rows.column(c) for c in key)
            ]
            yield from (k for k in zip(*(c.to_pylist() for c in columns), strict=True) if None not in k)


def _revalidate_unique(
    table: Table,
    base: int | None,
    data_files: list[DataFile],
    unique_keys: Sequence[Sequence[str]],
) -> None:
    """Raise when a key of `data_files` is in a file a rival added since `base`.

    ponytail: the rivals' keys sit in memory (cost follows the concurrent writes, not the history);
    row-level deletes are not applied, so a deleted rival row still fails closed.
    """
    with run_error("iceberg unique revalidation failed"):
        live = {task.file.file_path for task in table.scan().plan_files()}
        rival = [f for f in added_data_files(table, base) if f.file_path in live]
        clash = next(
            (
                key
                for key in unique_keys
                if (held := {k for file in rival for k in _keys(table, file, key)})
                and any(k in held for file in data_files for k in _keys(table, file, key))
            ),
            None,
        )
    if clash:
        raise FloeRunError(
            f"unique key ({', '.join(clash)}) already committed by a concurrent run; nothing was committed, rerun to revalidate",
            code="run_merge_key",
        )


def write_result(
    table: Table,
    data_files: list[DataFile],
    small_file_threshold_bytes: int = SMALL_FILE_THRESHOLD_BYTES,
) -> IcebergWriteResult:
    """The report fields for the files a commit added."""
    names = [PurePosixPath(f.file_path).name for f in data_files]
    snapshot = table.current_snapshot()
    return IcebergWriteResult(
        files=AcceptedWrite.of(names, [f.file_size_in_bytes for f in data_files], small_file_threshold_bytes),
        snapshot_id=None if snapshot is None else snapshot.snapshot_id,
        metadata_version=_metadata_version(table.metadata_location),
    )


def find_committed(
    table: Table,
    input_hash: str,
    since: datetime | None = None,
    after: int | None = None,
) -> bool | None:
    """Whether a snapshot ancestor carries `floe.input_hash`; the metadata is in memory, no manifest I/O.

    The walk stops at snapshots older than `since`, the claim's `acquired_at`: a batch can't commit before its
    claim. None when the history back to `since` was expired, so the answer is unknown. `after` is a snapshot id
    that ends the walk: only the commits made since it count.
    """
    stop = None if since is None else since.timestamp() * 1000
    oldest = None
    for snapshot in ancestors_of(table.current_snapshot(), table.metadata):
        if snapshot.snapshot_id == after or (stop is not None and snapshot.timestamp_ms < stop):
            return False
        if snapshot.summary is not None and snapshot.summary.get(INPUT_HASH) == input_hash:
            return True
        oldest = snapshot
    expired = oldest is not None and oldest.parent_snapshot_id is not None
    return None if stop is not None and expired else False
