"""A commit conflict refreshes the table and recommits the data files already written."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import ForbiddenError
from pyiceberg.io import OutputFile, load_file_io
from pyiceberg.manifest import DataFile
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import CommitTableResponse, Table, TableProperties
from pyiceberg.table.metadata import TableMetadata, new_table_metadata
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
from pyiceberg.table.update import (
    TableRequirement,
    TableUpdate,
    update_table_metadata,
)
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField

import floe.iceberg.write as write_module
from floe.errors import FloeRunError
from floe.iceberg.write import INPUT_HASH, parquet_properties, write_table

SCHEMA = Schema(NestedField(1, "id", LongType()))
IDENTIFIER = ("sales", "orders")


class SharedCatalog:
    """The REST catalog's compare-and-swap: every `load_table` is a new handle on one stored metadata."""

    def __init__(self, root: Path) -> None:
        self.root, self.commits = root, 0
        self.metadata: TableMetadata = new_table_metadata(
            SCHEMA, PartitionSpec(), UNSORTED_SORT_ORDER, f"file://{root}", {}
        )
        self.location = f"file://{root}/metadata/00000-init.metadata.json"
        self.rivals, self.rival_hash = (
            0,
            "rival",
        )  # commits another handle lands just before ours, and their hash
        self.rival_id: int | None = None  # the row they hold; default 100 + n
        self.then_overwrite: int | None = None  # a second rival commit replacing the table with this row

    def load_table(self, _: object) -> Table:
        return Table(
            IDENTIFIER,
            self.metadata,
            self.location,
            load_file_io(location=str(self.root)),
            cast("Catalog", self),  # duck-typed stand-in
        )

    def supports_server_side_planning(self) -> bool:
        return False

    def _delete_old_metadata(self, *_: object) -> None:
        pass

    def commit_table(
        self,
        table: Table,
        requirements: tuple[TableRequirement, ...],
        updates: tuple[TableUpdate, ...],
    ) -> CommitTableResponse:
        if self.rivals:
            self.rivals -= 1
            rival = self.load_table(IDENTIFIER)
            n = self.rivals
            self.rivals = 0  # the rival's own commit meets no rival
            write_table(
                rival,
                reader([100 + n if self.rival_id is None else self.rival_id]),
                "append",
                "other-run",
                self.rival_hash,
            )
            if self.then_overwrite is not None:
                row, self.then_overwrite = self.then_overwrite, None
                write_table(self.load_table(IDENTIFIER), reader([row]), "overwrite", "other-run", "x")
            self.rivals = n
        for requirement in requirements:
            requirement.validate(self.metadata)  # raises CommitFailedException, the REST 409
        self.commits += 1
        self.metadata = update_table_metadata(self.metadata, updates)
        self.location = f"file://{self.root}/metadata/{self.commits:05}-x.metadata.json"
        return CommitTableResponse.model_validate({"metadata": self.metadata, "metadata-location": self.location})


def reader(ids: list[int]) -> pa.RecordBatchReader:  # pyright: ignore[reportUnknownParameterType] -- pyarrow ships no stubs
    schema = pa.schema([pa.field("id", pa.int64(), nullable=True)])
    return pa.RecordBatchReader.from_batches(schema, [pa.record_batch([pa.array(ids, pa.int64())], schema=schema)])


def chunks_of_two(count: int) -> pa.RecordBatchReader:  # pyright: ignore[reportUnknownParameterType] -- pyarrow ships no stubs
    """`count` batches of two rows: 0 and 1, 2 and 3, ..."""
    schema = pa.schema([pa.field("id", pa.int64(), nullable=True)])
    batches = [pa.record_batch([pa.array([i, i + 1], pa.int64())], schema=schema) for i in range(0, 2 * count, 2)]
    return pa.RecordBatchReader.from_batches(schema, batches)


def ids(catalog: SharedCatalog) -> list[int]:
    return sorted(catalog.load_table(IDENTIFIER).scan().to_arrow()["id"].to_pylist())


@pytest.fixture
def catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SharedCatalog:
    monkeypatch.setattr(write_module, "backoff", lambda _: None)  # pyright: ignore[reportUnknownLambdaType] -- stub
    return SharedCatalog(tmp_path)


def test_a_commit_between_load_and_commit_is_retried_on_the_fresh_table(catalog: SharedCatalog) -> None:
    mine = catalog.load_table(IDENTIFIER)
    catalog.rivals = 1
    result = write_table(mine, reader([1, 2]), "append", "run", "mine")
    assert result.files.files_written == 1 and not result.already_committed
    assert ids(catalog) == [1, 2, 100]  # the rival's row and ours, once each
    snapshots = catalog.load_table(IDENTIFIER).metadata.snapshots
    assert len(snapshots) == 2  # exactly one extra snapshot
    assert snapshots[-1].snapshot_id == result.snapshot_id
    assert snapshots[-1].summary and snapshots[-1].summary[INPUT_HASH] == "mine"


def test_the_input_hash_is_asked_for_once_the_stream_was_read(catalog: SharedCatalog) -> None:
    """The files read in full are known only when the last chunk was pulled."""
    read: list[int] = []
    schema = pa.schema([pa.field("id", pa.int64(), nullable=True)])

    def batches() -> Iterator[pa.RecordBatch]:
        for i in (1, 2):
            read.append(i)
            yield pa.record_batch([pa.array([i], pa.int64())], schema=schema)

    write_table(
        catalog.load_table(IDENTIFIER),
        pa.RecordBatchReader.from_batches(schema, batches()),
        "append",
        "run",
        lambda: f"read-{len(read)}",
    )
    (snapshot,) = catalog.load_table(IDENTIFIER).metadata.snapshots
    assert snapshot.summary and snapshot.summary[INPUT_HASH] == "read-2"


def test_a_conflict_with_the_same_batch_stops_and_reports_it_committed(catalog: SharedCatalog) -> None:
    mine = catalog.load_table(IDENTIFIER)
    catalog.rivals, catalog.rival_hash = 1, "mine"  # an overlapping retry of one run
    result = write_table(mine, reader([1, 2]), "append", "run", "mine")
    assert result.already_committed and result.files.files_written == 0
    assert ids(catalog) == [100]
    assert len(catalog.load_table(IDENTIFIER).metadata.snapshots) == 1


def test_five_conflicts_in_a_row_fail_and_leave_no_partial_snapshot(catalog: SharedCatalog) -> None:
    mine = catalog.load_table(IDENTIFIER)

    catalog.rivals = 5  # a rival wins every commit
    with pytest.raises(FloeRunError, match="conflicted 5 times"):
        write_table(mine, reader([1]), "append", "run", "mine")
    snapshots = catalog.load_table(IDENTIFIER).metadata.snapshots
    assert len(snapshots) == catalog.commits == 5  # only the rivals' five
    assert all(s.summary and s.summary[INPUT_HASH] == "rival" for s in snapshots)
    assert 1 not in ids(catalog)


def test_a_reload_of_an_old_batch_is_not_mistaken_for_a_rival_s_copy(catalog: SharedCatalog) -> None:
    """After `floe state reset` the same inputs (same hash) are loaded on purpose; only commits since the base count."""
    write_table(catalog.load_table(IDENTIFIER), reader([1]), "append", "old", "mine")
    mine = catalog.load_table(IDENTIFIER)
    catalog.rivals = 1
    result = write_table(mine, reader([1]), "append", "run", "mine")
    assert not result.already_committed
    assert ids(catalog) == [1, 1, 100]


def test_two_writers_with_one_key_on_one_base_commit_one_row(catalog: SharedCatalog) -> None:
    """Both validated `unique` against the same snapshot; the one that loses the commit fails closed."""
    mine = catalog.load_table(IDENTIFIER)
    catalog.rivals, catalog.rival_id = 1, 7
    with pytest.raises(FloeRunError, match=r"unique key \(id\) already committed"):
        write_table(mine, reader([7]), "append", "run", "mine", unique_keys=[["id"]])
    assert ids(catalog) == [7]
    assert len(catalog.load_table(IDENTIFIER).metadata.snapshots) == 1


def test_a_conflict_without_a_shared_key_still_recommits(catalog: SharedCatalog) -> None:
    mine = catalog.load_table(IDENTIFIER)
    catalog.rivals, catalog.rival_id = 1, 8
    write_table(mine, reader([7]), "append", "run", "mine", unique_keys=[["id"]])
    assert ids(catalog) == [7, 8]


def test_a_key_the_rival_since_overwrote_away_does_not_block(catalog: SharedCatalog) -> None:
    mine = catalog.load_table(IDENTIFIER)
    catalog.rivals, catalog.rival_id, catalog.then_overwrite = 1, 7, 8
    write_table(mine, reader([7]), "append", "run", "mine", unique_keys=[["id"]])
    assert ids(catalog) == [7, 8]


def test_float_keys_compare_by_bits_as_the_tracker_does(catalog: SharedCatalog, tmp_path: Path) -> None:
    path = tmp_path / "f.parquet"
    pq.write_table(pa.table({"x": pa.array([float("nan"), -0.0, 0.0, None])}), path)
    file = cast("DataFile", SimpleNamespace(file_path=str(path)))
    keys = list(write_module._keys(catalog.load_table(IDENTIFIER), file, ["x"]))  # pyright: ignore[reportPrivateUsage]
    assert len(keys) == 3 and len(set(keys)) == 3  # NULL dropped; -0.0 and 0.0 differ
    again = set(write_module._keys(catalog.load_table(IDENTIFIER), file, ["x"]))  # pyright: ignore[reportPrivateUsage]
    assert keys[0] in again  # NaN matches NaN


def test_sink_compression_and_row_group_size_shape_the_data_file_only(catalog: SharedCatalog) -> None:
    """`options.compression` / `row_group_size` reach the Parquet file, not the table's properties."""
    table = catalog.load_table(IDENTIFIER)
    parquet = parquet_properties("gzip", 4)
    write_table(table, reader(list(range(10))), "append", "run", "h", parquet=parquet)
    [task] = catalog.load_table(IDENTIFIER).scan().plan_files()
    with table.io.new_input(task.file.file_path).open() as f:
        meta = pq.ParquetFile(f).metadata
    assert meta.row_group(0).column(0).compression == "GZIP"
    assert [meta.row_group(i).num_rows for i in range(meta.num_row_groups)] == [4, 4, 2]
    assert not any(k.startswith("write.parquet") for k in catalog.metadata.properties)


def test_overwrites_keep_the_manifest_list_bounded(catalog: SharedCatalog) -> None:
    """PyIceberg kept every earlier overwrite's all-DELETED manifest, so each commit read one more."""
    for n in range(10):
        write_table(catalog.load_table(IDENTIFIER), reader([n]), "overwrite", f"run-{n}", "h")
    table = catalog.load_table(IDENTIFIER)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    # the live files' manifest and the one holding the files this overwrite deleted
    assert len(snapshot.manifests(table.io)) <= 2
    assert ids(catalog) == [9]


def test_a_refused_commit_is_a_commit_failure(catalog: SharedCatalog, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []

    def refuse(*_: object) -> CommitTableResponse:
        calls.append(1)
        raise ForbiddenError("no write access")

    monkeypatch.setattr(catalog, "commit_table", refuse)
    with pytest.raises(FloeRunError, match="rest iceberg commit failed: no write access") as e:
        write_table(catalog.load_table(IDENTIFIER), reader([1]), "append", "run", "h")
    assert len(calls) == 1 and e.value.code == "run_commit_failed"


def test_a_missing_bucket_answer_is_retried_once_then_one_commit(
    catalog: SharedCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    real, calls, sleeps = write_module._dataframe_to_data_files, [], []  # pyright: ignore[reportPrivateUsage] -- the test wraps the private writer

    def flaky(*args: object):  # pyright: ignore[reportUnknownParameterType] -- stands in for an untyped pyiceberg helper
        calls.append(1)
        if len(calls) == 1:
            raise OSError("When uploading part for key 'k' in bucket 'b': AWS Error NO_SUCH_BUCKET during UploadPart")
        return real(*args)  # pyright: ignore[reportArgumentType] -- forwards the real call's arguments unchanged

    monkeypatch.setattr(write_module, "_dataframe_to_data_files", flaky)
    monkeypatch.setattr(write_module.time, "sleep", sleeps.append)
    write_table(catalog.load_table(IDENTIFIER), reader([1]), "append", "run", "h")
    assert len(calls) == 2 and len(sleeps) == 1
    assert catalog.commits == 1 and ids(catalog) == [1]


def test_chunks_share_a_data_file_up_to_the_target_size(catalog: SharedCatalog) -> None:
    result = write_table(catalog.load_table(IDENTIFIER), chunks_of_two(3), "append", "run", "h", chunk_rows=2)
    assert result.files.files_written == 1
    assert ids(catalog) == [0, 1, 2, 3, 4, 5]

    target = {TableProperties.WRITE_TARGET_FILE_SIZE_BYTES: "32"}  # two chunks of two int64
    table = catalog.load_table(IDENTIFIER)
    result = write_table(table, chunks_of_two(3), "overwrite", "run", "h", chunk_rows=2, parquet=target)
    assert result.files.files_written == 2
    assert ids(catalog) == [0, 1, 2, 3, 4, 5]


def test_a_partitioned_table_still_gets_its_files_chunk_by_chunk(catalog: SharedCatalog) -> None:
    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "id"))
    catalog.metadata = new_table_metadata(SCHEMA, spec, UNSORTED_SORT_ORDER, f"file://{catalog.root}", {})
    result = write_table(catalog.load_table(IDENTIFIER), reader([1, 2, 1]), "append", "run", "h", chunk_rows=2)
    assert result.files.files_written == 3  # 1 and 2 of the first chunk, 1 of the second
    assert ids(catalog) == [1, 1, 2]


def test_a_missing_bucket_in_mid_stream_replays_only_the_file_that_failed(
    catalog: SharedCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The stream cannot be read twice: the rows of the failed upload must come from memory, once each."""
    table = catalog.load_table(IDENTIFIER)
    real, outputs, sleeps = table.io.new_output, [], []

    def flaky(location: str) -> OutputFile:
        outputs.append(location)
        if len(outputs) == 2:
            raise OSError("When uploading part for key 'k' in bucket 'b': AWS Error NO_SUCH_BUCKET during UploadPart")
        return real(location)

    monkeypatch.setattr(table.io, "new_output", flaky)
    monkeypatch.setattr(write_module.time, "sleep", sleeps.append)
    target = {TableProperties.WRITE_TARGET_FILE_SIZE_BYTES: "32"}
    result = write_table(table, chunks_of_two(5), "append", "run", "h", chunk_rows=2, parquet=target)
    assert len(sleeps) == 1 and result.files.files_written == 3
    assert catalog.commits == 1 and ids(catalog) == list(range(10))


def test_another_os_error_is_not_retried(catalog: SharedCatalog, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []

    def broken(*_: object):  # pyright: ignore[reportUnknownParameterType] -- stands in for an untyped pyiceberg helper
        calls.append(1)
        raise OSError("AWS Error ACCESS_DENIED during UploadPart")

    monkeypatch.setattr(write_module, "_dataframe_to_data_files", broken)
    with pytest.raises(FloeRunError, match="iceberg data write failed: .*ACCESS_DENIED") as e:
        write_table(catalog.load_table(IDENTIFIER), reader([1]), "append", "run", "h")
    assert len(calls) == 1 and e.value.code == "run_catalog_error"
