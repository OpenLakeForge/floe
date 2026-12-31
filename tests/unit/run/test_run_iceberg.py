"""`run_entity` with an Iceberg accepted sink, on a local warehouse behind a stub catalog."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

import json
import sys
import time
from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pyarrow as pa
import pytest
from jsonschema import Draft202012Validator
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.io import load_file_io
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import CommitTableResponse, Table
from pyiceberg.table.metadata import new_table_metadata
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
from pyiceberg.table.update import (
    TableRequirement,
    TableUpdate,
    update_table_metadata,
)

sys.path.insert(0, str(Path(__file__).parents[1] / "iceberg"))  # the REST catalog fixture's module
from test_merge_commit_retry import (  # pyright: ignore[reportMissingImports] -- a sibling test module, put on the path above
    RestCatalog,
    server,  # noqa: F401  # pyright: ignore[reportUnusedImport] -- the fixture, used by name
)
from test_run_stream import (  # pyright: ignore[reportMissingImports] -- a sibling test module
    CHUNK,
    Probe,
)

import floe
import floe.iceberg.catalog as catalog_module
import floe.iceberg.merge as merge_module
import floe.iceberg.sink as sink_module
from floe._cli import main
from floe.config.parse import parse_config
from floe.config.project import RootConfig
from floe.config.storage import CatalogDefinition
from floe.errors import FloeConfigError, FloeRunError
from floe.iceberg import write as write_module
from floe.iceberg.catalog import open_catalog, open_duckdb
from floe.iceberg.merge import MergeResult
from floe.iceberg.sink import partition_fields
from floe.iceberg.write import INPUT_HASH, RUN_ID, find_committed, write_result
from floe.read.csv import read_csv
from floe.report.summary import entity_outcome
from floe.run import entity as entity_module  # `floe.run` is the public function
from floe.run import file as file_module
from floe.run import incremental as incremental_module
from floe.run import run as run_project
from floe.run.entity import run_entity
from floe.run.events import NO_EVENTS, Emitter
from floe.run.file import Plan
from floe.storage.inputs import InputFile, input_hash
from floe.storage.s3 import S3Client
from floe.write.outputs import AcceptedWrite

CONFIG = """\
version: "0.3"
storages:
  default: local
  definitions:
    - {{name: local, type: local}}
    - {{name: lake, type: s3, bucket: warehouse, prefix: floe}}
catalogs:
  default: polaris
  definitions:
    - {{name: polaris, type: rest, uri: "http://polaris", warehouse: w}}
domains:
  - name: Sales
entities:
  - name: Orders
    domain: Sales
    source:
      format: csv
      path: ./in
      options: {{header: true, separator: ","}}
    sink:
      write_mode: {mode}
      accepted:
        format: iceberg
        path: tables/orders
        storage: lake
        iceberg: {{catalog: polaris}}
        {partition}
      rejected: {{format: csv, path: ./out/rejected}}
    policy: {{severity: {severity}}}
    schema:
      {evolution}
      primary_key: [id]
      columns:
        - {{name: id, type: int64, nullable: false}}
        - {{name: name, type: string}}
        {extra}
report: {{path: ./report}}
"""


class LocalCatalog:
    """Just enough REST catalog for `ensure_table` and `write_table`: tables live under `root`."""

    def __init__(self, root: Path) -> None:
        self.root, self.tables, self.locations = root, dict[str, Table](), list[str | None]()
        self.commits = 0
        self.reads: list[str] = []

    def namespace_exists(self, _: object) -> bool:
        return True

    def table_exists(self, identifier: tuple[str, str]) -> bool:
        self.reads.append("table_exists")
        return ".".join(identifier) in self.tables

    def load_table(self, identifier: tuple[str, str]) -> Table:
        self.reads.append("load_table")
        try:
            return self.tables[".".join(identifier)]
        except KeyError:
            raise NoSuchTableError(".".join(identifier)) from None

    def create_table(
        self,
        identifier: tuple[str, str],
        schema: Schema,
        location: str | None,
        partition_spec: PartitionSpec,
    ) -> Table:
        self.locations.append(location)
        where = self.root / ".".join(identifier)
        metadata = new_table_metadata(schema, partition_spec, UNSORTED_SORT_ORDER, f"file://{where}", {})
        table = Table(
            identifier,
            metadata,
            f"file://{where}/metadata/00000-init.metadata.json",
            load_file_io(location=str(where)),
            self,  # pyright: ignore[reportArgumentType] -- duck-typed stand-in for a catalog
        )
        self.tables[".".join(identifier)] = table
        return table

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
        for requirement in requirements:
            requirement.validate(table.metadata)
        self.commits += 1
        location = f"{table.location()}/metadata/{self.commits:05}-x.metadata.json"
        return CommitTableResponse.model_validate(
            {
                "metadata": update_table_metadata(table.metadata, updates),
                "metadata-location": location,
            }
        )


@pytest.fixture
def catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LocalCatalog:
    local = LocalCatalog(tmp_path / "warehouse")
    monkeypatch.setattr(sink_module, "open_catalog", lambda *_: local)  # pyright: ignore[reportUnknownLambdaType] -- stub
    return local


def config(tmp_path: Path, **values: str) -> RootConfig:
    defaults = {"mode": "overwrite", "severity": "reject", "partition": "", "evolution": "", "extra": ""}
    (tmp_path / "config.yml").write_text(CONFIG.format(**(defaults | values)))
    return parse_config(tmp_path / "config.yml")


def run(tmp_path: Path, rows: str, emit: Emitter = NO_EVENTS, **values: str) -> dict[str, Any]:
    (tmp_path / "in").mkdir(exist_ok=True)
    (tmp_path / "in" / "orders.csv").write_text(rows)
    root = config(tmp_path, **values)
    return run_entity(
        root.entities[0],
        tmp_path,
        "0.3",
        storages=root.storages,
        emit=emit,
        catalogs=root.catalogs,
    ).report


def rows(catalog: LocalCatalog) -> list[tuple[Any, ...]]:
    data = catalog.tables["sales.orders"].scan().to_arrow().sort_by("id")
    return list(zip(*data.to_pydict().values(), strict=True))


def test_iceberg_entity_overwrites_the_table(tmp_path: Path, catalog: LocalCatalog) -> None:
    report = run(tmp_path, "id,name\n1,a\nx,b\n2,c\n")
    assert rows(catalog) == [(1, "a"), (2, "c")]
    assert catalog.locations == ["s3://warehouse/floe/tables/orders"]
    table = catalog.tables["sales.orders"]
    snapshot = table.current_snapshot()
    assert snapshot is not None
    out = report["accepted_output"]
    assert list(out)[:13] == [
        "path",
        "table_root_uri",
        "write_mode",
        "accepted_rows",
        "files_written",
        "parts_written",
        "part_files",
        "table_version",
        "snapshot_id",
        "iceberg_catalog_name",
        "iceberg_namespace",
        "iceberg_table",
        "total_bytes_written",
    ]
    assert out["path"] == out["table_root_uri"] == "s3://warehouse/floe/tables/orders"
    assert (out["snapshot_id"], out["table_version"]) == (snapshot.snapshot_id, 1)
    assert (out["iceberg_namespace"], out["iceberg_table"]) == ("sales", "orders")
    assert out["files_written"] == len(out["part_files"]) == 1
    assert out["total_bytes_written"] > 0 and out["small_files_count"] == 1
    assert report["files"][0]["output"]["accepted_path"] == out["path"]
    assert report["sink"]["accepted"]["path"] == out["path"]
    summary = snapshot.summary
    assert summary is not None and summary[RUN_ID] == NO_EVENTS.run_id
    assert len(str(summary[INPUT_HASH])) == 64
    assert [f.required for f in table.schema().fields] == [True, False]

    run(tmp_path, "id,name\n3,d\n")
    assert rows(catalog) == [(3, "d")]


def test_a_uint64_column_is_refused_before_the_table_is_created(tmp_path: Path, catalog: LocalCatalog) -> None:
    """Iceberg has no unsigned type wide enough; PyIceberg would store a `long` and fail on a value above its range."""
    with pytest.raises(FloeRunError) as err:
        run(tmp_path, "id,name,u\n1,a,5\n", extra="- {name: u, type: uint64}")
    assert (
        str(err.value)
        == "entity.name=Orders sink.accepted.format=iceberg cannot store the uint64 column u: Iceberg has no unsigned integers"
    )
    assert err.value.code == "run_not_supported"
    assert not catalog.tables


def test_append_adds_rows(tmp_path: Path, catalog: LocalCatalog) -> None:
    run(tmp_path, "id,name\n1,a\n", mode="append")
    report = run(tmp_path, "id,name\n2,b\n", mode="append")
    assert rows(catalog) == [(1, "a"), (2, "b")]
    assert report["accepted_output"]["table_version"] == 2


def test_an_aborted_overwrite_that_accepted_no_rows_keeps_the_table(tmp_path: Path, catalog: LocalCatalog) -> None:
    run(tmp_path, "id,name\n1,a\n2,b\n", severity="abort")
    report = run(tmp_path, "id,name\nx,a\n", severity="abort")
    assert report["files"][0]["status"] == "aborted"
    assert rows(catalog) == [(1, "a"), (2, "b")]


def test_1920_an_overwrite_that_rejects_every_row_keeps_the_table(tmp_path: Path, catalog: LocalCatalog) -> None:
    assert entity_outcome(run(tmp_path, "id,name\nx,a\n")) == ("rejected", 0)  # no table yet
    assert entity_outcome(run(tmp_path, "id,name\nx,a\n")) == ("rejected", 0)  # a table without rows
    run(tmp_path, "id,name\n1,a\n2,b\n")
    report = run(tmp_path, "order_id,name\n3,c\n")
    assert entity_outcome(report) == ("aborted", 2)
    assert report["results"]["rejected_total"] == 1
    assert rows(catalog) == [(1, "a"), (2, "b")]


@pytest.mark.parametrize("mode", ["overwrite", "append"])
def test_a_failed_commit_leaves_the_input_unarchived(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Archiving waits for the Iceberg commit, so a failed commit loses no rows."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n")
    config(tmp_path, mode=mode)
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))
    root = parse_config(path)

    def boom(*_: object) -> None:
        raise FloeRunError("commit failed")

    monkeypatch.setattr(catalog, "commit_table", boom)
    with pytest.raises(FloeRunError, match="commit failed"):
        run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs)
    assert (tmp_path / "in/orders.csv").exists()
    assert not (tmp_path / "arch").exists()


def test_append_rejects_keys_already_in_the_table(tmp_path: Path, catalog: LocalCatalog) -> None:
    run(tmp_path, "id,name\n1,a\n", mode="append")
    (tmp_path / "in" / "b.csv").write_text("id,name\n2,x\n")  # read before orders.csv
    report = run(tmp_path, "id,name\n2,b\n1,c\n", mode="append")
    assert rows(catalog) == [(1, "a"), (2, "x")]
    (unique,) = report["unique_constraints"]
    # 1 is in the table; 2 only repeats the batch, though orders.csv also seeds 1
    assert (unique["duplicates_count"], unique["target_duplicates_count"]) == (2, 1)
    assert unique["batch_duplicates_count"] == 1


def test_append_scans_the_table_once_however_many_chunks_the_batch_has(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The history was scanned once per chunk."""
    run(tmp_path, "id,name\n1,a\n3,c\n", mode="append")
    monkeypatch.setattr(file_module, "read_csv", partial(read_csv, chunk_rows=2))
    scans: list[Table] = []
    scan_iceberg = pl.scan_iceberg

    def counting(table: Table, **kwargs: Any) -> pl.LazyFrame:
        scans.append(table)
        return scan_iceberg(table, **kwargs)

    monkeypatch.setattr(pl, "scan_iceberg", counting)
    report = run(tmp_path, "id,name\n5,e\n1,a\n6,f\n7,g\n3,c\n8,h\n", mode="append")  # 3 chunks
    assert len(scans) == 1
    assert rows(catalog) == [(1, "a"), (3, "c"), (5, "e"), (6, "f"), (7, "g"), (8, "h")]
    (unique,) = report["unique_constraints"]
    assert (unique["duplicates_count"], unique["target_duplicates_count"]) == (2, 2)


def test_append_to_a_missing_table_seeds_nothing(tmp_path: Path, catalog: LocalCatalog) -> None:
    report = run(tmp_path, "id,name\n1,a\n1,b\n", mode="append")
    assert rows(catalog) == [(1, "a")]
    (unique,) = report["unique_constraints"]
    assert "target_duplicates_count" not in unique


def test_add_columns_evolves_the_table(tmp_path: Path, catalog: LocalCatalog) -> None:
    evolution = "schema_evolution: {mode: add_columns}"
    run(tmp_path, "id,name\n1,a\n", mode="append", evolution=evolution)
    run(
        tmp_path,
        "id,name,qty\n2,b,5\n",
        mode="append",
        evolution=evolution,
        extra="- {name: qty, type: int32}",
    )
    assert rows(catalog) == [(1, "a", None), (2, "b", 5)]


def test_add_columns_reports_and_emits_the_columns_it_added(tmp_path: Path, catalog: LocalCatalog) -> None:
    """`schema_evolution: add_columns` reports and emits the columns it added."""
    seen: list[dict[str, Any]] = []
    emit = Emitter(seen.append, "r")
    evolution = "schema_evolution: {mode: add_columns}"
    first = run(tmp_path, "id,name\n1,a\n", emit, mode="append", evolution=evolution)
    assert first["schema_evolution"] == {
        "enabled": True,
        "mode": "add_columns",
        "applied": False,
        "incompatible_changes_detected": False,
    }
    assert not [e for e in seen if e["event"] == "schema_evolution_applied"]
    unchanged = run(tmp_path, "id,name\n2,b\n", emit, mode="append", evolution=evolution)
    assert unchanged["schema_evolution"]["applied"] is False
    assert not [e for e in seen if e["event"] == "schema_evolution_applied"]
    wider = run(
        tmp_path, "id,name,qty\n3,c,5\n", emit, mode="append", evolution=evolution, extra="- {name: qty, type: int32}"
    )
    assert wider["schema_evolution"] == {
        "enabled": True,
        "mode": "add_columns",
        "applied": True,
        "added_columns": ["qty"],
        "incompatible_changes_detected": False,
    }
    (event,) = [e for e in seen if e["event"] == "schema_evolution_applied"]
    assert (event["run_id"], event["entity"], event["mode"], event["added_columns"]) == (
        "r",
        "Orders",
        "add_columns",
        ["qty"],
    )


def test_partition_spec_is_applied(tmp_path: Path, catalog: LocalCatalog) -> None:
    spec = "partition_spec: [{column: id, transform: bucket, num_buckets: 4}, {column: name, transform: identity}]"
    run(tmp_path, "id,name\n1,a\n2,b\n", partition=spec)
    run(tmp_path, "id,name\n3,c\n", mode="append", partition=spec)
    fields = catalog.tables["sales.orders"].spec().fields
    assert [(f.name, str(f.transform)) for f in fields] == [("id_bucket", "bucket[4]"), ("name", "identity")]
    assert rows(catalog) == [(1, "a"), (2, "b"), (3, "c")]


def test_bucket_maps_to_pyiceberg_notation(tmp_path: Path) -> None:
    entity = config(
        tmp_path,
        partition="partition_spec: [{column: id, transform: bucket, num_buckets: 16}, {column: name, transform: identity}]",
    ).entities[0]
    assert partition_fields(entity) == [("id", "bucket[16]"), ("name", "identity")]


def test_nulls_in_a_required_column_fail_the_write(tmp_path: Path, catalog: LocalCatalog) -> None:
    with pytest.raises(FloeRunError, match="^iceberg write rejected nulls for non-nullable column id$"):
        run(tmp_path, "id,name\n,a\n", severity="warn")
    assert not catalog.tables


@pytest.mark.parametrize("mode", ["overwrite", "append"])
def test_an_entity_of_many_chunks_lands_as_one_snapshot(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Chunks are written as they are read, still in one commit."""
    monkeypatch.setattr(file_module, "read_csv", partial(read_csv, chunk_rows=3))
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id,name\n" + "".join(f"{i},n{i}\n" for i in range(20)))
    report = run(tmp_path, "id,name\n" + "".join(f"{i},n{i}\n" for i in range(20, 31)), mode=mode)
    assert [r[0] for r in rows(catalog)] == list(range(31))
    assert report["accepted_output"]["accepted_rows"] == 31
    assert catalog.commits == 1
    assert len(catalog.tables["sales.orders"].metadata.snapshots) == 1


def test_a_null_in_a_late_chunk_fails_the_write_and_commits_nothing(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(file_module, "read_csv", partial(read_csv, chunk_rows=2))
    with pytest.raises(FloeRunError, match="^iceberg write rejected nulls for non-nullable column id$"):
        run(tmp_path, "id,name\n1,a\n2,b\n3,c\n,d\n", severity="warn")
    assert catalog.commits == 0


def test_peak_rows_in_memory_follow_the_chunk_not_the_entity(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = Probe()
    monkeypatch.setattr(file_module, "read_csv", probe.reader())
    write = sink_module.write_table

    def tapped(table: Table, reader: pa.RecordBatchReader, *rest: Any, **kwargs: Any) -> Any:
        def sampled() -> Iterator[pa.RecordBatch]:
            for batch in reader:
                probe.sample()
                yield batch

        return write(table, pa.RecordBatchReader.from_batches(reader.schema, sampled()), *rest, **kwargs)

    monkeypatch.setattr(sink_module, "write_table", tapped)
    report = run(tmp_path, "id,name\n" + "".join(f"{i},n{i}\n" for i in range(100 * CHUNK)))
    assert report["accepted_output"]["accepted_rows"] == 100 * CHUNK
    assert probe.peak <= 10 * CHUNK


Merges = list[tuple[list[str], set[str]]]


@pytest.fixture
def merges(monkeypatch: pytest.MonkeyPatch) -> Merges:
    """DuckDB can't attach the stub catalog: PyIceberg's upsert stands in for `merge_scd1` (Polaris runs the real one)."""
    calls: Merges = []

    def merge_scd1(
        _: object, table: Table, reader: pa.RecordBatchReader, key: Sequence[str], ignore: Collection[str] = ()
    ) -> MergeResult:
        calls.append((list(key), set(ignore)))
        done = table.upsert(reader.read_all(), join_cols=list(key))
        return MergeResult(write_result(table, []), done.rows_inserted, done.rows_updated)

    monkeypatch.setattr(sink_module, "open_duckdb", lambda *_: duckdb.connect())  # pyright: ignore[reportUnknownLambdaType] -- stub
    monkeypatch.setattr(merge_module, "merge_scd1", merge_scd1)
    return calls


def test_a_merge_without_the_merge_extra_names_it(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A manifest run skips validation, so the merge path itself names the missing extra."""
    monkeypatch.setitem(sys.modules, "duckdb", None)
    monkeypatch.delitem(sys.modules, "floe.iceberg.merge", raising=False)
    with pytest.raises(FloeConfigError) as err:
        run(tmp_path, "id,name\n1,a\n", mode="merge_scd1")
    assert (
        str(err.value)
        == "entity.name=Orders sink.write_mode=merge_scd1 needs the floe[merge] extra: pip install 'floe-python[merge]'"
    )


def test_an_iceberg_run_without_the_iceberg_extra_names_it(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A manifest run skips validation, so the run itself names the missing extra."""
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    with pytest.raises(FloeConfigError) as err:
        run(tmp_path, "id,name\n1,a\n")
    assert (
        str(err.value)
        == "entity.name=Orders sink.accepted.format=iceberg needs the floe[iceberg] extra: pip install 'floe-python[iceberg]'"
    )


@pytest.mark.parametrize(("mode", "reads"), [("append", 2), ("merge_scd1", 1)])
def test_a_run_reads_an_existing_table_from_the_catalog_as_few_times_as_it_can(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges, mode: str, reads: int
) -> None:
    """An append reads it for its guard, then again just before the write to see what other runs committed."""
    run(tmp_path, "id,name\n1,a\n", mode=mode)
    catalog.reads.clear()
    run(tmp_path, "id,name\n2,b\n", mode=mode)
    assert catalog.reads == ["load_table"] * reads


def test_merge_scd1_upserts_and_reports_the_counts(tmp_path: Path, catalog: LocalCatalog, merges: Merges) -> None:
    ignore = "merge: {ignore_columns: [name]}"
    first = run(tmp_path, "id,name\n1,a\n2,b\n", mode="merge_scd1", partition=ignore)
    report = run(tmp_path, "id,name\n2,B\n3,c\n", mode="merge_scd1", partition=ignore)
    assert rows(catalog) == [
        (1, "a"),
        (2, "B"),
        (3, "c"),
    ]  # the stand-in ignores nothing
    assert merges == [(["id"], {"name"})] * 2
    assert (first["accepted_output"]["inserted_count"], first["accepted_output"]["updated_count"]) == (2, 0)
    out = report["accepted_output"]
    assert list(out)[-4:] == ["merge_key", "inserted_count", "updated_count", "merge_elapsed_ms"]
    assert (out["write_mode"], out["merge_key"]) == ("merge_scd1", ["id"])
    assert (out["inserted_count"], out["updated_count"]) == (1, 1)
    assert out["merge_elapsed_ms"] >= 0 and out["snapshot_id"] is not None


def test_on_changed_file_reprocess_merges_a_corrected_file(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    """#1367: a re-sent file under `reprocess` is claimed again, and its rows become current."""
    config(tmp_path, mode="merge_scd1")
    path = tmp_path / "config.yml"
    path.write_text(
        path.read_text().replace(
            "    domain: Sales\n",
            "    domain: Sales\n    incremental_mode: file\n    incremental: {on_changed_file: reprocess}\n",
        )
    )
    root = parse_config(path)
    (tmp_path / "in").mkdir()

    def go(rows: str) -> dict[str, Any]:
        (tmp_path / "in" / "orders.csv").write_text(rows)
        return run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs).report

    first = go("id,name\n1,a\n2,b\n")["files"][0]
    f = go("id,name\n1,a\n2,corrected\n")["files"][0]
    assert f["status"] == "success"
    assert rows(catalog) == [(1, "a"), (2, "corrected")]
    old = f["reprocessed"]
    assert (old["size"], old["mtime"]) == (first["input_size"], first["input_mtime"])
    assert old["processed_at"] and "reprocessed" not in first
    state = json.loads((tmp_path / "in/.floe/state/Sales/Orders/state.json").read_text())
    assert state["files"][f["input_file"]]["size"] == f["input_size"]


def test_a_merge_forces_out_a_null_key_under_warn(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges, monkeypatch: pytest.MonkeyPatch
) -> None:
    """NULL never matches in the MERGE's ON, so a merged null key would be inserted again on every run."""
    batches: list[list[Any]] = []
    upsert = merge_module.merge_scd1

    def merge_scd1(
        con: duckdb.DuckDBPyConnection,
        table: Table,
        reader: pa.RecordBatchReader,
        key: Sequence[str],
        ignore: Collection[str] = (),
    ) -> MergeResult:
        batch = reader.read_all()
        batches.append(batch["id"].to_pylist())
        batch = batch.filter(batch["id"].is_valid())  # PyIceberg's upsert refuses a null key; DuckDB's MERGE inserts it
        return upsert(con, table, pa.RecordBatchReader.from_batches(batch.schema, batch.to_batches()), key, ignore)

    monkeypatch.setattr(merge_module, "merge_scd1", merge_scd1)
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n,a\n1,b\n")
    config(tmp_path, mode="merge_scd1", severity="warn")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("{name: id, type: int64, nullable: false}", "{name: id, type: int64}"))
    root = parse_config(path)
    reports = [
        run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs).report
        for _ in range(2)
    ]
    assert batches == [[1], [1]]
    assert rows(catalog) == [(1, "b")]
    f = reports[-1]["files"][0]
    assert (f["status"], f["accepted_count"], f["rejected_count"]) == ("success", 1, 1)
    assert [(r["rule"], r["severity"], r["violations"]) for r in f["validation"]["rules"]] == [("not_null", "warn", 1)]


def test_a_merge_keeps_failing_on_a_null_key_declared_nullable_false(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    """Under warn the Iceberg writer refuses the null of a `nullable: false` column; the key's null is left to it, not dropped."""
    with pytest.raises(FloeRunError) as err:
        run(tmp_path, "id,name\n,a\n1,b\n", mode="merge_scd1", severity="warn")
    assert str(err.value) == "iceberg write rejected nulls for non-nullable column id"
    assert merges == []


def test_a_composite_key_row_null_in_a_nullable_false_column_is_not_forced_out(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    """The combined mask of a composite key must not hide a `nullable: false` column's null from the writer."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n,\n1,b\n")
    config(tmp_path, mode="merge_scd1", severity="warn")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("primary_key: [id]", "primary_key: [id, name]"))
    root = parse_config(path)
    with pytest.raises(FloeRunError) as err:
        run_entity(
            root.entities[0],
            tmp_path,
            "0.3",
            storages=root.storages,
            catalogs=root.catalogs,
        )
    assert str(err.value) == "iceberg write rejected nulls for non-nullable column id"
    assert merges == []


def test_a_null_key_row_with_a_null_in_a_nullable_false_non_key_column_is_not_forced_out(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    """The writer's refusal of a `nullable: false` column is kept when the same row also has a warned null key."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n,\n1,b\n")
    config(tmp_path, mode="merge_scd1", severity="warn")
    path = tmp_path / "config.yml"
    path.write_text(
        path.read_text()
        .replace("{name: id, type: int64, nullable: false}", "{name: id, type: int64}")
        .replace("{name: name, type: string}", "{name: name, type: string, nullable: false}")
    )
    root = parse_config(path)
    with pytest.raises(FloeRunError) as err:
        run_entity(
            root.entities[0],
            tmp_path,
            "0.3",
            storages=root.storages,
            catalogs=root.catalogs,
        )
    assert str(err.value) == "iceberg write rejected nulls for non-nullable column name"
    assert merges == []


def test_merge_keeps_the_key_of_the_latest_pending_file(tmp_path: Path, catalog: LocalCatalog, merges: Merges) -> None:
    """A key repeated across pending files resolves to the latest file; within a file the first row wins."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id,name\n1,old\n2,b\n")
    (tmp_path / "in" / "b.csv").write_text("id,name\n1,new\n1,newer\n")
    root = config(tmp_path, mode="merge_scd1")
    report = run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs).report
    assert rows(catalog) == [(1, "new"), (2, "b")]
    files = [(Path(f["input_file"]).name, f["accepted_count"], f["rejected_count"]) for f in report["files"]]
    assert files == [("a.csv", 1, 1), ("b.csv", 1, 1)]  # reported in file order


def test_merge_archives_the_inputs_oldest_first(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A partial archive must leave the newest batch pending, never only an older one a retry would merge over it."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id,name\n1,old\n")
    (tmp_path / "in" / "b.csv").write_text("id,name\n1,new\n")
    config(tmp_path, mode="merge_scd1")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))
    root = parse_config(path)
    archived: list[str] = []
    archive = entity_module._archive  # pyright: ignore[reportPrivateUsage] -- wrapped to record the order
    monkeypatch.setattr(entity_module, "_archive", lambda plan, f: archived.append(f.source_name) or archive(plan, f))  # pyright: ignore[reportUnknownLambdaType, reportUnknownArgumentType] -- recorder
    run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs)
    assert rows(catalog) == [(1, "new")]
    assert archived == ["a.csv", "b.csv"]


def test_a_merge_stops_archiving_at_the_first_failure(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On an object store too: `b.csv` moved without `a.csv` would leave the older file to merge over its rows."""

    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id,name\n1,old\n")
    (tmp_path / "in" / "b.csv").write_text("id,name\n1,new\n")
    config(tmp_path, mode="merge_scd1")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))
    root = parse_config(path)
    tried: list[str] = []

    def fail(plan: Plan, file: InputFile) -> str | None:
        tried.append(file.source_name)
        if file.source_name == "a.csv":
            time.sleep(0.2)  # time enough for a second thread to take `b.csv`
        raise FloeRunError("boom")

    monkeypatch.setattr(entity_module, "_archive", fail)
    monkeypatch.setattr(entity_module, "LocalClient", S3Client)  # this archive is no longer taken for a local one
    for full_refresh in (False, True):  # a full refresh runs as an overwrite
        with pytest.raises(FloeRunError, match="boom"):
            run_entity(
                root.entities[0],
                tmp_path,
                "0.3",
                storages=root.storages,
                catalogs=root.catalogs,
                full_refresh=full_refresh,
            )
    assert tried == ["a.csv", "a.csv"]


def test_merge_under_abort_keeps_the_file_order(tmp_path: Path, catalog: LocalCatalog, merges: Merges) -> None:
    """Abort commits the files before the aborted one, so the older file goes first and a retry never merges it over a newer one."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id,name\n1,old\n")
    (tmp_path / "in" / "b.csv").write_text("id,name\n1,new\n")
    root = config(tmp_path, mode="merge_scd1", severity="abort")
    report = run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs).report
    assert [(Path(f["input_file"]).name, f["status"]) for f in report["files"]] == [
        ("a.csv", "success"),
        ("b.csv", "aborted"),
    ]
    assert rows(catalog) == [(1, "old")]


def test_merge_scd2_closes_the_changed_row_and_reports_the_counts(
    tmp_path: Path,
    server: tuple[RestCatalog, CatalogDefinition],  # noqa: F811 -- the imported fixture
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real DuckDB MERGE, on the in-process REST catalog of `test_merge_commit_retry.py`."""
    _, definition = server
    monkeypatch.setattr(sink_module, "open_catalog", lambda *_: open_catalog(definition))  # pyright: ignore[reportUnknownLambdaType] -- stub
    monkeypatch.setattr(sink_module, "open_duckdb", lambda *_: open_duckdb(definition))  # pyright: ignore[reportUnknownLambdaType] -- stub
    first = run(tmp_path, "id,name\n1,a\n2,b\n", mode="merge_scd2")
    report = run(tmp_path, "id,name\n1,A\n2,b\n", mode="merge_scd2")
    table = open_catalog(definition).load_table(("sales", "orders"))
    got = sorted(tuple(r.values()) for r in table.scan().to_arrow().to_pylist())
    assert [r[:3] for r in got] == [(1, "A", True), (1, "a", False), (2, "b", True)]
    (new, old, kept) = got
    assert old[4] == new[3] > old[3] == kept[3]  # closed when the new version starts
    assert new[4] is None and kept[4] is None
    assert [f.name for f in table.schema().fields][2:] == ["__floe_is_current", "__floe_valid_from", "__floe_valid_to"]
    counts = ["inserted_count", "updated_count", "closed_count", "unchanged_count"]
    assert [first["accepted_output"][k] for k in counts] == [2, 0, 0, 0]
    out = report["accepted_output"]
    assert list(out)[-6:] == ["merge_key", *counts, "merge_elapsed_ms"]
    assert (out["write_mode"], out["merge_key"]) == ("merge_scd2", ["id"])
    assert [out[k] for k in counts] == [1, 1, 1, 1]
    assert out["merge_elapsed_ms"] >= 0 and out["snapshot_id"] is not None


def test_full_refresh_with_merge_scd2_is_a_config_error(tmp_path: Path, catalog: LocalCatalog) -> None:
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n")
    root = config(tmp_path, mode="merge_scd2")
    with pytest.raises(
        FloeConfigError,
        match="^entity 'Orders': --full-refresh is not supported with write_mode 'merge_scd2': its version history cannot be rebuilt from the inputs$",
    ):
        run_project(tmp_path / "config.yml", root, full_refresh=True)
    assert not catalog.tables


def test_full_refresh_with_merge_scd1_rebuilds_the_table_from_the_inputs(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    """A row gone from the inputs leaves the table; a key in two files keeps the latest."""
    run(tmp_path, "id,name\n1,a\n2,b\n9,gone\n", mode="merge_scd1")
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,old\n2,b\n")
    (tmp_path / "in" / "zz.csv").write_text("id,name\n1,new\n")
    outcome = run_project(tmp_path / "config.yml", config(tmp_path, mode="merge_scd1"), full_refresh=True)
    assert rows(catalog) == [(1, "new"), (2, "b")]
    assert len(merges) == 1  # the refresh replaced the table instead of merging
    assert outcome.summary["results"]["rejected_total"] == 1


def test_input_hash_covers_the_entity_and_the_claimed_files(tmp_path: Path) -> None:
    entity = config(tmp_path).entities[0]
    a = InputFile("local:///in/a.csv", "a.csv", "a", 1, "t1")
    b = InputFile("local:///in/b.csv", "b.csv", "b", 2, "t2")
    assert input_hash(entity, [a, b]) == input_hash(entity, [b, a])
    assert input_hash(entity, [a]) != input_hash(entity, [a, b])
    changed = InputFile("local:///in/a.csv", "a.csv", "a", 1, "t9")
    assert input_hash(entity, [changed]) != input_hash(entity, [a])
    other = entity.model_copy(update={"id": "other"})
    assert input_hash(other, [a]) != input_hash(entity, [a])


def test_warn_rejects_merge_key_duplicates_before_the_merge(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    """Rust `enforce_reject`: under warn, later rows repeating the merge key are rejected, never merged."""
    report = run(tmp_path, "id,name\n1,a\n1,b\n", mode="merge_scd1", severity="warn")
    assert rows(catalog) == [(1, "a")]
    file = report["files"][0]
    assert (file["status"], file["accepted_count"], file["rejected_count"]) == ("success", 1, 1)


def test_warn_forced_out_rows_reach_the_rejected_sink(tmp_path: Path, catalog: LocalCatalog, merges: Merges) -> None:
    """A duplicate or null merge key forced out under warn is written to `sink.rejected` with its payload and errors."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n1,dup\n,nullkey\n2,b\n")
    config(tmp_path, mode="merge_scd1", severity="warn")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("{name: id, type: int64, nullable: false}", "{name: id, type: int64}"))
    root = parse_config(path)
    report = run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs).report
    assert rows(catalog) == [(1, "a"), (2, "b")]
    assert report["files"][0]["rejected_count"] == 2
    text = "".join(f.read_text() for f in (tmp_path / "out" / "rejected").rglob("*.csv"))
    assert "dup" in text and "nullkey" in text


def test_a_retry_after_a_failed_merge_writes_the_forced_out_rows_once(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#1583: the Iceberg rejected table already holds the input hash of the failed run, so the retry skips its append."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n1,dup\n2,b\n")
    config(tmp_path, mode="merge_scd1", severity="warn")
    path = tmp_path / "config.yml"
    path.write_text(
        path.read_text().replace(
            "rejected: {format: csv, path: ./out/rejected}", "rejected: {format: iceberg, path: ./out/rejected}"
        )
    )
    root = parse_config(path)
    commit = catalog.commit_table

    def accepted_fails(table: Table, *args: Any) -> Any:
        if table.location().endswith("sales.orders"):
            raise FloeRunError("commit failed")
        return commit(table, *args)

    def go(run_id: str) -> None:
        run_entity(
            root.entities[0],
            tmp_path,
            "0.3",
            storages=root.storages,
            emit=Emitter(run_id=run_id),
            catalogs=root.catalogs,
        )

    monkeypatch.setattr(catalog, "commit_table", accepted_fails)
    with pytest.raises(FloeRunError, match="commit failed"):
        go("first")
    monkeypatch.setattr(catalog, "commit_table", commit)
    go("retry")
    assert rows(catalog) == [(1, "a"), (2, "b")]
    got = [
        (r["__floe_run_id"], r["name"]) for r in catalog.tables["sales.orders_rejected"].scan().to_arrow().to_pylist()
    ]
    assert got == [("first", "dup")]


def test_warn_forced_out_rows_without_a_rejected_sink_still_succeed(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    """`sink.rejected` is required only for reject/abort: a warn merge with a duplicate key commits the accepted rows."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n1,dup\n2,b\n")
    config(tmp_path, mode="merge_scd1", severity="warn")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("      rejected: {format: csv, path: ./out/rejected}\n", ""))
    root = parse_config(path)
    report = run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs).report
    assert rows(catalog) == [(1, "a"), (2, "b")]
    f = report["files"][0]
    assert (f["status"], f["accepted_count"], f["rejected_count"]) == ("success", 2, 1)


def test_merge_ignore_columns_are_trimmed(tmp_path: Path, catalog: LocalCatalog, merges: Merges) -> None:
    run(tmp_path, "id,name\n1,a\n", mode="merge_scd1", partition='merge: {ignore_columns: [" name "]}')
    assert merges == [(["id"], {"name"})]


def test_a_merge_key_column_cannot_be_added_by_evolution(tmp_path: Path, catalog: LocalCatalog, merges: Merges) -> None:
    evolution = "schema_evolution: {mode: add_columns}"
    run(tmp_path, "id,name\n1,a\n", mode="merge_scd1", evolution=evolution)
    text = CONFIG.format(
        mode="merge_scd1", severity="reject", partition="", evolution=evolution, extra="- {name: qty, type: int32}"
    )
    (tmp_path / "config.yml").write_text(text.replace("primary_key: [id]", "primary_key: [id, qty]"))
    (tmp_path / "in" / "orders.csv").write_text("id,name,qty\n1,b,5\n")
    root = parse_config(tmp_path / "config.yml")
    with pytest.raises(FloeRunError, match="iceberg schema evolution failed: merge key columns cannot be added: qty$"):
        run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, emit=NO_EVENTS, catalogs=root.catalogs)
    assert rows(catalog) == [(1, "a")]
    # a refresh keeps the guard
    with pytest.raises(FloeRunError, match="merge key columns cannot be added: qty$"):
        run_project(tmp_path / "config.yml", root, full_refresh=True)
    assert rows(catalog) == [(1, "a")]


def test_d28_partition_spec_on_the_derived_date(tmp_path: Path, catalog: LocalCatalog) -> None:
    (tmp_path / "in/2026/10/24/a1").mkdir(parents=True)
    (tmp_path / "in/2026/10/24/a1/orders.csv").write_text("id,name\n1,a\n")
    config(tmp_path, partition="partition_spec: [{column: ingest_date, transform: day}]")
    text = (
        (tmp_path / "config.yml")
        .read_text()
        .replace(
            'separator: ","}',
            'separator: ","}\n      partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: ingest_date}',
        )
    )
    (tmp_path / "config.yml").write_text(text)
    root = parse_config(tmp_path / "config.yml")
    run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, emit=NO_EVENTS, catalogs=root.catalogs)
    table = catalog.tables["sales.orders"]
    assert [(f.name, str(f.transform)) for f in table.spec().fields] == [("ingest_date_day", "day")]
    assert rows(catalog) == [(1, "a", date(2026, 10, 24))]


def test_a_manifest_run_keeps_the_partition_spec(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`run --manifest` creates the table with the config's spec (derived partition column, bucket)."""
    (tmp_path / "in/2026/10/24/a1").mkdir(parents=True)
    (tmp_path / "in/2026/10/24/a1/orders.csv").write_text("id,name\n1,a\n")
    config(
        tmp_path,
        partition="partition_spec: [{column: ingest_date, transform: day}, {column: id, transform: bucket, num_buckets: 4}]",
    )
    text = (
        (tmp_path / "config.yml")
        .read_text()
        .replace(
            'separator: ","}',
            'separator: ","}\n      partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: ingest_date}',
        )
    )
    (tmp_path / "config.yml").write_text(text.replace("prefix: floe}", "prefix: floe, region: r}"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["floe", "manifest", "generate", "-c", "config.yml", "-o", "m.json"])
    assert main() == 0
    doc = json.loads((tmp_path / "m.json").read_text())
    spec = doc["entities"][0]["sinks"]["accepted"]["partition_spec"]
    assert spec[0].pop("num_buckets") is None  # the schema lets a manifest omit it
    schema = Path(__file__).parents[3] / "orchestrators/schemas/floe.manifest.schema.json"
    Draft202012Validator(json.loads(schema.read_text())).validate(doc)
    (tmp_path / "m.json").write_text(json.dumps(doc))
    floe.run_manifest(str(tmp_path / "m.json"))
    table = catalog.tables["sales.orders"]
    assert [(f.name, str(f.transform)) for f in table.spec().fields] == [
        ("ingest_date_day", "day"),
        ("id_bucket", "bucket[4]"),
    ]
    assert rows(catalog) == [(1, "a", date(2026, 10, 24))]


def dead_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **values: str
) -> tuple[Callable[[str], dict[str, Any]], Path]:
    """An append in `file` mode commits, dies before promote, and its claims expire; returns a runner and the state."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n2,b\n")
    config(tmp_path, **({"mode": "append"} | values))
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("    domain: Sales\n", "    domain: Sales\n    incremental_mode: file\n"))
    root = parse_config(path)

    def go(run_id: str) -> dict[str, Any]:
        return run_entity(
            root.entities[0],
            tmp_path,
            "0.3",
            storages=root.storages,
            emit=Emitter(None, run_id),
            catalogs=root.catalogs,
        ).report

    def killed(*_: object, **__: object) -> None:
        raise FloeRunError("killed")

    promote = incremental_module.promote
    monkeypatch.setattr(incremental_module, "promote", killed)
    with pytest.raises(FloeRunError, match="killed"):
        go("dead")
    monkeypatch.setattr(incremental_module, "promote", promote)
    (state,) = (tmp_path / "in").rglob("state.json")
    doc = json.loads(state.read_text())
    for claim in doc["claims"].values():
        claim["expires_at"] = "2000-01-01T00:00:00Z"
    state.write_text(json.dumps(doc))
    return go, state


def test_a_retry_skips_the_batch_a_dead_run_committed(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run died after its commit, before promote; once its claim expires, the retry reads nothing."""
    go, state = dead_run(tmp_path, monkeypatch)

    def broken(*_: object) -> None:
        raise FloeRunError("catalog down")

    monkeypatch.setattr(write_module, "find_committed", broken)
    with pytest.raises(FloeRunError, match="catalog down"):
        go("failed-retry")  # its release puts the dead run's claims back
    monkeypatch.setattr(write_module, "find_committed", find_committed)
    report = go("retry")
    assert rows(catalog) == [(1, "a"), (2, "b")]
    assert not (tmp_path / "out" / "rejected").exists()
    (file,) = report["files"]
    assert (file["status"], file["skip_reason"]) == ("skipped", "already_committed")
    assert list(json.loads(state.read_text())["files"]) == [file["input_file"]]


def test_a_retry_with_a_new_input_skips_only_the_dead_runs_batch(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """File B arrived before the retry; the dead run's batch is re-derived from its expired claims."""
    go, state = dead_run(tmp_path, monkeypatch)
    (tmp_path / "in" / "b.csv").write_text("id,name\n3,c\n")
    report = go("retry")
    assert rows(catalog) == [(1, "a"), (2, "b"), (3, "c")]
    assert not (tmp_path / "out" / "rejected").exists()
    got = [(Path(f["input_file"]).name, f["status"], f.get("skip_reason")) for f in report["files"]]
    assert got == [("orders.csv", "skipped", "already_committed"), ("b.csv", "success", None)]
    assert sorted(Path(u).name for u in json.loads(state.read_text())["files"]) == ["b.csv", "orders.csv"]


@pytest.mark.parametrize(
    ("severity", "cause"),
    [("abort", "policy.severity=abort"), ("reject, rule_severity: {unique: abort}", "a rule_severity of abort")],
)
def test_an_abort_severity_append_is_refused_before_anything_is_claimed(
    tmp_path: Path, catalog: LocalCatalog, severity: str, cause: str
) -> None:
    """An abort commits only the files before it, a smaller batch than the one the retry guard rebuilds from a dead run's claims."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n")
    config(tmp_path, mode="append", severity=severity)
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("    domain: Sales\n", "    domain: Sales\n    incremental_mode: file\n"))
    root = parse_config(path)
    with pytest.raises(FloeRunError) as err:
        run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs)
    assert (
        str(err.value)
        == f"entity.name=Orders {cause} on an iceberg append is not supported yet: the retry guard cannot cover it"
    )
    assert err.value.code == "run_not_supported"
    assert not list(tmp_path.rglob("state.json"))
    assert not catalog.tables


def test_find_committed_walks_back_to_the_claim(tmp_path: Path, catalog: LocalCatalog) -> None:
    run(tmp_path, "id,name\n1,a\n", mode="append")
    run(tmp_path, "id,name\n2,bb\n", mode="append")
    table = catalog.tables["sales.orders"]
    first, last = table.metadata.snapshots
    digest = str(first.summary and first.summary[INPUT_HASH])
    at = datetime.fromtimestamp(first.timestamp_ms / 1000, UTC)
    assert find_committed(table, digest) is True
    assert find_committed(table, digest, at) is True
    assert find_committed(table, digest, at + timedelta(days=1)) is False
    expired = Table(
        table.name(),
        table.metadata.model_copy(update={"snapshots": [last]}),
        table.metadata_location,
        table.io,
        catalog,  # pyright: ignore[reportArgumentType] -- duck-typed stand-in for a catalog
    )
    # the history since the claim is gone
    assert find_committed(expired, "other", at) is None
    assert find_committed(expired, "other") is False


def test_a_commit_conflict_that_finds_the_batch_committed_reports_the_files_skipped(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`write_table` says another run committed the batch; the files are reported like the guard does."""
    real = sink_module.write_iceberg

    def conflicted(*args: Any) -> Any:
        result, *rest = real(*args)
        return replace(result, files=AcceptedWrite(0, [], 0, None, 0), already_committed=True), *rest

    monkeypatch.setattr(sink_module, "write_iceberg", conflicted)
    (file,) = run(tmp_path, "id,name\n1,a\n", mode="append")["files"]
    assert (file["status"], file["skip_reason"]) == ("skipped", "already_committed")


def test_a_run_opens_the_catalog_once_and_the_next_run_opens_it_again(
    tmp_path: Path,
    server: tuple[RestCatalog, CatalogDefinition],  # noqa: F811 -- the imported fixture
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two entities on one catalog share its init (`/v1/config`, the OAuth token); a new run starts clean."""
    _, definition = server
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n")
    values = {"mode": "append", "severity": "reject", "partition": "", "evolution": "", "extra": ""}
    (tmp_path / "config.yml").write_text(CONFIG.format(**values).replace("http://polaris", definition.uri))
    root = parse_config(tmp_path / "config.yml")
    (first,) = root.entities
    root = root.model_copy(update={"entities": [first, first.model_copy(update={"name": "Orders2"})]})
    opened: list[str] = []

    def counting(name: str, **props: str) -> Catalog:
        opened.append(name)
        return load_catalog(name, **props)

    monkeypatch.setattr(catalog_module, "load_catalog", counting)
    run_project(tmp_path / "config.yml", root)
    assert opened == ["polaris"]
    run_project(tmp_path / "config.yml", root)
    assert opened == ["polaris", "polaris"]


REJECTED = "rejected: {format: iceberg, path: tables/orders_rejected, storage: lake}"


def run_rejected(tmp_path: Path, rows: str | None, pii: str = "report:", emit: Emitter = NO_EVENTS) -> dict[str, Any]:
    (tmp_path / "in").mkdir(exist_ok=True)
    if rows is not None:
        (tmp_path / "in" / "orders.csv").write_text(rows)
    config(tmp_path, mode="append", extra='- {name: amount, type: "decimal(10,2)"}')
    path = tmp_path / "config.yml"
    path.write_text(
        path.read_text().replace("rejected: {format: csv, path: ./out/rejected}", REJECTED).replace("report:", pii)
    )
    root = parse_config(path)
    return run_entity(
        root.entities[0], tmp_path, "0.3", storages=root.storages, emit=emit, catalogs=root.catalogs
    ).report


def test_rejected_iceberg_keeps_the_raw_values_as_strings(tmp_path: Path, catalog: LocalCatalog) -> None:
    report = run_rejected(tmp_path, "id,name,amount\n1,a,1.50\n2,b,abc\n")
    assert rows(catalog) == [(1, "a", Decimal("1.50"))]
    table = catalog.tables["sales.orders_rejected"]
    assert [(f.name, str(f.field_type)) for f in table.schema().fields] == [
        ("id", "string"),
        ("name", "string"),
        ("amount", "string"),
        ("__floe_row_index", "long"),
        ("__floe_errors", "string"),
        ("__floe_run_id", "string"),
        ("__floe_source_uri", "string"),
    ]
    (row,) = table.scan().to_arrow().to_pylist()
    assert (row["id"], row["amount"], row["__floe_row_index"]) == ("2", "abc", 1)
    assert "amount" in row["__floe_errors"]
    assert row["__floe_run_id"] == NO_EVENTS.run_id
    assert row["__floe_source_uri"].endswith("orders.csv")
    assert report["files"][0]["output"]["rejected_path"] == "s3://warehouse/floe/tables/orders_rejected"


def test_rejected_iceberg_is_at_least_once_a_retry_appends_its_rows_again(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The quarantine commit lands before the accepted one; a retry appends, so no newly rejected row is lost."""
    commit = catalog.commit_table

    def accepted_fails(table: Table, *args: Any) -> Any:
        if table.location().endswith("sales.orders"):
            raise FloeRunError("commit failed")
        return commit(table, *args)

    monkeypatch.setattr(catalog, "commit_table", accepted_fails)
    with pytest.raises(FloeRunError, match="commit failed"):
        run_rejected(tmp_path, "id,name,amount\n1,a,1.00\n2,b,abc\n", emit=Emitter(run_id="first"))
    monkeypatch.setattr(catalog, "commit_table", commit)
    (tmp_path / "in" / "b.csv").write_text("id,name,amount\n3,c,1.00\n4,d,xyz\n")  # arrives before the retry
    run_rejected(tmp_path, None, emit=Emitter(run_id="retry"))
    got = sorted(
        (r["__floe_run_id"], r["id"]) for r in catalog.tables["sales.orders_rejected"].scan().to_arrow().to_pylist()
    )
    assert got == [("first", "2"), ("retry", "2"), ("retry", "4")]


def test_rejected_iceberg_retry_writes_a_row_newly_rejected_against_the_target(
    tmp_path: Path, catalog: LocalCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#1583: another writer commits key 3 before the retry, so the same input rejects one more row; it is not skipped."""
    commit = catalog.commit_table

    def accepted_fails(table: Table, *args: Any) -> Any:
        if table.location().endswith("sales.orders"):
            raise FloeRunError("commit failed")
        return commit(table, *args)

    monkeypatch.setattr(catalog, "commit_table", accepted_fails)
    with pytest.raises(FloeRunError, match="commit failed"):
        run_rejected(tmp_path, "id,name,amount\n1,a,1.00\n2,b,abc\n3,c,2.00\n", emit=Emitter(run_id="first"))
    monkeypatch.setattr(catalog, "commit_table", commit)
    (tmp_path / "other").mkdir()
    run_rejected(tmp_path / "other", "id,name,amount\n3,z,9.00\n", emit=Emitter(run_id="rival"))
    run_rejected(tmp_path, None, emit=Emitter(run_id="retry"))
    assert rows(catalog) == [(1, "a", Decimal("1.00")), (3, "z", Decimal("9.00"))]
    got = sorted(
        (r["__floe_run_id"], r["id"]) for r in catalog.tables["sales.orders_rejected"].scan().to_arrow().to_pylist()
    )
    assert got == [("first", "2"), ("retry", "2"), ("retry", "3")]


def test_rejected_iceberg_is_one_commit_for_all_the_files(tmp_path: Path, catalog: LocalCatalog) -> None:
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id,name,amount\n3,c,x\n")
    run_rejected(tmp_path, "id,name,amount\n2,b,abc\n")
    table = catalog.tables["sales.orders_rejected"]
    assert table.scan().to_arrow().num_rows == 2
    assert len(table.snapshots()) == 1


def test_rejected_iceberg_masks_pii_before_the_write(tmp_path: Path, catalog: LocalCatalog) -> None:
    pii = "    pii: {columns: [{name: name, strategy: redact}]}\nreport:"
    run_rejected(tmp_path, "id,name,amount\n2,secret,abc\n", pii=pii)
    (row,) = catalog.tables["sales.orders_rejected"].scan().to_arrow().to_pylist()
    assert row["name"] != "secret"


def test_rejected_iceberg_casts_binary_and_nested_source_columns_to_strings(
    tmp_path: Path, catalog: LocalCatalog
) -> None:
    (tmp_path / "in").mkdir()
    frame = pl.DataFrame({"id": [1, 2], "name": [b"alice", b"bob"], "amount": ["abc", "1.00"]})
    frame.write_parquet(tmp_path / "in" / "orders.parquet")
    config(tmp_path, mode="append", extra='- {name: amount, type: "decimal(10,2)"}')
    path = tmp_path / "config.yml"
    text = path.read_text().replace("rejected: {format: csv, path: ./out/rejected}", REJECTED)
    path.write_text(
        text.replace(
            '      format: csv\n      path: ./in\n      options: {header: true, separator: ","}',
            "      format: parquet\n      path: ./in",
        )
    )
    root = parse_config(path)
    run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs)
    (row,) = catalog.tables["sales.orders_rejected"].scan().to_arrow().to_pylist()
    assert (row["id"], row["amount"], row["name"]) == ("1", "abc", "alice")


def test_rejected_iceberg_table_sits_below_the_path_not_in_it(tmp_path: Path, catalog: LocalCatalog) -> None:
    run_rejected(tmp_path, "id,name,amount\n2,b,abc\n")
    # the rejected table is created before the accepted one when no row is accepted
    assert "s3://warehouse/floe/tables/orders_rejected/table" in catalog.locations


def test_the_accepted_target_resolves_its_catalog_through_catalogs_default(tmp_path: Path) -> None:
    path = tmp_path / "config.yml"
    text = CONFIG.format(mode="append", severity="reject", partition="", evolution="", extra="")
    path.write_text(text.replace("iceberg: {{catalog: polaris}}".replace("{{", "{").replace("}}", "}"), "iceberg: {}"))
    root = parse_config(path)
    target = sink_module.resolve_target(root.storages, root.catalogs, tmp_path, root.entities[0])
    assert (target.catalog.name, target.table) == ("polaris", "orders")


def test_a_merge_scd1_full_refresh_that_forces_out_every_row_fails_and_keeps_the_table(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges
) -> None:
    run(tmp_path, "id,name\n1,a\n", mode="merge_scd1", severity="warn")
    (tmp_path / "in" / "orders.csv").write_text("id,name\n,x\n,y\n")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("{name: id, type: int64, nullable: false}", "{name: id, type: int64}"))
    with pytest.raises(
        FloeRunError,
        match=r"full refresh forced out all 2 rows \(merge key duplicates or nulls\): the accepted table was not changed$",
    ) as err:
        run_project(path, parse_config(path), full_refresh=True)
    assert err.value.code == "run_invalid_input"
    assert rows(catalog) == [(1, "a")]


@pytest.mark.parametrize("severity", ["reject", "abort"])  # #1920, #1934
def test_a_merge_scd1_full_refresh_that_accepts_no_row_keeps_the_table_and_the_state(
    tmp_path: Path, catalog: LocalCatalog, merges: Merges, severity: str
) -> None:
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "orders.csv").write_text("id,name\n1,a\n")
    config(tmp_path, mode="merge_scd1")
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("    domain: Sales\n", "    domain: Sales\n    incremental_mode: file\n"))
    run_project(path, parse_config(path))
    (state,) = (tmp_path / "in/.floe").rglob("state.json")
    before = json.loads(state.read_text())
    assert len(before["files"]) == 1
    path.write_text(path.read_text().replace("severity: reject", f"severity: {severity}"))
    (tmp_path / "in" / "orders.csv").write_text("order_id,name\n1,b\n")
    outcome = run_project(path, parse_config(path), full_refresh=True)
    assert (outcome.summary["run"]["status"], outcome.summary["run"]["exit_code"]) == ("aborted", 2)
    assert rows(catalog) == [(1, "a")]
    after = json.loads(state.read_text())
    assert (after["files"], after["claims"]) == (before["files"], {})


class CasCatalog(LocalCatalog):
    """`LocalCatalog` with REST semantics: each `load_table` is its own handle, and a stale commit is refused."""

    def load_table(self, identifier: tuple[str, str]) -> Table:
        t = super().load_table(identifier)
        return Table(identifier, t.metadata, t.metadata_location, t.io, self)  # pyright: ignore[reportArgumentType] -- duck-typed stand-in for a catalog

    def commit_table(
        self,
        table: Table,
        requirements: tuple[TableRequirement, ...],
        updates: tuple[TableUpdate, ...],
    ) -> CommitTableResponse:
        identifier = (table.name()[0], table.name()[1])
        current = self.load_table(identifier)
        response = super().commit_table(current, requirements, updates)
        self.tables[".".join(identifier)] = Table(
            identifier,
            response.metadata,
            response.metadata_location,
            current.io,
            self,  # pyright: ignore[reportArgumentType] -- as above
        )
        return response


@pytest.fixture
def raced(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[CasCatalog, list[Callable[[], object]]]:
    """The catalog, and the rivals: each runs once, after our run checked the table and before its write loads it."""
    local = CasCatalog(tmp_path / "warehouse")
    rivals: list[Callable[[], object]] = []
    ensure = sink_module.ensure_table

    def after_rival(*args: Any) -> Any:
        if rivals:
            rivals.pop()()
        return ensure(*args)

    monkeypatch.setattr(sink_module, "open_catalog", lambda *_: local)  # pyright: ignore[reportUnknownLambdaType] -- stub
    monkeypatch.setattr(sink_module, "ensure_table", after_rival)
    return local, rivals


# the table when our run checks it: missing, holding a row, or about to gain a column
RACES = {
    "new_table": (False, {}),
    "seeded": (True, {}),
    "add_columns": (
        True,
        {"evolution": "schema_evolution: {mode: add_columns}", "extra": "- {name: qty, type: int64}"},
    ),
}


@pytest.mark.parametrize(("seeded", "values"), RACES.values(), ids=RACES)
def test_an_append_skips_a_batch_a_rival_committed_after_the_guard(
    tmp_path: Path,
    raced: tuple[CasCatalog, list[Callable[[], object]]],
    seeded: bool,
    values: dict[str, Any],
) -> None:
    local, rivals = raced
    if seeded:
        run(tmp_path, "id,name\n100,seed\n", mode="append")
    batch = "id,name,qty\n1,a,5\n2,b,6\n" if values else "id,name\n1,a\n2,b\n"
    root = config(tmp_path, mode="append", **values)

    def same_files() -> None:
        run_entity(root.entities[0], tmp_path, "0.3", storages=root.storages, catalogs=root.catalogs)

    rivals.append(same_files)
    report = run(tmp_path, batch, mode="append", **values)
    assert [(f["status"], f["skip_reason"]) for f in report["files"]] == [("skipped", "already_committed")]
    assert [r[0] for r in rows(local)] == ([1, 2, 100] if seeded else [1, 2])


@pytest.mark.parametrize(("seeded", "values"), RACES.values(), ids=RACES)
def test_an_append_fails_on_a_key_a_rival_committed_after_the_unique_check(
    tmp_path: Path,
    raced: tuple[CasCatalog, list[Callable[[], object]]],
    seeded: bool,
    values: dict[str, Any],
) -> None:
    local, rivals = raced
    if seeded:
        run(tmp_path, "id,name\n100,seed\n", mode="append")
    batch, other = (
        ("id,name,qty\n1,a,5\n2,b,6\n", "id,name,qty\n2,x,7\n3,y,8\n")
        if values
        else ("id,name\n1,a\n2,b\n", "id,name\n2,x\n3,y\n")
    )
    rivals.append(lambda: run(tmp_path, other, mode="append", **values))
    with pytest.raises(FloeRunError, match="already committed by a concurrent run") as err:
        run(tmp_path, batch, mode="append", **values)
    assert err.value.code == "run_merge_key"
    assert [r[0] for r in rows(local)] == ([2, 3, 100] if seeded else [2, 3])


def test_an_append_lands_beside_a_rival_with_other_keys(
    tmp_path: Path, raced: tuple[CasCatalog, list[Callable[[], object]]]
) -> None:
    local, rivals = raced
    run(tmp_path, "id,name\n100,seed\n", mode="append")
    rivals.append(lambda: run(tmp_path, "id,name\n3,y\n", mode="append"))
    assert run(tmp_path, "id,name\n1,a\n", mode="append")["files"][0]["status"] == "success"
    assert [r[0] for r in rows(local)] == [1, 3, 100]
