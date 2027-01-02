"""`floe run` on `storage: s3`, against an in-memory S3 client (the SeaweedFS run is in tests/integration)."""

import hashlib
import io
import json
import sys
import threading
import time
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest

import floe
import floe.storage.resolve as resolve_module
import floe.storage.s3 as s3_module
from floe._cli import main
from floe.config.parse import parse_config
from floe.errors import FloeConfigError, FloeRunError, FloeStorageError
from floe.run import run
from floe.storage.paths import parse_s3_uri
from floe.storage.s3 import temp_path_for_key
from floe.storage.types import ObjectRef, StoredObject
from floe.write.outputs import write_accepted


class MemS3:
    """`S3Client` over a dict of `s3://` URIs; keys are listed by prefix, as S3 does."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.endpoint: str | None = None
        self.now = "2026-01-01T00:00:00Z"  # `LastModified` of what is written or copied next, to the second as S3
        self.mtimes: dict[str, str] = {}
        self.meta: dict[str, str | None] = {}  # the legacy `floe-source-mtime` of a copy made before the run index

    def resolve_uri(self, path: str) -> str:
        return f"s3://b/{path.lstrip('/')}"

    def list(self, prefix: str, start_after: str = "") -> list[ObjectRef]:
        keys = sorted(parse_s3_uri(u)[1] for u in self.objects)
        return [
            ObjectRef(
                f"s3://b/{k}",
                k,
                self.mtimes.get(f"s3://b/{k}", "2026-01-01T00:00:00Z"),
                len(self.objects[f"s3://b/{k}"]),
            )
            for k in keys
            if k.startswith(prefix) and k > start_after
        ]

    def download(self, uri: str, temp_dir: Path) -> Path:
        dest = temp_path_for_key(temp_dir, parse_s3_uri(uri)[1])
        dest.write_bytes(self.objects[uri])
        return dest

    def write(self, uri: str, body: bytes) -> None:
        assert len(parse_s3_uri(uri)[1].encode()) <= 1024  # S3's key limit
        self.objects[uri], self.mtimes[uri] = body, self.now

    def copy(self, src_uri: str, dst_uri: str) -> None:
        self.objects[dst_uri], self.mtimes[dst_uri] = self.objects[src_uri], self.now

    def source_mtime(self, uri: str) -> str | None:
        return self.meta.get(uri)

    def delete(self, uri: str) -> None:
        self.objects.pop(uri, None)

    def read(self, uri: str) -> StoredObject | None:
        body = self.objects.get(uri)
        return None if body is None else StoredObject(body, hashlib.md5(body).hexdigest())

    def write_conditional(self, uri: str, expected_version: str | None, body: bytes) -> str | None:
        current = self.read(uri)
        if (current and current.version) != expected_version:
            return None
        self.objects[uri] = body
        return hashlib.md5(body).hexdigest()


CONFIG = """\
version: "0.3"
storages:
  default: local
  definitions:
    - {name: local, type: local}
    - {name: lake, type: s3, bucket: b, region: us-east-1}
domains:
  - name: d
entities:
  - name: orders
    domain: d
    source: {format: csv, path: in/, storage: lake, options: {header: true, separator: ","}}
    sink:
      accepted: {format: parquet, path: ./out/accepted}
      rejected: {format: csv, path: ./out/rejected}
    policy: {severity: reject}
    schema:
      columns:
        - {name: id, type: int64}
report: {path: runs, storage: lake}
"""


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> MemS3:
    store = MemS3()

    def client(*_: object) -> MemS3:
        return store

    monkeypatch.setattr(resolve_module, "S3Client", client, raising=False)
    monkeypatch.setattr(s3_module, "S3Client", client)
    return store


def go(tmp_path: Path, config: str = CONFIG) -> Any:
    (tmp_path / "config.yml").write_text(config)
    return run(tmp_path / "config.yml", parse_config(tmp_path / "config.yml"), run_id="r1")


def test_an_s3_source_is_ingested_and_the_reports_land_on_s3(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n2\n")
    s3.write("s3://b/in/.floe/x.csv", b"id\n9\n")  # `.floe` is not input
    out = go(tmp_path)
    assert out.report_base_path == "s3://b/runs"
    assert pl.read_parquet(tmp_path / "out/accepted").height == 2
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert report["source"]["path"] == "s3://b/in/"
    assert [f["input_file"] for f in report["files"]] == ["s3://b/in/a.csv"]
    summary = json.loads(s3.objects["s3://b/runs/d/run_r1/run.summary.json"])
    assert summary["report"]["report_file"] == "s3://b/runs/d/run_r1/run.summary.json"


def test_a_rejected_s3_file_is_copied_under_its_source_name(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"other\n1\n")
    go(
        tmp_path,
        CONFIG.replace(
            "{name: id, type: int64}",
            "{name: id, type: int64, nullable: false}\n      mismatch: {missing_columns: reject_file}",
        ),
    )
    assert (tmp_path / "out/rejected/a.csv").read_bytes() == b"other\n1\n"


def test_dry_run_lists_the_s3_inputs(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    (tmp_path / "config.yml").write_text(CONFIG)
    out = run(tmp_path / "config.yml", parse_config(tmp_path / "config.yml"), dry_run=True)
    assert out.dry_run == {"d.orders": ["s3://b/in/a.csv"]}


SINKS = CONFIG.replace("path: ./out/accepted}", "path: out/accepted, storage: lake}").replace(
    "path: ./out/rejected}", "path: out/rejected, storage: lake}"
)


def parts(s3: MemS3, prefix: str) -> list[str]:
    return sorted(u for u in s3.objects if u.startswith(prefix))


def test_parquet_and_rejected_parts_are_written_to_s3(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\nx\n")
    s3.write("s3://b/out/accepted/part-00007.parquet", b"old")
    s3.write("s3://b/out/accepted/keep/part-00001.parquet", b"nested")
    go(tmp_path, SINKS)
    assert parts(s3, "s3://b/out/accepted/") == [
        "s3://b/out/accepted/keep/part-00001.parquet",
        "s3://b/out/accepted/part-00000.parquet",
    ]
    accepted = pl.read_parquet(io.BytesIO(s3.objects["s3://b/out/accepted/part-00000.parquet"]))
    assert accepted["id"].to_list() == [1]
    [rejected] = parts(s3, "s3://b/out/rejected/")
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert report["sink"]["accepted"]["path"] == "s3://b/out/accepted"
    assert report["sink"]["rejected"]["path"] == "s3://b/out/rejected"
    assert report["files"][0]["output"]["rejected_path"] == rejected


def test_append_seeds_unique_keys_from_the_s3_parts(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    config = SINKS.replace("    sink:\n", "    sink:\n      write_mode: append\n").replace(
        "      columns:\n", "      unique_keys: [[id]]\n      columns:\n"
    )
    go(tmp_path, config)
    out = go(tmp_path, config)
    assert out.summary["results"]["rejected_total"] == 1
    assert len(parts(s3, "s3://b/out/accepted/")) == 2


def test_abort_copies_the_raw_file_and_errors_to_s3(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\nx\n")
    go(tmp_path, SINKS.replace("severity: reject", "severity: abort"))
    assert s3.objects["s3://b/out/rejected/a.csv"] == b"id\nx\n"
    assert json.loads(s3.objects["s3://b/out/rejected/a_reject_errors.json"])[0]["row_index"] == 0


def test_file_mode_keeps_its_state_on_s3_and_skips_the_ingested_file(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    config = SINKS.replace("    domain: d\n", "    domain: d\n    incremental_mode: file\n", 1)
    go(tmp_path, config)
    state = json.loads(s3.objects["s3://b/in/.floe/state/d/orders/state.json"])
    assert list(state["files"]) == ["s3://b/in/a.csv"]
    out = go(tmp_path, config)
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert out.summary["results"]["files_skipped"] == 1
    assert report["files"][0]["skip_reason"] == "already_ingested"


ARCHIVE = SINKS.replace("    domain: d\n", "    domain: d\n    incremental_mode: archive\n", 1).replace(
    "      accepted:", "      archive: {path: archive/, storage: lake}\n      accepted:"
)


def test_archive_copies_then_deletes_the_s3_input(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    go(tmp_path, ARCHIVE)
    [archived] = parts(s3, "s3://b/archive/")
    assert archived.startswith("s3://b/archive/orders/a__run-r1__src-")
    assert "s3://b/in/a.csv" not in s3.objects
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert report["files"][0]["output"]["archived_path"] == archived


def test_an_append_archives_several_s3_inputs_at_once(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in "abcd":
        s3.write(f"s3://b/in/{name}.csv", b"id\n1\n")
    real, together = s3.copy, threading.Barrier(2, timeout=10)  # broken unless two copies are in flight

    def copy(src_uri: str, dst_uri: str) -> None:
        if dst_uri.startswith("s3://b/archive/"):
            together.wait()
        real(src_uri, dst_uri)

    monkeypatch.setattr(s3, "copy", copy)
    go(tmp_path, ARCHIVE.replace("    sink:\n", "    sink:\n      write_mode: append\n"))
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    archived = [(f["input_file"][-5], f["output"]["archived_path"].rsplit("/", 1)[1][0]) for f in report["files"]]
    assert archived == [(n, n) for n in "abcd"]  # each file is reported with its own copy
    assert not parts(s3, "s3://b/in/")


def test_a_failed_move_starts_no_new_one(tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch) -> None:
    """Also when an earlier file is still being moved."""
    for i in range(40):
        s3.write(f"s3://b/in/{i:02}.csv", b"id\n1\n")
    real, failed, moved = s3.copy, threading.Event(), list[str]()

    def copy(src_uri: str, dst_uri: str) -> None:
        if dst_uri.startswith("s3://b/archive/"):
            if src_uri.endswith("/01.csv"):
                failed.set()
                raise FloeStorageError("boom")
            failed.wait(10)
            time.sleep(0.5 if src_uri.endswith("/00.csv") else 0.05)
            moved.append(src_uri)
        real(src_uri, dst_uri)

    monkeypatch.setattr(s3, "copy", copy)
    with pytest.raises(FloeStorageError, match="boom"):
        go(tmp_path, ARCHIVE.replace("    sink:\n", "    sink:\n      write_mode: append\n"))
    assert len(moved) < 16  # those in flight; a worker may take one more before the queue is cancelled


def test_a_partitioned_overwrite_is_archived_oldest_first(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A newer partition moved before a failed older one would leave the next run to replace the output with old rows."""
    for day in (23, 24):
        s3.write(f"s3://b/in/2026/10/{day}/a/x.csv", b"id\n1\n")
    real = s3.copy

    def copy(src_uri: str, dst_uri: str) -> None:
        if src_uri.startswith("s3://b/in/2026/10/23/"):
            time.sleep(0.2)  # time enough for a second thread to move the newer one
            raise FloeStorageError("boom")
        real(src_uri, dst_uri)

    monkeypatch.setattr(s3, "copy", copy)
    config = ARCHIVE.replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    with pytest.raises(FloeStorageError, match="boom"):
        go(tmp_path, config)
    assert len(parts(s3, "s3://b/in/2026/")) == 2


def full_refresh(tmp_path: Path, config: str) -> Any:
    (tmp_path / "config.yml").write_text(config)
    return run(tmp_path / "config.yml", parse_config(tmp_path / "config.yml"), run_id="r2", full_refresh=True)


def test_full_refresh_reads_the_s3_archive_then_the_source(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/archive/orders/old.csv", b"id\n1\n")
    s3.write("s3://b/in/new.csv", b"id\n2\n")
    out = full_refresh(tmp_path, ARCHIVE)
    assert out.summary["results"]["accepted_total"] == 2


def test_full_refresh_fails_on_a_source_listing_error(tmp_path: Path, s3: MemS3) -> None:
    """Only "no inputs matched" means empty; never rebuild from the archive alone on another error."""
    s3.write("s3://b/archive/orders/old.csv", b"id\n1\n")
    with pytest.raises(FloeRunError, match="non-empty literal prefix"):
        full_refresh(tmp_path, ARCHIVE.replace("path: in/,", "path: '*.csv',"))


def test_overwrite_at_the_bucket_root_clears_the_old_parts(s3: MemS3) -> None:
    df = pl.DataFrame({"id": [1]})
    write_accepted([df], s3, "s3://b", "append")
    write_accepted([df], s3, "s3://b", "overwrite")
    assert parts(s3, "s3://b/") == ["s3://b/part-00000.parquet"]


def test_append_without_unique_keys_reads_one_part_of_the_history(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One part, for the column types (#1937)."""
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    config = SINKS.replace("    sink:\n", "    sink:\n      write_mode: append\n")
    go(tmp_path, config)
    go(tmp_path, config)
    seen, real = list[str](), s3.read

    def read(uri: str) -> Any:
        seen.append(uri)
        return real(uri)

    monkeypatch.setattr(s3, "read", read)
    go(tmp_path, config)
    assert len([u for u in seen if u.startswith("s3://b/out/accepted/")]) == 1
    assert len(parts(s3, "s3://b/out/accepted/")) == 3


def test_1937_an_append_that_may_not_list_the_output_still_writes(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    config = SINKS.replace("    sink:\n", "    sink:\n      write_mode: append\n")
    go(tmp_path, config)
    real = s3.list

    def denied(prefix: str, *args: str) -> Any:
        if prefix.startswith("out/"):
            raise FloeStorageError("AccessDenied")
        return real(prefix, *args)

    monkeypatch.setattr(s3, "list", denied)
    go(tmp_path, config)
    monkeypatch.undo()
    assert len([u for u in s3.objects if "/out/accepted/part-" in u]) == 2


def test_full_refresh_reads_an_archive_nested_in_the_source_once(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    config = ARCHIVE.replace("path: archive/,", "path: in/archive/,")
    go(tmp_path, config)
    out = full_refresh(tmp_path, config)
    assert out.summary["results"]["accepted_total"] == 1


@pytest.mark.parametrize("mode", ["archive", "none"])
def test_d31_a_normal_run_never_lists_a_nested_s3_archive(tmp_path: Path, s3: MemS3, mode: str) -> None:
    """The source prefix also lists `in/archive/`; those objects are not input again."""
    config = ARCHIVE.replace("path: archive/,", "path: in/archive/,").replace(
        "incremental_mode: archive", f"incremental_mode: {mode}"
    )
    config = config.replace("    sink:\n", "    sink:\n      write_mode: append\n")
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    go(tmp_path, config)
    s3.write("s3://b/in/b.csv", b"id\n2\n")
    out = go(tmp_path, config)
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert [f["input_file"] for f in report["files"]] == ["s3://b/in/b.csv"]
    assert report["source"]["resolved_inputs"]["files"] == ["s3://b/in/b.csv"]
    assert out.summary["results"]["accepted_total"] == 1


def test_d31_full_refresh_reads_a_nested_s3_archive_and_the_source_once(tmp_path: Path, s3: MemS3) -> None:
    config = ARCHIVE.replace("path: archive/,", "path: in/archive/,")
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    go(tmp_path, config)
    s3.write("s3://b/in/b.csv", b"id\n2\n")
    out = full_refresh(tmp_path, config)
    assert out.summary["results"]["accepted_total"] == 2


def test_inspect_entity_state_reads_the_s3_state(tmp_path: Path, s3: MemS3) -> None:
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    config = SINKS.replace("    domain: d\n", "    domain: d\n    incremental_mode: file\n", 1)
    go(tmp_path, config)
    got = floe.inspect_entity_state(str(tmp_path / "config.yml"), "orders")
    assert got["path_uri"] == "s3://b/in/.floe/state/d/orders/state.json"
    assert got["path_local"] is None
    assert list(got["state"]["files"]) == ["s3://b/in/a.csv"]


def test_the_s3_source_is_listed_once_per_run(tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch) -> None:
    """The pre-check lists the inputs before the first entity_started; run_entity reuses them."""
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    prefixes: list[str] = []
    real = s3.list

    def counted(prefix: str, start_after: str = "") -> list[ObjectRef]:
        prefixes.append(prefix)
        return real(prefix, start_after)

    monkeypatch.setattr(s3, "list", counted)
    go(tmp_path)
    assert prefixes == ["in/"]


def test_d28_a_partitioned_s3_source_loads_by_date_with_derived_columns(tmp_path: Path, s3: MemS3) -> None:
    config = CONFIG.replace(
        'separator: ","}}',
        'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day, batch_column: batch}}',
    )
    s3.write("s3://b/in/2026/10/25/aa/x.csv", b"id\n1\n")
    s3.write("s3://b/in/2026/10/24/bb/x.csv", b"id\n2\n")
    go(tmp_path, config)
    got = pl.read_parquet(tmp_path / "out/accepted")
    assert got.rows() == [(2, date(2026, 10, 24), "bb"), (1, date(2026, 10, 25), "aa")]
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert report["source"]["resolved_inputs"]["files"] == [
        "s3://b/in/2026/10/24/bb/x.csv",
        "s3://b/in/2026/10/25/aa/x.csv",
    ]


@pytest.mark.parametrize(("sink_endpoint", "refused"), [("http://a", True), ("http://b", False)])
def test_a_sink_over_an_s3_source_is_refused_only_on_the_same_endpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sink_endpoint: str, refused: bool
) -> None:
    """`s3://b/in` on two endpoints is two stores."""
    stores: dict[str, MemS3] = {}

    def client(_bucket: str, _region: str, endpoint: str, *_: object) -> MemS3:
        stores.setdefault(endpoint, MemS3()).endpoint = endpoint
        return stores[endpoint]

    monkeypatch.setattr(resolve_module, "S3Client", client, raising=False)
    src = MemS3()
    src.endpoint = "http://a"
    stores["http://a"] = src
    src.write("s3://b/in/part-00000.parquet", b"input")
    defs = "".join(
        f"    - {{name: {n}, type: s3, bucket: b, region: us-east-1, endpoint: {e}}}\n"
        for n, e in (("src", "http://a"), ("dst", sink_endpoint))
    )
    config = CONFIG.replace("    - {name: lake, type: s3, bucket: b, region: us-east-1}\n", defs)
    config = config.replace(
        'path: in/, storage: lake, options: {header: true, separator: ","}', "path: in/part-00000.parquet, storage: src"
    ).replace("format: csv, path: in/", "format: parquet, path: in/")
    config = config.replace("path: ./out/accepted}", "path: in, storage: dst}").replace(
        "storage: lake}", "storage: src}"
    )
    config = config.replace("format: csv, path: ./out/rejected}", "format: csv, path: ./out/rejected}")
    if refused:
        with pytest.raises(FloeConfigError, match="lies under sink.accepted.path"):
            go(tmp_path, config)
        # the failure report is the one write
        assert src.objects.keys() - {"s3://b/runs/d/run_r1/run.failure.json"} == {"s3://b/in/part-00000.parquet"}
    else:
        go(tmp_path, config)


def test_d29_the_s3_archive_keeps_the_partition_path_for_a_full_refresh(tmp_path: Path, s3: MemS3) -> None:
    config = ARCHIVE.replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    s3.write("s3://b/in/2026/10/24/a1b2/x.csv", b"id\n1\n")
    go(tmp_path, config)
    [archived] = [u for u in parts(s3, "s3://b/archive/") if "/.floe/" not in u]
    assert archived.startswith("s3://b/archive/orders/2026/10/24/a1b2/x__run-r1__src-")
    full_refresh(tmp_path, config)
    [part] = parts(s3, "s3://b/out/accepted/")
    assert pl.read_parquet(s3.objects[part]).rows() == [(1, date(2026, 10, 24))]


def test_939_a_full_refresh_replays_same_second_s3_archive_copies_in_load_order(tmp_path: Path, s3: MemS3) -> None:
    """Partition order loads batch `ff00` (older) before `a1b2`; their archive copies share one second, so only the kept source time orders them (from the run index)."""
    config = ARCHIVE.replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    config = config.replace(
        "      columns:\n        - {name: id, type: int64}\n",
        "      unique_keys: [[id]]\n      columns:\n        - {name: id, type: int64}\n        - {name: v, type: string}\n",
    )
    s3.now = "2026-10-24T10:00:00Z"
    s3.write("s3://b/in/2026/10/24/ff00/x.csv", b"id,v\n1,old\n")
    s3.now = "2026-10-24T11:00:00Z"
    s3.write("s3://b/in/2026/10/24/a1b2/y.csv", b"id,v\n1,new\n")
    s3.now = "2026-10-24T12:00:00Z"  # both archive copies, in the same second

    def accepted() -> list[str]:
        [part] = parts(s3, "s3://b/out/accepted/")
        return pl.read_parquet(io.BytesIO(s3.objects[part]))["v"].to_list()

    go(tmp_path, config)
    assert accepted() == ["old"]  # the first row of a key wins
    full_refresh(tmp_path, config)
    assert accepted() == ["old"]
    [index] = [u for u in s3.objects if "/archive/orders/.floe/source_mtime/" in u]
    assert index == "s3://b/archive/orders/.floe/source_mtime/r1.json"
    assert sorted(json.loads(s3.objects[index]).values()) == ["2026-10-24T10:00:00Z", "2026-10-24T11:00:00Z"]
    assert not any(u in s3.meta for u in s3.objects)  # the copies carry no metadata


def test_1271_a_full_refresh_orders_a_legacy_archive_by_its_copy_metadata(tmp_path: Path, s3: MemS3) -> None:
    """An archive written before the run index has the source mtime in the copy's metadata only."""
    config = ARCHIVE.replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    config = config.replace(
        "        - {name: id, type: int64}\n",
        "        - {name: id, type: int64}\n        - {name: v, type: string}\n      unique_keys: [[id]]\n",
    )
    s3.now = "2026-10-24T10:00:00Z"
    s3.write("s3://b/in/2026/10/24/ff00/x.csv", b"id,v\n1,old\n")
    s3.now = "2026-10-24T11:00:00Z"
    s3.write("s3://b/in/2026/10/24/a1b2/y.csv", b"id,v\n1,new\n")
    s3.now = "2026-10-24T12:00:00Z"
    go(tmp_path, config)
    index = "s3://b/archive/orders/.floe/source_mtime/r1.json"
    for rel, mtime in json.loads(s3.objects.pop(index)).items():
        s3.meta[f"s3://b/archive/orders/{rel}"] = mtime
    full_refresh(tmp_path, config)
    [part] = parts(s3, "s3://b/out/accepted/")
    assert pl.read_parquet(io.BytesIO(s3.objects[part]))["v"].to_list() == ["old"]


def test_1271_a_retry_with_the_same_run_id_keeps_the_mtimes_of_files_archived_before_the_failure(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Dagster reuses a run id: the retry's index must add to the first attempt's, not replace it."""
    config = ARCHIVE.replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    config = config.replace(
        "        - {name: id, type: int64}\n",
        "        - {name: id, type: int64}\n        - {name: v, type: string}\n      unique_keys: [[id]]\n",
    )
    s3.now = "2026-10-24T10:00:00Z"
    s3.write("s3://b/in/2026/10/24/ff00/x.csv", b"id,v\n1,old\n")
    s3.now = "2026-10-24T11:00:00Z"
    s3.write("s3://b/in/2026/10/24/a1b2/y.csv", b"id,v\n1,new\n")
    s3.now = "2026-10-24T12:00:00Z"
    real, failed = s3.copy, list[str]()

    def flaky(src_uri: str, dst_uri: str) -> None:
        if src_uri.endswith("/in/2026/10/24/a1b2/y.csv") and not failed:
            failed.append(src_uri)
            raise FloeStorageError("boom")
        real(src_uri, dst_uri)

    monkeypatch.setattr(s3, "copy", flaky)
    with pytest.raises(FloeStorageError):
        go(tmp_path, config)
    go(tmp_path, config)  # the retry, same run id: only `a1b2` is left in the source
    full_refresh(tmp_path, config)
    report = json.loads(s3.objects["s3://b/runs/d/run_r2/d/orders/run.json"])
    assert [f["input_file"].rsplit("/", 1)[1].split("__")[0] for f in report["files"]] == ["x", "y"]  # `ff00` first


def test_1271_the_run_index_key_stays_within_s3s_limit_for_an_archived_key_near_it(tmp_path: Path, s3: MemS3) -> None:
    """A per-file sidecar key (the archived key plus 19 bytes) would pass 1024 bytes; `MemS3.write` rejects a longer key."""
    config = ARCHIVE.replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    config = config.replace(
        "        - {name: id, type: int64}\n",
        "        - {name: id, type: int64}\n        - {name: v, type: string}\n      unique_keys: [[id]]\n",
    )
    batch = "b" * 745
    s3.now = "2026-10-24T10:00:00Z"
    s3.write(f"s3://b/in/2026/10/24/{batch}/{'x' * 200}.csv", b"id,v\n1,old\n")
    s3.now = "2026-10-24T11:00:00Z"
    s3.write(f"s3://b/in/2026/10/24/{batch}c/{'y' * 200}.csv", b"id,v\n1,new\n")
    s3.now = "2026-10-24T12:00:00Z"
    go(tmp_path, config)
    longest = max(len(parse_s3_uri(u)[1]) for u in s3.objects if "/archive/orders/20" in u)
    assert 1006 <= longest <= 1024
    full_refresh(tmp_path, config)
    [part] = parts(s3, "s3://b/out/accepted/")
    assert pl.read_parquet(io.BytesIO(s3.objects[part]))["v"].to_list() == ["old"]


def test_1271_a_long_run_id_keeps_the_run_index_key_within_s3s_limit(tmp_path: Path, s3: MemS3) -> None:
    """Codex: a ~900-byte archive prefix and a 100-character run id. The archived keys fit (their run component is bounded);
    the index key must use the same bounded component, not the raw run id; `MemS3.write` rejects a key over 1024 bytes."""
    prefix = "p" * 880
    config = ARCHIVE.replace("archive: {path: archive/", f"archive: {{path: {prefix}/")
    config = config.replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    s3.write("s3://b/in/2026/10/24/a1b2/x.csv", b"id\n1\n")
    (tmp_path / "config.yml").write_text(config)
    run(tmp_path / "config.yml", parse_config(tmp_path / "config.yml"), run_id="r" * 100)
    [index] = [u for u in s3.objects if "/.floe/source_mtime/" in u]
    archived = [u for u in s3.objects if u.startswith(f"s3://b/{prefix}/orders/20")]
    assert archived and len(parse_s3_uri(index)[1]) < min(len(parse_s3_uri(u)[1]) for u in archived)


def test_d30_an_s3_file_mode_run_starts_after_the_window(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = SINKS.replace("    domain: d\n", "    domain: d\n    incremental_mode: file\n", 1).replace(
        'separator: ","}}', 'separator: ","}, partitioning: {pattern: "{yyyy}/{MM}/{dd}/{batch}", date_column: day}}'
    )
    for day in (20, 23, 24):
        s3.write(f"s3://b/in/2026/10/{day}/a/x.csv", b"id\n1\n")
    go(tmp_path, config)
    s3.write("s3://b/in/2026/10/24/b/x.csv", b"id\n2\n")
    calls: list[tuple[str, str]] = []
    real = s3.list

    def spy(prefix: str, start_after: str = "") -> list[ObjectRef]:
        calls.append((prefix, start_after))
        return real(prefix, start_after)

    monkeypatch.setattr(s3, "list", spy)
    go(tmp_path, config)
    assert ("in/", "in/2026/10/22") in calls
    report = json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert [f["input_file"] for f in report["files"] if f["status"] == "success"] == ["s3://b/in/2026/10/24/b/x.csv"]
    state = json.loads(s3.objects["s3://b/in/.floe/state/d/orders/state.json"])
    assert (len(state["files"]), state["watermark"], state["pruned_before"]) == (3, "2026-10-24", "2026-10-23")


def upload_manifest(
    tmp_path: Path,
    s3: MemS3,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    config: str,
    **edit: object,
) -> None:
    (tmp_path / "config.yml").write_text(config)
    monkeypatch.setattr(sys, "argv", ["floe", "manifest", "generate", "-c", str(tmp_path / "config.yml"), "-o", "-"])
    main()
    s3.write("s3://b/m.json", json.dumps(json.loads(capsys.readouterr().out) | edit).encode())


def test_1003_floe_run_reads_an_s3_manifest_and_writes_its_reports_on_s3(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    upload_manifest(tmp_path, s3, monkeypatch, capsys, CONFIG)
    s3.write("s3://b/in/a.csv", b"id\n1\n2\n")
    # Rust 0.7: a remote `cli` manifest resolves relative paths under the cwd
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["floe", "run", "--manifest", "s3://b/m.json", "--run-id", "r1"])
    assert main() == 0
    assert pl.read_parquet(tmp_path / "out/accepted").height == 2
    summary = json.loads(s3.objects["s3://b/runs/d/run_r1/run.summary.json"])
    assert summary["config"]["path"] == "s3://b/m.json"
    assert json.loads(s3.objects["s3://b/runs/d/run_r1/d/orders/run.json"])["results"]["accepted_total"] == 2


LOCAL = (
    CONFIG.replace("    - {name: lake, type: s3, bucket: b, region: us-east-1}\n", "")
    .replace("storage: lake, ", "")
    .replace("report: {path: runs, storage: lake}", "report: {path: runs}")
)


@pytest.mark.parametrize("storages", [True, False])
def test_1003_run_manifest_api_reads_s3_and_reports_under_an_s3_base_without_a_storage(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], storages: bool
) -> None:
    """No storage names bucket `b`: a synthetic one carries the report; `work_root` beats the cwd."""
    config = (
        LOCAL
        if storages
        else LOCAL.split("domains:")[0].split("storages:")[0] + "domains:" + LOCAL.split("domains:")[1]
    )
    upload_manifest(tmp_path, s3, monkeypatch, capsys, config, report_base_uri="s3://b/runs", work_root=str(tmp_path))
    (tmp_path / "in").mkdir()
    (tmp_path / "in/a.csv").write_text("id\n1\n")
    monkeypatch.chdir(tmp_path.parent)
    out = floe.run_manifest("s3://b/m.json", run_id="r1")
    assert out.summary["run"]["exit_code"] == 0
    assert pl.read_parquet(tmp_path / "out/accepted").height == 1
    assert "s3://b/runs/d/run_r1/run.summary.json" in s3.objects
    assert "s3://b/runs/d/run_r1/d/orders/run.json" in s3.objects


class SlowS3(MemS3):
    """Every `download` takes `delay` seconds; records the peak of concurrent downloads."""

    def __init__(self, delay: float = 0.1, fail: str | None = None) -> None:
        super().__init__()
        self.delay, self.fail, self.peak, self._active = delay, fail, 0, 0
        self._lock = threading.Lock()

    def download(self, uri: str, temp_dir: Path) -> Path:
        with self._lock:
            self._active += 1
            self.peak = max(self.peak, self._active)
        try:
            time.sleep(self.delay)
            if uri == self.fail:
                raise FloeStorageError(f"s3 get object failed: {uri}")
            return super().download(uri, temp_dir)
        finally:
            with self._lock:
                self._active -= 1


def slow_store(monkeypatch: pytest.MonkeyPatch, store: SlowS3, names: str) -> list[str]:
    def client(*_: object) -> SlowS3:
        return store

    monkeypatch.setattr(resolve_module, "S3Client", client, raising=False)
    monkeypatch.setattr(s3_module, "S3Client", client)
    uris = [f"s3://b/in/{n}.csv" for n in names]
    for i, uri in enumerate(uris):
        store.write(uri, f"id\n{i}\n".encode())
    return uris


def test_1102_inputs_are_downloaded_ahead_and_consumed_in_listed_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = SlowS3()
    uris = slow_store(monkeypatch, store, "abcdefghijklmnop")
    events: list[tuple[str, str]] = []
    (tmp_path / "config.yml").write_text(CONFIG)
    start = time.monotonic()
    run(
        tmp_path / "config.yml",
        parse_config(tmp_path / "config.yml"),
        run_id="r1",
        observer=lambda e: events.append((e["event"], e.get("input", ""))) if e["event"].startswith("file_") else None,
    )
    elapsed = time.monotonic() - start
    print(f"1102 wall time for 16 files at 0.1s: {elapsed:.2f}s, peak concurrency {store.peak}")
    assert 1 < store.peak <= 8
    assert events == [(kind, uri) for uri in uris for kind in ("file_started", "file_finished")]
    report = json.loads(store.objects["s3://b/runs/d/run_r1/d/orders/run.json"])
    assert [f["input_file"] for f in report["files"]] == uris
    assert sorted(pl.read_parquet(tmp_path / "out/accepted")["id"].to_list()) == list(range(16))


def test_1102_a_failed_download_raises_when_its_file_comes_up(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = SlowS3(delay=0.02, fail="s3://b/in/c.csv")
    slow_store(monkeypatch, store, "abcd")
    events: list[tuple[str, str]] = []
    (tmp_path / "config.yml").write_text(CONFIG)
    with pytest.raises(FloeStorageError) as err:
        run(
            tmp_path / "config.yml",
            parse_config(tmp_path / "config.yml"),
            run_id="r1",
            observer=lambda e: (
                events.append((e["event"], e.get("input", ""))) if e["event"].startswith("file_") else None
            ),
        )
    assert str(err.value) == "s3 get object failed: s3://b/in/c.csv"
    assert events == [
        ("file_started", "s3://b/in/a.csv"),
        ("file_finished", "s3://b/in/a.csv"),
        ("file_started", "s3://b/in/b.csv"),
        ("file_finished", "s3://b/in/b.csv"),
        ("file_started", "s3://b/in/c.csv"),
    ]


TWO_ENTITIES = CONFIG.replace(
    "report: {path: runs",
    """\
  - name: refunds
    domain: d
    source: {format: csv, path: in2/, storage: lake, options: {header: true, separator: ","}}
    sink:
      accepted: {format: parquet, path: ./out2/accepted}
      rejected: {format: csv, path: ./out2/rejected}
    policy: {severity: reject}
    schema:
      columns:
        - {name: id, type: int64}
report: {path: runs""",
)


def test_1100_two_entities_on_one_s3_storage_build_one_client_per_run(
    tmp_path: Path, s3: MemS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    built: list[object] = []

    def client(*args: object) -> MemS3:
        built.append(args)
        return s3

    monkeypatch.setattr(resolve_module, "S3Client", client, raising=False)
    s3.write("s3://b/in/a.csv", b"id\n1\n")
    s3.write("s3://b/in2/a.csv", b"id\n1\n")
    go(tmp_path, TWO_ENTITIES)
    assert len(built) == 1
    go(tmp_path, TWO_ENTITIES)  # a second run rebuilds: env and credentials are read again
    assert len(built) == 2
