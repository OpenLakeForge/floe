"""`floe run --local <dir>`: an S3/Iceberg config run against a local sample, offline, writing only under `<dir>` (#1512)."""

import json
import socket
import sys
from pathlib import Path
from typing import Any

import pytest

from floe._cli import EX_USAGE, main

REMOTE = """\
version: "0.3"
storages:
  default: lake
  definitions:
    - {name: lake, type: s3, bucket: warehouse, prefix: floe, region: us-east-1}
catalogs:
  default: polaris
  definitions:
    - {name: polaris, type: rest, uri: "http://polaris.invalid", warehouse: w}
lineage: {url: "http://lineage.invalid", namespace: n}
domains:
  - name: sales
entities:
  - name: orders
    domain: sales
    incremental_mode: file
    source: {format: csv, path: in/, options: {header: true, separator: ","}}
    sink:
      write_mode: merge_scd2
      accepted:
        format: iceberg
        path: tables/orders
        iceberg: {catalog: polaris}
        merge: {scd2: {current_flag_column: is_current}}
      rejected: {format: iceberg, path: tables/rejected, iceberg: {catalog: polaris}}
    policy: {severity: reject}
    schema:
      schema_evolution: {mode: add_columns}
      primary_key: [id]
      columns:
        - {name: id, type: int64, nullable: false}
        - {name: name, type: string}
report: {path: runs}
"""
HAND_CONVERTED = """\
version: "0.3"
domains:
  - name: sales
entities:
  - name: orders
    domain: sales
    source: {format: csv, path: sample.csv, options: {header: true, separator: ","}}
    sink:
      accepted: {format: parquet, path: hand/accepted}
      rejected: {format: csv, path: hand/rejected}
    policy: {severity: reject}
    schema:
      primary_key: [id]
      columns:
        - {name: id, type: int64, nullable: false}
        - {name: name, type: string}
report: {path: hand/report}
"""


def floe(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["floe", "run", *args, "--run-id", "r"])
    return main()


def files(root: Path) -> dict[Path, bytes]:
    return {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}


def entity_report(base: Path) -> dict[str, Any]:
    return json.loads((base / "sales/run_r/sales/orders/run.json").read_text())


def test_an_s3_iceberg_merge_scd2_config_runs_offline_and_writes_only_under_the_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    work, out = tmp_path / "work", tmp_path / "out"
    work.mkdir()
    (work / "config.yml").write_text(REMOTE)
    (work / "sample.csv").write_text("id,name\n1,a\nx,b\n2,c\n")
    before = files(work)

    def offline(*_: object) -> None:
        raise AssertionError("network access in a local run")

    monkeypatch.setattr(socket.socket, "connect", offline)
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "-c", "config.yml", "--local", str(out), "--input", "sample.csv") == 0  # fmt: skip
    assert files(work) == before
    assert {p.relative_to(out).parts[0] for p in files(out)} == {"report", "sales.orders"}  # fmt: skip
    err = capsys.readouterr().err
    assert "Local run: sales.orders: merge_scd2 → overwrite: merge behaviour not tested\n" in err  # fmt: skip
    summary = json.loads((out / "report/sales/run_r/run.summary.json").read_text())
    assert summary["local"]["dropped"] == [
        f"storages dropped: every path is local, outputs under {out}",
        "lineage dropped: no lineage event is posted",
        "sales.orders: merge_scd2 → overwrite: merge behaviour not tested",
        "sales.orders: sink.accepted.format iceberg → parquet",
        "sales.orders: sink.accepted.iceberg dropped",
        "sales.orders: sink.accepted.merge dropped",
        "sales.orders: sink.rejected.format iceberg → csv",
        "sales.orders: schema.schema_evolution dropped: schema evolution not tested",
    ]
    assert summary["results"]["accepted_total"] == 2
    monkeypatch.undo()  # the hand-converted run, for the same rules
    (work / "hand.yml").write_text(HAND_CONVERTED)
    assert floe(monkeypatch, "-c", str(work / "hand.yml")) == 0
    hand, got = entity_report(work / "hand/report"), entity_report(out / "report")
    assert [f["validation"]["rules"] for f in got["files"]] == [f["validation"]["rules"] for f in hand["files"]]  # fmt: skip
    assert "local" not in json.loads((work / "hand/report/sales/run_r/run.summary.json").read_text())  # fmt: skip


def test_input_requires_local(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:  # fmt: skip
    with pytest.raises(SystemExit) as exit_:
        floe(monkeypatch, "-c", "config.yml", "--input", "sample.csv")
    assert exit_.value.code == EX_USAGE
    assert "floe: error: argument --input: requires --local\n" in capsys.readouterr().err  # fmt: skip


def test_a_recursive_source_still_skips_its_archive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:  # fmt: skip
    archived = HAND_CONVERTED.replace("path: sample.csv, options: {", "path: in, options: {recursive: true, ").replace(
        "      rejected:", "      archive: {path: in/archive}\n      rejected:"
    )  # fmt: skip
    (tmp_path / "in/archive").mkdir(parents=True)
    (tmp_path / "config.yml").write_text(archived)
    (tmp_path / "in/new.csv").write_text("id,name\n1,a\n")
    (tmp_path / "in/archive/old.csv").write_text("id,name\n2,b\n")
    assert floe(monkeypatch, "-c", str(tmp_path / "config.yml"), "--local", str(tmp_path / "out")) == 0  # fmt: skip
    report = entity_report(tmp_path / "out/report")
    assert [Path(f["input_file"]).name for f in report["files"]] == ["new.csv"]


def test_a_remote_archive_needs_no_exclusion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:  # fmt: skip
    remote = REMOTE.replace("incremental_mode: file", "incremental_mode: archive").replace(
        "      rejected:", "      archive: {path: \"s3://warehouse/floe/in/archive\"}\n      rejected:"
    )  # fmt: skip
    (tmp_path / "config.yml").write_text(remote)
    (tmp_path / "sample.csv").write_text("id,name\n1,a\n")
    monkeypatch.chdir(tmp_path)
    assert floe(monkeypatch, "-c", "config.yml", "--local", str(tmp_path / "out"), "--input", "sample.csv") == 0  # fmt: skip
