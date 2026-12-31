"""`floe run` on a `source.partitioning` layout (local; S3 is in test_run_s3.py)."""

import json
import os
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from floe.config.parse import parse_config
from floe.errors import FloeRunError
from floe.run import entity as entity_module  # `floe.run` is the public function
from floe.run import incremental as incremental_module
from floe.run import run

CONFIG = """\
version: "0.3"
domains:
  - name: d
entities:
  - name: o
    domain: d
    {mode}
    source:
      format: csv
      path: ./in
      options: {{header: true, separator: ","}}
      partitioning: {{pattern: "{{yyyy}}/{{MM}}/{{dd}}/{{batch}}", date_column: ingest_date, batch_column: batch_id}}
    sink:
      accepted: {{format: parquet, path: ./out/accepted}}
      rejected: {{format: csv, path: ./out/rejected}}
      {archive}
    policy: {{severity: reject}}
    schema:
      primary_key: [id, ingest_date]
      columns:
        - {{name: id, type: int64}}
report: {{path: ./report}}
"""


def put(tmp_path: Path, rel: str, body: str, mtime: int) -> None:
    path = tmp_path / "in" / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    os.utime(path, (mtime, mtime))


def go(tmp_path: Path, mode: str = "", archive: str = "", **kw: Any) -> Any:
    path = tmp_path / "config.yml"
    path.write_text(CONFIG.format(mode=mode, archive=archive))
    return run(path, parse_config(path, {}), **kw)


def report(tmp_path: Path) -> Any:
    return json.loads(max(tmp_path.glob("report/d/run_*/d/o/run.json")).read_text())


def test_two_days_two_batches_load_in_date_then_batch_order(tmp_path: Path) -> None:
    put(tmp_path, "2026/10/25/c3d4/y.csv", "id\n1\n", 300)
    put(tmp_path, "2026/10/24/ff00/x.csv", "id\n2\n", 100)  # earlier batch, though it sorts last by name
    put(tmp_path, "2026/10/24/a1b2/x.csv", "id\n1\n1\n", 200)
    go(tmp_path)
    got = pl.read_parquet(tmp_path / "out/accepted")
    assert got.rows() == [
        (2, date(2026, 10, 24), "ff00"),
        (1, date(2026, 10, 24), "a1b2"),
        (1, date(2026, 10, 25), "c3d4"),
    ]
    assert got.schema == {"id": pl.Int64, "ingest_date": pl.Date, "batch_id": pl.String}
    r = report(tmp_path)
    order = ["2026/10/24/ff00/x.csv", "2026/10/24/a1b2/x.csv", "2026/10/25/c3d4/y.csv"]
    assert [f["input_file"].split("/in/")[1] for f in r["files"]] == order
    assert [u.split("/in/")[1] for u in r["source"]["resolved_inputs"]["files"]] == order
    # the second (1, 2026-10-24) is a primary-key duplicate; (1, 2026-10-25) is not
    assert [f["rejected_count"] for f in r["files"]] == [0, 1, 0]
    mismatch = r["files"][0]["mismatch"]
    assert (mismatch["declared_columns_count"], mismatch["input_columns_count"]) == (
        3,
        1,
    )
    assert mismatch["missing_columns"] == mismatch["extra_columns"] == []


def test_a_file_outside_the_pattern_fails_the_run_before_any_entity_starts(tmp_path: Path) -> None:
    put(tmp_path, "2026/10/24/a1b2/x.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/stray.csv", "id\n1\n", 100)
    events: list[str] = []

    def observe(event: dict[str, Any]) -> None:
        events.append(event["event"])

    with pytest.raises(FloeRunError) as err:
        go(tmp_path, observer=observe)
    assert str(err.value).endswith(
        "/in/2026/10/24/stray.csv does not match source.partitioning.pattern={yyyy}/{MM}/{dd}/{batch}"
    )
    assert "run_started" in events and "entity_started" not in events


@pytest.mark.parametrize("mode", ["archive", "file"])
def test_1920_a_partitioned_overwrite_that_keeps_the_output_leaves_its_files_for_a_retry(
    tmp_path: Path, mode: str
) -> None:
    args = f"incremental_mode: {mode}", "archive: {path: ./arch}" if mode == "archive" else ""
    put(tmp_path, "2026/10/24/a1b2/x.csv", "id\n1\n", 100)
    go(tmp_path, *args)
    put(tmp_path, "2026/10/25/c3d4/y.csv", "id\nx\n", 200)
    put(tmp_path, "2026/10/26/e5f6/z.csv", "id\ny\n", 300)
    assert go(tmp_path, *args).summary["run"]["status"] == "aborted"
    assert pl.read_parquet(tmp_path / "out/accepted")["id"].to_list() == [1]
    put(tmp_path, "2026/10/25/c3d4/y.csv", "id\n2\n", 400)
    assert go(tmp_path, *args).summary["results"]["files_total"] - (mode == "file") == 2
    assert pl.read_parquet(tmp_path / "out/accepted")["id"].to_list() == [2]


def test_d29_archive_keeps_the_partition_path_so_a_full_refresh_rederives_the_date(tmp_path: Path) -> None:
    put(tmp_path, "2026/10/24/a1b2/x.csv", "id\n1\n", 100)
    archive = "archive: {path: ./arch}"
    go(tmp_path, "incremental_mode: archive", archive)
    [archived] = (tmp_path / "arch/o").rglob("*.csv")
    rel = archived.relative_to(tmp_path / "arch/o").as_posix()
    assert rel.startswith("2026/10/24/a1b2/x__run-") and rel.endswith(".csv")
    assert report(tmp_path)["files"][0]["output"]["archived_path"] == str(archived)
    put(tmp_path, "2026/10/25/c3d4/y.csv", "id\n2\n", 200)
    go(tmp_path, "incremental_mode: archive", archive, full_refresh=True)
    got = pl.read_parquet(tmp_path / "out/accepted")
    assert got.rows() == [(1, date(2026, 10, 24), "a1b2"), (2, date(2026, 10, 25), "c3d4")]


def test_1271_a_local_archive_has_no_sidecar_so_a_long_file_name_still_full_refreshes(tmp_path: Path) -> None:
    """A sidecar read would lock `<sidecar>.lock`, past the 255-byte name limit for an archived name this long."""
    name = f"{'x' * 240}.csv"
    put(tmp_path, f"2026/10/24/a1b2/{name}", "id\n1\n", 100)
    archive = "archive: {path: ./arch}"
    go(tmp_path, "incremental_mode: archive", archive)
    [archived] = (tmp_path / "arch/o").rglob("*.csv")
    assert len(archived.name.encode()) > 240
    assert not (tmp_path / "arch/o/.floe").exists()
    go(tmp_path, "incremental_mode: archive", archive, full_refresh=True)
    assert pl.read_parquet(tmp_path / "out/accepted").rows() == [(1, date(2026, 10, 24), "a1b2")]


def test_d29_a_full_refresh_replays_archived_files_in_their_first_order(tmp_path: Path) -> None:
    """`x.csv` loads before `x0.csv`, though `x0__run-…` sorts before `x__run-…`: the first duplicate key wins both times."""
    put(tmp_path, "2026/10/24/a1b2/x.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/a1b2/x0.csv", "id\n1\n", 100)
    archive = "archive: {path: ./arch}"
    go(tmp_path, "incremental_mode: archive", archive)
    assert [f["rejected_count"] for f in report(tmp_path)["files"]] == [0, 1]
    go(tmp_path, "incremental_mode: archive", archive, full_refresh=True)
    names = [f["input_file"].rsplit("/", 1)[1].split("__run-")[0] for f in report(tmp_path)["files"]]
    assert names == ["x", "x0"]


def test_d29_a_source_name_like_an_archived_one_keeps_its_name_order(tmp_path: Path) -> None:
    put(tmp_path, "2026/10/24/a1b2/x__run-a__src-0123456789abcdef.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/a1b2/x0.csv", "id\n1\n", 100)
    go(tmp_path)
    names = [f["input_file"].rsplit("/", 1)[1] for f in report(tmp_path)["files"]]
    assert names == ["x0.csv", "x__run-a__src-0123456789abcdef.csv"]


def test_d29_a_full_refresh_strips_only_the_archive_suffix(tmp_path: Path) -> None:
    """An original name that already holds `__run-…__src-…` keeps it: the replay order is the first run's."""
    put(tmp_path, "2026/10/24/a1b2/x__run-a__src-0123456789abcdef.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/a1b2/x0.csv", "id\n1\n", 100)
    archive = "archive: {path: ./arch}"
    go(tmp_path, "incremental_mode: archive", archive)
    go(tmp_path, "incremental_mode: archive", archive, full_refresh=True)
    names = [f["input_file"].rsplit("/", 1)[1] for f in report(tmp_path)["files"]]
    assert names[0].startswith("x0__run-")
    assert names[1].startswith("x__run-a__src-0123456789abcdef__run-")


def test_d29_without_partitioning_the_archive_stays_flat(tmp_path: Path) -> None:
    (tmp_path / "in").mkdir()
    (tmp_path / "in/x.csv").write_text("id\n1\n")
    path = tmp_path / "config.yml"
    text = CONFIG.format(mode="incremental_mode: archive", archive="archive: {path: ./arch}")
    path.write_text(
        "\n".join(line for line in text.splitlines() if "partitioning:" not in line).replace(
            "primary_key: [id, ingest_date]", "primary_key: [id]"
        )
    )
    run(path, parse_config(path, {}))
    assert [p.parent for p in (tmp_path / "arch").rglob("*.csv")] == [tmp_path / "arch/o"]


def test_derived_columns_never_name_headerless_csv_fields(tmp_path: Path) -> None:
    """An extra field of a headerless file stays an extra column; it is not taken for `ingest_date`."""
    put(tmp_path, "2026/10/24/a1b2/x.csv", "1,unexpected\n", 100)
    path = tmp_path / "config.yml"
    text = CONFIG.format(mode="", archive="").replace("header: true", "header: false")
    path.write_text(
        text.replace("      primary_key:", "      mismatch: {extra_columns: reject_file}\n      primary_key:")
    )
    run(path, parse_config(path, {}))
    (f,) = report(tmp_path)["files"]
    assert (f["status"], f["mismatch"]["extra_columns"]) == (
        "rejected",
        ["extra_column_2"],
    )


XML = """\
version: "0.3"
entities:
  - name: o
    source:
      format: xml
      path: ./in
      options: {row_tag: row}
      partitioning: {pattern: "{yyyy}/{MM}/{dd}", date_column: ingest.date}
    sink: {accepted: {format: parquet, path: ./out/accepted}, rejected: {format: csv, path: ./out/rejected}}
    policy: {severity: reject}
    schema: {columns: [{name: id, type: int64}]}
report: {path: ./report}
"""


def test_an_xml_derived_column_is_declared_whatever_its_name(tmp_path: Path) -> None:
    """A derived name is an output column, not an XML selector: `ingest.date` is not taken for a nested one."""
    put(tmp_path, "2026/10/24/x.xml", "<root><row><id>1</id></row></root>", 100)
    path = tmp_path / "config.yml"
    path.write_text(XML)
    run(path, parse_config(path, {}))
    assert pl.read_parquet(tmp_path / "out/accepted").rows() == [(1, date(2026, 10, 24))]


@pytest.mark.parametrize(("extra", "status"), [("ignore", "success"), ("reject_file", "rejected")])
def test_a_file_column_named_like_the_normalised_derived_column(tmp_path: Path, extra: str, status: str) -> None:
    """The derived column comes from the path; the file's own `ingest_date` is an extra column, per policy."""
    put(tmp_path, "2026/10/24/a1b2/x.csv", "id,ingest_date\n1,1999-01-01\n", 100)
    text = CONFIG.format(mode="", archive="").replace("date_column: ingest_date", "date_column: IngestDate")
    text = text.replace(
        "primary_key: [id, ingest_date]",
        f"normalize_columns: {{enabled: true, strategy: snake_case}}\n      mismatch: {{extra_columns: {extra}}}",
    )
    path = tmp_path / "config.yml"
    path.write_text(text)
    run(path, parse_config(path, {}))
    (f,) = report(tmp_path)["files"]
    assert (f["status"], f["mismatch"]["extra_columns"]) == (status, ["ingest_date"])
    assert (f["mismatch"]["declared_columns_count"], f["mismatch"]["input_columns_count"]) == (3, 2)
    if status == "success":
        got = pl.read_parquet(tmp_path / "out/accepted")
        assert got.rows() == [(1, date(2026, 10, 24), "a1b2")]
        assert got.columns == ["id", "IngestDate", "batch_id"]


def state_of(tmp_path: Path) -> Any:
    [path] = (tmp_path / "in/.floe").rglob("state.json")
    return json.loads(path.read_text())


def test_d30_file_mode_lists_from_the_watermark_minus_lookback(tmp_path: Path) -> None:
    for day in range(1, 25):
        put(tmp_path, f"2026/10/{day:02d}/b{day:02d}/x.csv", f"id\n{day}\n", 100 + day)
    go(tmp_path, "incremental_mode: file")
    assert state_of(tmp_path)["watermark"] == "2026-10-24"
    put(tmp_path, "2026/10/24/c3d4/y.csv", "id\n99\n", 200)  # a second batch on the last day
    put(tmp_path, "2026/10/05/stray.csv", "id\n1\n", 200)  # never walked: it would fail the pattern
    events: list[dict[str, Any]] = []
    go(tmp_path, "incremental_mode: file", observer=events.append)
    r = report(tmp_path)
    listed = [u.split("/in/")[1] for u in r["source"]["resolved_inputs"]["files"]]
    assert listed == ["2026/10/23/b23/x.csv", "2026/10/24/b24/x.csv", "2026/10/24/c3d4/y.csv"]
    assert [f["status"] for f in r["files"]] == ["skipped", "skipped", "success"]
    state = state_of(tmp_path)
    assert len(state["files"]) == 3  # entries before the window are pruned
    assert (state["watermark"], state["pruned_before"]) == ("2026-10-24", "2026-10-23")
    [warn] = [e for e in events if e["event"] == "log"]
    assert (warn["log_level"], warn["entity"]) == ("warn", "o")
    assert "dates from 2026-10-23 (watermark 2026-10-24, lookback_days 1)" in warn["message"]


def test_d30_a_late_file_waits_for_a_full_refresh(tmp_path: Path) -> None:
    put(tmp_path, "2026/10/23/a/x.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/a/x.csv", "id\n2\n", 100)
    go(tmp_path, "incremental_mode: file")
    put(tmp_path, "2026/10/20/late/x.csv", "id\n3\n", 200)
    go(tmp_path, "incremental_mode: file")
    assert {f["status"] for f in report(tmp_path)["files"]} == {"skipped"}
    go(tmp_path, "incremental_mode: file", full_refresh=True)
    assert sorted(pl.read_parquet(tmp_path / "out/accepted")["id"]) == [1, 2, 3]
    assert state_of(tmp_path)["watermark"] == "2026-10-24"


def test_d30_a_claim_holds_the_window_open(tmp_path: Path) -> None:
    """A crashed run's claim on an older day keeps that day listed, so its files are retried, not lost."""
    put(tmp_path, "2026/10/24/a/x.csv", "id\n1\n", 100)
    go(tmp_path, "incremental_mode: file")
    [path] = (tmp_path / "in/.floe").rglob("state.json")
    state = json.loads(path.read_text())
    put(tmp_path, "2026/10/10/dead/x.csv", "id\n2\n", 100)
    dead = f"local://{tmp_path}/in/2026/10/10/dead/x.csv"
    state["claims"][dead] = {
        "run_id": "dead",
        "acquired_at": "2026-01-01T00:00:00Z",
        "expires_at": "2026-01-01T01:00:00Z",
    }
    path.write_text(json.dumps(state))
    go(tmp_path, "incremental_mode: file")
    assert [f["input_file"] for f in report(tmp_path)["files"] if f["status"] == "success"] == [dead]


def boom(*_: object) -> None:
    raise FloeRunError("boom")


def test_d30_a_failed_run_keeps_an_older_day_listed_for_its_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run holding the window open fails and releases; its released claim, expired, still holds it open."""
    put(tmp_path, "2026/10/24/a/x.csv", "id\n1\n", 100)
    go(tmp_path, "incremental_mode: file")
    [path] = (tmp_path / "in/.floe").rglob("state.json")
    state = json.loads(path.read_text())
    put(tmp_path, "2026/10/10/old/x.csv", "id\n2\n", 100)
    old = f"local://{tmp_path}/in/2026/10/10/old/x.csv"
    state["claims"][old] = {
        "run_id": "dead",
        "acquired_at": "2026-01-01T00:00:00Z",
        "expires_at": "2026-01-01T01:00:00Z",
    }
    path.write_text(json.dumps(state))
    with monkeypatch.context() as m:
        m.setattr(entity_module, "run_file", boom)
        with pytest.raises(FloeRunError, match="boom"):
            go(tmp_path, "incremental_mode: file")
    go(tmp_path, "incremental_mode: file")
    assert [f["input_file"] for f in report(tmp_path)["files"] if f["status"] == "success"] == [old]


def test_d30_a_failed_full_refresh_keeps_a_dead_claim_for_its_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The refresh's claims are dropped and the dead run's claim it replaced comes back, so its file is retried;
    `pruned_before` stays, so the pruned days and a late file before it are not listed again."""
    put(tmp_path, "2026/10/20/a/x.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/a/x.csv", "id\n2\n", 100)
    go(tmp_path, "incremental_mode: file")
    [path] = (tmp_path / "in/.floe").rglob("state.json")
    state = json.loads(path.read_text())
    put(tmp_path, "2026/10/23/dead/x.csv", "id\n3\n", 100)
    put(tmp_path, "2026/10/10/late/x.csv", "id\n4\n", 100)
    dead = f"local://{tmp_path}/in/2026/10/23/dead/x.csv"
    state["claims"][dead] = {
        "run_id": "dead",
        "acquired_at": "2026-01-01T00:00:00Z",
        "expires_at": "2026-01-01T01:00:00Z",
    }
    path.write_text(json.dumps(state))
    with monkeypatch.context() as m:
        m.setattr(entity_module, "run_file", boom)
        with pytest.raises(FloeRunError, match="boom"):
            go(tmp_path, "incremental_mode: file", full_refresh=True)
    state = state_of(tmp_path)
    assert ("watermark" not in state, state["pruned_before"], state["claims"][dead]["run_id"]) == (
        True,
        "2026-10-23",
        "dead",
    )
    go(tmp_path, "incremental_mode: file")
    r = report(tmp_path)
    assert [(f["input_file"].split("/in/")[1], f["status"]) for f in r["files"]] == [
        ("2026/10/24/a/x.csv", "skipped"),
        ("2026/10/23/dead/x.csv", "success"),
    ]


def test_d30_raising_lookback_days_after_pruning_does_not_reingest(
    tmp_path: Path,
) -> None:
    """10-20's entry is pruned; the window never starts before `pruned_before`, so it is not listed again."""
    put(tmp_path, "2026/10/20/a/x.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/a/x.csv", "id\n2\n", 100)
    go(tmp_path, "incremental_mode: file")
    state = state_of(tmp_path)
    assert ([u.split("/in/")[1] for u in state["files"]], state["pruned_before"]) == (
        ["2026/10/24/a/x.csv"],
        "2026-10-23",
    )
    path = tmp_path / "config.yml"
    path.write_text(path.read_text().replace("batch_column: batch_id}", "batch_column: batch_id, lookback_days: 7}"))
    run(path, parse_config(path, {}))
    r = report(tmp_path)
    assert [u.split("/in/")[1] for u in r["source"]["resolved_inputs"]["files"]] == ["2026/10/24/a/x.csv"]
    assert [f["status"] for f in r["files"]] == ["skipped"]


def test_949_a_run_that_listed_before_another_pruned_does_not_reingest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another run moves `pruned_before` past an input between this run's listing and its claim: the claim drops it."""
    put(tmp_path, "2026/10/20/a/x.csv", "id\n1\n", 100)
    put(tmp_path, "2026/10/24/a/x.csv", "id\n2\n", 100)
    go(tmp_path, "incremental_mode: file")  # 10-20's entry is pruned, `pruned_before` is 10-23
    [path] = (tmp_path / "in/.floe").rglob("state.json")
    pruned = path.read_text()
    state = json.loads(pruned)
    # the state this run lists from: its window holds 10-20
    state["watermark"], state["pruned_before"] = "2026-10-21", "2026-10-20"
    path.write_text(json.dumps(state))
    real = incremental_module.claim_inputs

    def raced(*args: Any) -> Any:
        path.write_text(pruned)  # the other run's promote lands
        return real(*args)

    monkeypatch.setattr(incremental_module, "claim_inputs", raced)
    go(tmp_path, "incremental_mode: file")
    r = report(tmp_path)
    assert "2026/10/20/a/x.csv" in str(r["source"]["resolved_inputs"]["files"])
    assert [f["status"] for f in r["files"]] == ["skipped"]


def test_d30_a_nested_glob_override_keeps_its_meaning(tmp_path: Path) -> None:
    put(tmp_path, "2026/10/24/a/x.csv", "id\n1\n", 100)
    path = tmp_path / "config.yml"
    path.write_text(
        CONFIG.format(mode="incremental_mode: file", archive="").replace(
            'separator: ","}', 'separator: ",", glob: "2026/**/*.csv"}'
        )
    )
    run(path, parse_config(path, {}))
    put(tmp_path, "2026/10/24/b/x.csv", "id\n2\n", 200)
    run(path, parse_config(path, {}))
    assert [f["status"] for f in report(tmp_path)["files"]] == ["skipped", "success"]


def test_1665_a_stale_window_from_another_source_root_fails_closed(tmp_path: Path) -> None:
    """Another source's watermark would list none of the older files: the run fails instead of skipping them."""
    put(tmp_path, "2026/10/24/a/x.csv", "id\n1\n", 100)
    mode = "incremental_mode: file\n    state: {path: ./shared.json}"
    go(tmp_path, mode)
    before = (tmp_path / "shared.json").read_bytes()
    older = tmp_path / "other/2026/10/01/a/x.csv"
    older.parent.mkdir(parents=True)
    older.write_text("id\n2\n")
    path = tmp_path / "config.yml"
    path.write_text(CONFIG.format(mode=mode, archive="").replace("path: ./in", "path: ./other"))
    with pytest.raises(FloeRunError, match="incremental state is bound to"):
        run(path, parse_config(path, {}))
    assert (tmp_path / "shared.json").read_bytes() == before


def test_1665_a_refresh_to_another_source_drops_the_old_sources_cutoff(tmp_path: Path) -> None:
    """The old source pruned before 10-29; the new one's window starts at 10-23, so a late 10-24 batch is listed."""
    put(tmp_path, "2026/10/30/a/x.csv", "id\n1\n", 100)
    mode = "incremental_mode: file\n    state: {path: ./shared.json}"
    go(tmp_path, mode)
    assert json.loads((tmp_path / "shared.json").read_text())["pruned_before"] == "2026-10-29"
    newer = tmp_path / "other/2026/10/24/a/x.csv"
    newer.parent.mkdir(parents=True)
    newer.write_text("id\n2\n")
    path = tmp_path / "config.yml"
    path.write_text(CONFIG.format(mode=mode, archive="").replace("path: ./in", "path: ./other"))
    run(path, parse_config(path, {}), full_refresh=True)
    assert json.loads((tmp_path / "shared.json").read_text())["pruned_before"] == "2026-10-23"
    late = tmp_path / "other/2026/10/24/b/x.csv"
    late.parent.mkdir(parents=True)
    late.write_text("id\n3\n")
    run(path, parse_config(path, {}))
    assert [(f["input_file"].split("/other/")[1], f["status"]) for f in report(tmp_path)["files"]] == [
        ("2026/10/24/a/x.csv", "skipped"),
        ("2026/10/24/b/x.csv", "success"),
    ]
