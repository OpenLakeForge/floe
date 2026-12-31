"""Incremental `file` mode in `run_entity`: skip, release, state location, renewal."""

import json
import time
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from floe.config.parse import parse_config
from floe.errors import FloeConfigError, FloeRunError
from floe.report.summary import entity_outcome
from floe.run import entity as entity_module  # `floe.run` is the public function
from floe.run import incremental as incremental_module
from floe.run import prepare as prepare_module
from floe.run import run
from floe.run import sinks as sinks_module
from floe.run.entity import EntityRun, run_entity
from floe.run.events import Emitter
from floe.run.incremental import Incremental
from floe.state import reset
from floe.storage.inputs import InputFile
from floe.storage.local import LocalClient

CONFIG = """\
version: "0.3"
domains:
  - name: d
entities:
  - name: orders
    domain: d
    incremental_mode: {mode}
    {state}
    source: {{format: csv, path: {src}, options: {{header: true, separator: ","}}}}
    sink:
      accepted: {{format: parquet, path: ./out/accepted}}
      rejected: {{format: csv, path: ./out/rejected}}
    policy: {{severity: {severity}}}
    schema:
      columns:
        - {{name: id, type: int64}}
report: {{path: ./report}}
"""


def setup(
    tmp_path: Path,
    mode: str = "file",
    severity: str = "reject",
    src: str = "./in",
    state: str = "",
) -> Any:
    (tmp_path / "in").mkdir(exist_ok=True)
    (tmp_path / "in" / "orders.csv").write_text("id\n1\n2\n")
    (tmp_path / "config.yml").write_text(CONFIG.format(mode=mode, severity=severity, src=src, state=state))
    return parse_config(tmp_path / "config.yml").entities[0]


def go(entity: Any, tmp_path: Path, run_id: str) -> EntityRun:
    return run_entity(entity, tmp_path, "0.3", emit=Emitter(None, run_id))


def state(tmp_path: Path) -> dict[str, Any]:
    return json.loads((tmp_path / "in/.floe/state/d/orders/state.json").read_text())


def test_second_run_skips_the_ingested_file(tmp_path: Path) -> None:
    entity = setup(tmp_path)
    first = go(entity, tmp_path, "r1").report
    assert first["results"]["files_skipped"] == 0
    second = go(entity, tmp_path, "r2").report
    assert second["results"]["files_skipped"] == 1
    assert second["files"][0]["status"] == "skipped"
    assert second["files"][0]["skip_reason"] == "already_ingested"
    assert second["accepted_output"]["files_written"] == 0
    assert list(state(tmp_path)["files"]) == [first["files"][0]["input_file"]]


def test_failed_run_releases_its_claims(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    entity = setup(tmp_path)

    def boom(*_: Any) -> None:
        raise FloeRunError("boom")

    monkeypatch.setattr(entity_module, "run_file", boom)
    with pytest.raises(FloeRunError):
        go(entity, tmp_path, "r1")
    assert (state(tmp_path)["files"], state(tmp_path)["claims"]) == ({}, {})
    monkeypatch.undo()
    assert go(entity, tmp_path, "r2").report["results"]["files_skipped"] == 0


def test_a_failure_after_the_sink_commit_promotes_the_written_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Once the rows are in the sink, a later failure must not release the claims (a rerun would append them again)."""
    setup(tmp_path)
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("    sink:", "    sink:\n      write_mode: append"))
    entity = parse_config(config).entities[0]

    def boom(*_: Any, **__: Any) -> None:
        raise FloeRunError("report failed")

    monkeypatch.setattr(entity_module, "build_report", boom)
    with pytest.raises(FloeRunError, match="report failed"):
        go(entity, tmp_path, "r1")
    after = state(tmp_path)
    assert list(after["files"]) == [f"local://{tmp_path / 'in/orders.csv'}"]
    assert after["claims"] == {}
    parts = sorted((tmp_path / "out/accepted").iterdir())
    monkeypatch.undo()
    rerun = go(entity, tmp_path, "r2").report
    assert rerun["results"]["files_skipped"] == 1
    assert sorted((tmp_path / "out/accepted").iterdir()) == parts


def test_aborted_run_releases_its_claims(tmp_path: Path) -> None:
    entity = setup(tmp_path, severity="abort")
    (tmp_path / "in/orders.csv").write_text("id\nx\n")
    assert go(entity, tmp_path, "r1").aborted
    assert (state(tmp_path)["files"], state(tmp_path)["claims"]) == ({}, {})
    assert go(entity, tmp_path, "r2").report["results"]["files_skipped"] == 0


@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_an_abort_promotes_the_files_written_before_it(tmp_path: Path, mode: str) -> None:
    """a's rows are written before b aborts; once b is fixed, the rerun holds a's rows once.

    `append` promotes a, so the rerun skips it; `overwrite` releases a, so the rerun rebuilds from both.
    """
    setup(tmp_path, severity="abort")
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("    sink:", f"    sink:\n      write_mode: {mode}"))
    entity = parse_config(config).entities[0]
    (tmp_path / "in/orders.csv").unlink()
    (tmp_path / "in/a.csv").write_text("id\n1\n2\n")
    (tmp_path / "in/b.csv").write_text("id\nx\n")
    assert go(entity, tmp_path, "r1").aborted
    promoted = [f"local://{tmp_path / 'in/a.csv'}"] if mode == "append" else []
    if promoted:
        assert state(tmp_path)["files"].keys() == set(promoted)
        assert state(tmp_path)["claims"] == {}
    else:
        assert (state(tmp_path)["files"], state(tmp_path)["claims"]) == ({}, {})
    (tmp_path / "in/b.csv").write_text("id\n3\n")
    rerun = go(entity, tmp_path, "r2").report
    skipped = ["already_ingested"] if promoted else [None]
    assert [f.get("skip_reason") for f in rerun["files"]] == [*skipped, None]
    accepted = pl.read_parquet(tmp_path / "out/accepted/*.parquet")
    assert sorted(accepted["id"].to_list()) == [1, 2, 3]


def archiving(tmp_path: Path, mode: str) -> Path:
    setup(tmp_path, mode="archive", severity="abort")
    (tmp_path / "in/orders.csv").unlink()
    config = tmp_path / "config.yml"
    text = config.read_text().replace("    sink:", f"    sink:\n      write_mode: {mode}")
    config.write_text(text.replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))
    return config


def names(directory: Path) -> list[str]:
    return sorted(p.name.split("__")[0].removesuffix(".csv") for p in directory.rglob("*.csv"))


@pytest.mark.parametrize(("mode", "moved"), [("append", ["a"]), ("overwrite", [])])
def test_1933_an_abort_leaves_in_the_source_what_the_retry_must_read(
    tmp_path: Path, mode: str, moved: list[str]
) -> None:
    """`append` holds a's rows, so a is archived; the retry of an `overwrite` rebuilds the output, so it needs a too."""
    entity = parse_config(archiving(tmp_path, mode)).entities[0]
    for name, text in (("a", "id\n1\n"), ("b", "id\nx\n"), ("c", "id\n3\n")):
        (tmp_path / f"in/{name}.csv").write_text(text)
    first = go(entity, tmp_path, "r1")
    assert first.aborted
    assert (names(tmp_path / "arch"), names(tmp_path / "in")) == (moved, [n for n in "abc" if n not in moved])
    assert [f["output"]["archived_path"] is not None for f in first.report["files"]] == [bool(moved), False]
    (tmp_path / "in/b.csv").write_text("id\n2\n")
    assert not go(entity, tmp_path, "r2").aborted
    assert sorted(pl.read_parquet(tmp_path / "out/accepted/*.parquet")["id"].to_list()) == [1, 2, 3]
    assert (names(tmp_path / "arch"), names(tmp_path / "in")) == (["a", "b", "c"], [])


@pytest.mark.parametrize("retry_refresh", [False, True])
def test_1933_an_aborted_full_refresh_archives_the_files_it_wrote(tmp_path: Path, retry_refresh: bool) -> None:
    """It writes an `append` as an overwrite, but a refresh reads the archive too: either retry holds every row once."""
    config = archiving(tmp_path, "append")
    (tmp_path / "in/a.csv").write_text("id\n1\n")
    run(config, parse_config(config))
    (tmp_path / "in/b.csv").write_text("id\n2\n")
    (tmp_path / "in/c.csv").write_text("id\nx\n")
    assert run(config, parse_config(config), full_refresh=True).summary["run"]["status"] == "aborted"
    assert (names(tmp_path / "arch"), names(tmp_path / "in")) == (["a", "b"], ["c"])
    (tmp_path / "in/c.csv").write_text("id\n3\n")
    run(config, parse_config(config), full_refresh=retry_refresh)
    assert sorted(pl.read_parquet(tmp_path / "out/accepted/*.parquet")["id"].to_list()) == [1, 2, 3]


def test_on_changed_file_fail_fails_the_changed_file_and_promotes_the_others(tmp_path: Path) -> None:
    """#1367: the changed file is `failed` unread, so the entity fails; the new file's rows are written, so it is promoted."""
    setup(tmp_path, state="incremental: {on_changed_file: fail}")
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("    sink:", "    sink:\n      write_mode: append"))
    entity = parse_config(config).entities[0]
    go(entity, tmp_path, "r1")
    recorded = state(tmp_path)["files"]
    (tmp_path / "in/orders.csv").write_text("id\n1\n2\n3\n")
    (tmp_path / "in/new.csv").write_text("id\n4\n")
    report = go(entity, tmp_path, "r2").report
    changed, new = (next(f for f in report["files"] if f["input_file"].endswith(n)) for n in ("orders.csv", "new.csv"))
    assert (changed["status"], changed["skip_reason"]) == ("failed", "already_ingested_changed")
    assert changed["mismatch"]["warning"].startswith(
        "entity.name=orders incremental.on_changed_file=fail previously ingested file changed: "
    )
    assert (changed["validation"]["errors"], changed["validation"]["warnings"]) == (
        1,
        0,
    )
    assert new["status"] == "success"
    assert report["results"]["errors_total"] == 1
    assert entity_outcome(report) == ("failed", 1)
    files = state(tmp_path)["files"]
    assert files[changed["input_file"]] == recorded[changed["input_file"]]
    assert new["input_file"] in files and state(tmp_path)["claims"] == {}


@pytest.mark.parametrize(
    ("src", "expected"),
    [
        ("./in", "in/.floe/state/d/orders/state.json"),
        ("./in/orders.csv", "in/.floe/state/d/orders/state.json"),
        ("./in/*.csv", "in/.floe/state/d/orders/state.json"),
        ("in/sub/*.csv", "in/sub/.floe/state/d/orders/state.json"),
        ("./*.csv", ".floe/state/d/orders/state.json"),
    ],
)
def test_default_state_location(tmp_path: Path, src: str, expected: str) -> None:
    entity = setup(tmp_path, src=src)
    assert incremental_module.state_uri(entity, tmp_path)[0] == f"local://{tmp_path / expected}"


def test_state_path_is_local_and_relative_to_the_config(tmp_path: Path) -> None:
    entity = setup(tmp_path, state="state: {path: s/x.json}")
    assert incremental_module.state_uri(entity, tmp_path)[0] == f"local://{tmp_path / 's/x.json'}"
    remote = setup(tmp_path, state="state: {path: 's3://b/x.json'}")
    with pytest.raises(FloeConfigError, match="must be a local path"):
        incremental_module.state_uri(remote, tmp_path)


def test_claims_are_renewed_while_the_entity_runs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    entity = setup(tmp_path)
    renewed: list[str] = []

    def fake_renew(_client: object, _uri: str, run_id: str, _claimed: object, held: object = ()) -> list[str]:
        renewed.append(run_id)
        return []

    monkeypatch.setattr(incremental_module, "RENEW_INTERVAL_S", 0.01)
    monkeypatch.setattr(incremental_module, "renew", fake_renew)
    real = entity_module.run_file

    def slow(*a: Any) -> Any:
        time.sleep(0.2)
        return real(*a)

    monkeypatch.setattr(entity_module, "run_file", slow)
    go(entity, tmp_path, "r1")
    assert set(renewed) == {"r1"}


def test_state_files_are_never_inputs_on_a_repeated_recursive_run(
    tmp_path: Path,
) -> None:
    """With a recursive `*` the default state under `.floe/` must not be read as an input."""
    entity = setup(tmp_path, src="./in/**/*")
    (tmp_path / "in/orders.csv").write_text("id\n1\n")
    go(entity, tmp_path, "r1")
    assert (tmp_path / "in/.floe/state/d/orders/state.json").exists()
    second = go(entity, tmp_path, "r2").report
    assert [f["status"] for f in second["files"]] == ["skipped"]
    assert all(".floe" not in f for f in second["source"]["resolved_inputs"]["files"])


def test_full_refresh_reprocesses_and_resets_the_state(tmp_path: Path) -> None:
    """Rust `claim_all` + `promote_full_refresh`: nothing is skipped and the state holds only this run's files."""
    setup(tmp_path)
    (tmp_path / "in/old.csv").write_text("id\n9\n")
    config = tmp_path / "config.yml"
    run(config, parse_config(config))
    (tmp_path / "in/old.csv").unlink()
    out = run(config, parse_config(config), full_refresh=True).summary
    assert out["results"]["files_total"] == 1 and out["results"]["files_skipped"] == 0
    assert [Path(u).name for u in state(tmp_path)["files"]] == ["orders.csv"]
    assert state(tmp_path)["claims"] == {}
    assert run(config, parse_config(config)).summary["results"]["files_skipped"] == 1


def test_glob_with_a_parent_directory_component_resolves(tmp_path: Path) -> None:
    entity = setup(tmp_path, src="./in/../in/*.csv")
    assert go(entity, tmp_path, "r1").report["results"]["files_total"] == 1


def test_1920_a_kept_output_releases_the_claims_so_a_retry_reads_the_files_again(tmp_path: Path) -> None:
    entity = setup(tmp_path)
    go(entity, tmp_path, "r1")
    before = state(tmp_path)["files"]
    (tmp_path / "in/next.csv").write_text("id\nx\n")
    assert go(entity, tmp_path, "r2").aborted
    assert (state(tmp_path)["files"], state(tmp_path)["claims"]) == (before, {})
    (tmp_path / "in/next.csv").write_text("id\n3\n")
    assert go(entity, tmp_path, "r3").report["results"]["accepted_total"] == 1
    assert pl.read_parquet(tmp_path / "out/accepted")["id"].to_list() == [3]


def test_1920_a_kept_output_leaves_the_inputs_unarchived(tmp_path: Path) -> None:
    setup(tmp_path, mode="archive")
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))
    entity = parse_config(config).entities[0]
    go(entity, tmp_path, "r1")
    archived = sorted((tmp_path / "arch").rglob("*.csv"))
    (tmp_path / "in/orders.csv").write_text("id\nx\n")
    result = go(entity, tmp_path, "r2")
    assert result.aborted and result.report["files"][0]["output"]["archived_path"] is None
    assert (tmp_path / "in/orders.csv").exists()
    assert sorted((tmp_path / "arch").rglob("*.csv")) == archived


def test_1920_a_full_refresh_of_an_append_that_accepts_no_row_restores_the_state(tmp_path: Path) -> None:
    """The refresh writes as an overwrite: it keeps the table, the ingested files and a dead run's claim it replaced."""
    setup(tmp_path)
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("    sink:", "    sink:\n      write_mode: append"))
    run(config, parse_config(config))
    path = tmp_path / "in/.floe/state/d/orders/state.json"
    before = state(tmp_path)
    dead = {"run_id": "dead", "acquired_at": "2026-01-01T00:00:00Z", "expires_at": "2026-01-01T01:00:00Z"}
    before["claims"] = {f"local://{tmp_path / 'in/next.csv'}": dead}
    path.write_text(json.dumps(before))
    for name in ("orders.csv", "next.csv"):
        (tmp_path / "in" / name).write_text("id\nx\n")
    out = run(config, parse_config(config), full_refresh=True).summary
    assert (out["run"]["status"], out["run"]["exit_code"]) == ("aborted", 2)
    assert pl.read_parquet(tmp_path / "out/accepted")["id"].to_list() == [1, 2]
    after = state(tmp_path)
    assert after["files"] == before["files"]
    assert {u: c["run_id"] for u, c in after["claims"].items()} == {u: "dead" for u in before["claims"]}


def test_1948_a_full_refresh_of_an_append_that_aborts_half_way_lists_only_the_files_it_wrote(tmp_path: Path) -> None:
    """The output then holds only those files, so the next run must load the others."""
    setup(tmp_path, severity="abort")
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("    sink:", "    sink:\n      write_mode: append"))
    for i, name in enumerate(("pb.csv", "pc.csv"), 3):  # after orders.csv in name order
        (tmp_path / "in" / name).write_text(f"id\n{i}\n")
    run(config, parse_config(config))
    (tmp_path / "in/pb.csv").write_text("id\nx\n")
    assert run(config, parse_config(config), full_refresh=True).summary["run"]["status"] == "aborted"
    assert [Path(u).name for u in state(tmp_path)["files"]] == ["orders.csv"]
    assert state(tmp_path)["claims"] == {}
    (tmp_path / "in/pb.csv").write_text("id\n3\n")
    assert run(config, parse_config(config)).summary["results"]["accepted_total"] == 2
    assert sorted(pl.read_parquet(tmp_path / "out/accepted/*.parquet")["id"].to_list()) == [1, 2, 3, 4]


@pytest.mark.parametrize(("mode", "moved"), [("archive", True), ("none", True), ("file", False)])
def test_archive_follows_rust_archive_enabled(tmp_path: Path, mode: str, moved: bool) -> None:
    """Only `archive`, or `none` with `sink.archive`, moves the source (Rust `archive_enabled()`)."""
    setup(tmp_path, mode=mode)
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))
    archived = go(parse_config(config).entities[0], tmp_path, "r1").report["files"][0]["output"]["archived_path"]
    assert (tmp_path / "in/orders.csv").exists() is not moved
    if moved:
        assert Path(archived).parent == tmp_path / "arch/orders"
        assert Path(archived).name.startswith("orders__run-r1__src-")
    else:
        assert archived is None


def test_a_failed_parquet_write_leaves_the_input_unarchived(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Archiving waits for the sink commit, so a failed write loses no rows."""
    setup(tmp_path, mode="archive")
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))

    def boom(*_: Any) -> None:
        raise FloeRunError("commit failed")

    monkeypatch.setattr(sinks_module, "write_accepted", boom)
    with pytest.raises(FloeRunError, match="commit failed"):
        go(parse_config(config).entities[0], tmp_path, "r1")
    assert (tmp_path / "in/orders.csv").exists()
    assert not (tmp_path / "arch").exists()


def test_bare_source_filename_roots_the_state_in_the_config_dir(tmp_path: Path) -> None:
    """`orders.csv` gets the same default state as `./orders.csv`, not one under the file."""
    entity = setup(tmp_path, src="orders.csv")
    (tmp_path / "orders.csv").write_text("id\n1\n")
    go(entity, tmp_path, "r1")
    assert (tmp_path / ".floe/state/d/orders/state.json").exists()
    assert go(entity, tmp_path, "r2").report["files"][0]["skip_reason"] == "already_ingested"


def _overlap(tmp_path: Path, sink: str) -> Any:
    setup(tmp_path, mode="archive")
    (tmp_path / "in/orders.csv").unlink()
    (tmp_path / "in/part-00000.parquet").write_bytes(b"input")
    config = tmp_path / "config.yml"
    text = config.read_text().replace(
        'format: csv, path: ./in, options: {header: true, separator: ","}',
        "format: parquet, path: ./in/part-00000.parquet",
    )
    text = text.replace("path: ./out/accepted", f"path: {sink}")
    text = text.replace("    sink:\n", "    sink:\n      write_mode: overwrite\n")
    config.write_text(text.replace("      rejected:", "      archive: {path: ./arch}\n      rejected:"))
    return parse_config(config).entities[0]


def test_a_sink_over_the_source_fails_before_any_write(tmp_path: Path) -> None:
    """The input stays put, with its bytes, and nothing is archived or written."""
    entity = _overlap(tmp_path, "./in")
    with pytest.raises(FloeConfigError, match="lies under sink.accepted.path"):
        go(entity, tmp_path, "r1")
    assert (tmp_path / "in/part-00000.parquet").read_bytes() == b"input"
    assert sorted(p.name for p in (tmp_path / "in").iterdir()) == ["part-00000.parquet"]
    assert not (tmp_path / "arch").exists()


def test_sibling_source_and_sink_dirs_still_run(tmp_path: Path) -> None:
    entity = setup(tmp_path)
    assert go(entity, tmp_path, "r1").report["results"]["files_total"] == 1


def _file(name: str) -> InputFile:
    return InputFile(f"local:///in/{name}", name, name, 1, "t1")


@pytest.mark.parametrize(
    ("write_mode", "skipped"),
    [("merge_scd1", True), ("merge_scd2", True), ("append", False)],
)
def test_merge_modes_skip_the_entity_while_another_run_holds_a_live_claim(
    tmp_path: Path, write_mode: str, skipped: bool
) -> None:
    entity = setup(tmp_path)
    sink = entity.sink.model_copy(update={"write_mode": write_mode})
    entity = entity.model_copy(update={"sink": sink})
    (tmp_path / "in" / "newer.csv").write_text("id\n3\n")
    held = Incremental(entity, tmp_path, "run-a")
    first = held.claim([_file("orders.csv")], Emitter(None, "run-a"))
    assert len(first[0]) == 1  # run-a is alive and holds orders.csv
    mine = Incremental(entity, tmp_path, "run-b")
    pending, reports = mine.claim([_file("newer.csv")], Emitter(None, "run-b"))
    held.release()
    mine.release()
    assert (pending == []) is skipped
    assert [r["skip_reason"] for r in reports] == (["active_claim"] if skipped else [])


def test_overlap_is_judged_by_where_a_symlink_lands(tmp_path: Path) -> None:
    """`out/link/../x` resolves beside `deep`, not under `out`; a link into the sink is under it."""
    sink = tmp_path / "out"
    (tmp_path / "other/deep").mkdir(parents=True)
    sink.mkdir()
    (sink / "link").symlink_to(tmp_path / "other/deep")
    (tmp_path / "into").symlink_to(sink)

    def file(p: str) -> InputFile:
        return InputFile(f"local://{p}", "x", "x", None, None)

    refuse = prepare_module._refuse_overlap  # pyright: ignore[reportPrivateUsage]  # the unit under test
    refuse("e", f"local://{sink}", [file(f"{sink}/link/../x.parquet")])
    with pytest.raises(FloeConfigError):
        refuse("e", f"local://{sink}", [file(f"{tmp_path}/into/x.parquet")])


def test_a_failed_renewal_emits_a_heartbeat_failed_warning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    entity = setup(tmp_path)
    events: list[dict[str, Any]] = []

    def broken(*a: Any) -> list[str]:
        if len(a) == 4:  # the heartbeat; the pre-commit check passes `held`
            raise OSError("store down")
        return []

    monkeypatch.setattr(incremental_module, "RENEW_INTERVAL_S", 0.01)
    monkeypatch.setattr(incremental_module, "renew", broken)
    real = entity_module.run_file

    def slow(*a: Any) -> Any:
        time.sleep(0.2)
        return real(*a)

    monkeypatch.setattr(entity_module, "run_file", slow)
    run_entity(entity, tmp_path, "0.3", emit=Emitter(events.append, "r1"))
    beats = [e for e in events if e.get("code") == "heartbeat_failed"]
    assert beats
    assert beats[0]["event"] == "log" and beats[0]["log_level"] == "warn"
    assert beats[0]["entity"] == "orders" and "store down" in beats[0]["message"]


def test_a_run_whose_reprocess_claim_was_taken_over_does_not_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#1626: A's claim expires mid-read, B takes it over and promotes a later correction; A must not commit its stale rows."""
    setup(tmp_path)
    config = tmp_path / "config.yml"
    config.write_text(
        config.read_text().replace("    source:", "    incremental: {on_changed_file: reprocess}\n    source:")
    )
    entity = parse_config(config).entities[0]
    src = tmp_path / "in/orders.csv"
    go(entity, tmp_path, "r0")
    src.write_text("id\n3\n")  # the first correction, which A reads
    real = entity_module.run_file

    def stall(*a: Any) -> Any:
        out = real(*a)
        monkeypatch.setattr(entity_module, "run_file", real)
        doc = state(tmp_path)  # A stalls past its lease
        for c in doc["claims"].values():
            c["expires_at"] = c["acquired_at"]
        (tmp_path / "in/.floe/state/d/orders/state.json").write_text(json.dumps(doc))
        src.write_text("id\n4\n5\n")  # a later correction, which B reads and promotes
        assert go(entity, tmp_path, "rB").report["files"][0]["status"] == "success"
        return out

    monkeypatch.setattr(entity_module, "run_file", stall)
    with pytest.raises(FloeRunError, match="another run took over"):
        go(entity, tmp_path, "rA")
    assert pl.read_parquet(tmp_path / "out/accepted/*.parquet")["id"].to_list() == [4, 5]
    after = state(tmp_path)
    assert after["claims"] == {}
    assert after["files"][f"local://{src}"]["size"] == src.stat().st_size


def _rewire(tmp_path: Path, old: str, new: str) -> Any:
    config = tmp_path / "config.yml"
    config.write_text(config.read_text().replace(old, new))
    return parse_config(config).entities[0]


SHARED = "state: {path: ./shared/state.json}"


def _shared(tmp_path: Path) -> dict[str, Any]:
    return json.loads((tmp_path / "shared/state.json").read_text())


def test_1665_a_state_reused_with_another_accepted_sink_fails_closed(tmp_path: Path) -> None:
    entity = setup(tmp_path)
    go(entity, tmp_path, "r1")
    before = (tmp_path / "in/.floe/state/d/orders/state.json").read_bytes()
    assert state(tmp_path)["binding"] == {
        "source": f"local://{tmp_path / 'in'}",
        "accepted": f"local://{tmp_path / 'out/accepted'}",
    }
    moved = _rewire(tmp_path, "path: ./out/accepted}", "path: ./out/b/}")
    with pytest.raises(
        FloeRunError,
        match=r"incremental state is bound to .*out/accepted.*not this run's .*out/b\".*floe state reset --entity orders",
    ) as err:
        go(moved, tmp_path, "r2")
    assert err.value.code == "run_state_conflict"
    assert (tmp_path / "in/.floe/state/d/orders/state.json").read_bytes() == before
    assert not (tmp_path / "out/b").exists()


def test_1665_a_state_reused_with_another_source_root_fails_closed(tmp_path: Path) -> None:
    entity = setup(tmp_path, state=SHARED)
    go(entity, tmp_path, "r1")
    before = (tmp_path / "shared/state.json").read_bytes()
    (tmp_path / "other").mkdir()
    (tmp_path / "other/orders.csv").write_text("id\n3\n")
    moved = _rewire(tmp_path, "path: ./in,", "path: ./other/,")
    with pytest.raises(FloeRunError, match="incremental state is bound to") as err:
        go(moved, tmp_path, "r2")
    assert err.value.code == "run_state_conflict"
    assert (tmp_path / "shared/state.json").read_bytes() == before


def test_1665_the_same_config_with_a_trailing_slash_keeps_its_binding(tmp_path: Path) -> None:
    entity = setup(tmp_path, state=SHARED)
    go(entity, tmp_path, "r1")
    same = _rewire(tmp_path, "path: ./in,", "path: in/,")
    same = _rewire(tmp_path, "path: ./out/accepted}", "path: out/./accepted/}")
    assert go(same, tmp_path, "r2").report["results"]["files_skipped"] == 1


def test_1665_another_file_in_a_single_file_sources_directory_keeps_its_binding(tmp_path: Path) -> None:
    """A single-file source is bound to its directory, as its default state is."""
    entity = setup(tmp_path, src="./in/orders.csv")
    go(entity, tmp_path, "r1")
    assert state(tmp_path)["binding"]["source"] == f"local://{tmp_path / 'in'}"
    (tmp_path / "in/more.csv").write_text("id\n3\n")
    other = _rewire(tmp_path, "path: ./in/orders.csv,", "path: in/more.csv,")
    assert go(other, tmp_path, "r2").report["results"]["files_total"] == 1


def test_1665_a_missing_extensionless_single_file_keeps_its_binding(tmp_path: Path) -> None:
    """With the file absent its root can't be probed: an empty listing with no window to narrow it does not check."""
    (tmp_path / "in").mkdir()
    (tmp_path / "in/orders").write_text("id\n1\n")
    entity = setup(tmp_path, src="./in/orders", state=SHARED)
    (tmp_path / "in/orders.csv").unlink()
    go(entity, tmp_path, "r1")
    assert _shared(tmp_path)["binding"]["source"] == f"local://{tmp_path / 'in'}"
    (tmp_path / "in/orders").unlink()
    assert go(entity, tmp_path, "r2").report["results"]["files_total"] == 0


def test_1665_an_unbound_state_is_bound_on_its_next_write(tmp_path: Path) -> None:
    entity = setup(tmp_path)
    go(entity, tmp_path, "r1")
    path = tmp_path / "in/.floe/state/d/orders/state.json"
    legacy = state(tmp_path)
    bound = legacy.pop("binding")
    path.write_text(json.dumps(legacy))
    (tmp_path / "in/more.csv").write_text("id\n3\n")
    report = go(entity, tmp_path, "r2").report
    assert report["results"]["files_skipped"] == 1
    assert state(tmp_path)["binding"] == bound


@pytest.mark.parametrize("how", ["reset", "full_refresh"])
def test_1665_a_reset_or_a_full_refresh_rebinds_the_state(tmp_path: Path, how: str) -> None:
    entity = setup(tmp_path)
    go(entity, tmp_path, "r1")
    moved = _rewire(tmp_path, "path: ./out/accepted}", "path: ./out/b}")
    if how == "reset":
        reset(LocalClient(), f"local://{tmp_path / 'in/.floe/state/d/orders/state.json'}", "orders")
        go(moved, tmp_path, "r2")
    else:
        run(tmp_path / "config.yml", parse_config(tmp_path / "config.yml"), full_refresh=True)
    assert state(tmp_path)["binding"]["accepted"] == f"local://{tmp_path / 'out/b'}"
    assert pl.read_parquet(tmp_path / "out/b")["id"].to_list() == [1, 2]
    assert go(moved, tmp_path, "r3").report["results"]["files_skipped"] == 1


def test_1665_a_failed_full_refresh_keeps_the_old_binding(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    entity = setup(tmp_path)
    go(entity, tmp_path, "r1")
    bound = state(tmp_path)["binding"]
    moved = _rewire(tmp_path, "path: ./out/accepted}", "path: ./out/b}")

    def boom(*_: Any) -> None:
        raise FloeRunError("boom")

    monkeypatch.setattr(entity_module, "run_file", boom)
    with pytest.raises(FloeRunError, match="boom"):
        run_entity(moved, tmp_path, "0.3", emit=Emitter(None, "r2"), full_refresh=True)
    assert state(tmp_path)["binding"] == bound
    monkeypatch.undo()
    with pytest.raises(FloeRunError, match="incremental state is bound to"):
        go(moved, tmp_path, "r3")
