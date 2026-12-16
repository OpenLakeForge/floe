"""`floe run`: exit code, run reports, and the run going on past an aborted entity."""

import importlib
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from floe._cli import main
from floe.config.types import EntityConfig
from floe.errors import FloeStorageError
from floe.run.entity import EntityRun

ENTITY = """\
  - name: {name}
    domain: d
    source:
      format: csv
      path: ./in/{name}.csv
      options: {{header: true, separator: ","}}
    sink:
      accepted: {{format: parquet, path: ./out/accepted/{name}}}
      rejected: {{format: csv, path: ./out/rejected/{name}}}
    policy: {{severity: abort}}
    schema:
      columns:
        - {{name: id, type: int64}}
"""


def run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rows: dict[str, str]) -> int:
    (tmp_path / "in").mkdir()
    for name, text in rows.items():
        (tmp_path / "in" / f"{name}.csv").write_text(text)
    config = 'version: "0.3"\ndomains:\n  - name: d\nentities:\n'
    config += "".join(ENTITY.format(name=n) for n in rows)
    (tmp_path / "config.yml").write_text(config + "report: {path: ./report}\n")
    monkeypatch.setattr(
        sys, "argv", ["floe", "run", "-c", str(tmp_path / "config.yml")]
    )
    return main()


def summary(tmp_path: Path) -> dict[str, Any]:
    (path,) = (tmp_path / "report").glob("d/run_*/run.summary.json")
    return json.loads(path.read_text())


def test_clean_run_exits_zero_and_writes_both_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert run(tmp_path, monkeypatch, {"a": "id\n1\n"}) == 0
    assert summary(tmp_path)["run"]["status"] == "success"
    assert list((tmp_path / "report").glob("d/run_*/d/a/run.json"))


def test_d36_an_abort_fails_only_its_entity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = {"a": "id\n1\n", "b": "id\nx\n", "c": "id\n1\n"}
    assert run(tmp_path, monkeypatch, rows) == 2
    entities = summary(tmp_path)["entities"]
    assert [(e["name"], e["status"]) for e in entities] == [
        ("d.a", "success"),
        ("d.b", "aborted"),
        ("d.c", "success"),
    ]
    assert summary(tmp_path)["run"]["status"] == "aborted"
    assert (tmp_path / "out/accepted/a").exists() and (tmp_path / "out/accepted/c").exists()  # fmt: skip
    assert list((tmp_path / "report").glob("d/run_*/d/c/run.json"))


def test_d36_a_storage_failure_still_stops_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_pkg = importlib.import_module(
        "floe.run"
    )  # `floe.run` the attribute is the run function
    real = run_pkg.run_entity

    def failing(entity: EntityConfig, *args: Any) -> EntityRun:
        if entity.name == "b":
            raise FloeStorageError("storage down")
        return real(entity, *args)

    monkeypatch.setattr(run_pkg, "run_entity", failing)
    assert run(tmp_path, monkeypatch, {"a": "id\n1\n", "b": "id\n1\n", "c": "id\n1\n"}) == 1  # fmt: skip
    assert (tmp_path / "out/accepted/a").exists()
    assert not (tmp_path / "out/accepted/c").exists()
    assert not list((tmp_path / "report").glob("d/run_*/run.summary.json"))


def test_an_unresolved_input_fails_before_any_entity_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id\n1\n")  # b.csv is missing
    config = 'version: "0.3"\ndomains:\n  - name: d\nentities:\n'
    config += "".join(ENTITY.format(name=n) for n in ("a", "b"))
    (tmp_path / "config.yml").write_text(config + "report: {path: ./report}\n")
    monkeypatch.setattr(
        sys, "argv", ["floe", "run", "-c", str(tmp_path / "config.yml")]
    )
    assert main() == 1
    # Rust resolves every entity's inputs first: `a` never runs; only the failure report is written
    assert [p.name for p in (tmp_path / "report").rglob("*.json")] == [
        "run.failure.json"
    ]
    assert not (tmp_path / "out").exists()


STORAGES = (
    "storages:\n  default: local\n  definitions:\n    - {name: local, type: local}\n    - {name: lake, type: s3, bucket: b, region: eu-west-1}\n"
    "    - {name: other, type: local}\n"
)


def run_with(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, old: str, new: str
) -> int:
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("id\n1\n")
    entity = ENTITY.format(name="a").replace(old, new, 1)
    (tmp_path / "config.yml").write_text(
        f'version: "0.3"\n{STORAGES}domains:\n  - name: d\nentities:\n{entity}'
    )
    monkeypatch.setattr(
        sys, "argv", ["floe", "run", "-c", str(tmp_path / "config.yml")]
    )
    return main()


def test_a_local_named_storage_still_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    old = "path: ./in/a.csv\n"
    assert run_with(tmp_path, monkeypatch, old, old + "      storage: other\n") == 0
    assert (tmp_path / "out" / "accepted" / "a").exists()


def write(tmp_path: Path, rows: dict[str, str]) -> Path:
    (tmp_path / "in").mkdir()
    for name, text in rows.items():
        (tmp_path / "in" / f"{name}.csv").write_text(text)
    config = 'version: "0.3"\ndomains:\n  - name: d\nentities:\n'
    config += "".join(ENTITY.format(name=n) for n in rows)
    (tmp_path / "config.yml").write_text(config + "report: {path: ./report}\n")
    return tmp_path / "config.yml"


def floe(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["floe", *args])
    return main()


def test_run_id_names_the_run_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = write(tmp_path, {"a": "id\n1\n"})
    assert floe(monkeypatch, "run", "-c", str(config), "--run-id", "r1") == 0
    assert summary(tmp_path)["run"]["run_id"] == "r1"
    assert (tmp_path / "report" / "d" / "run_r1" / "run.summary.json").exists()


def test_entities_restricts_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = write(tmp_path, {"a": "id\n1\n", "b": "id\n1\n", "c": "id\n1\n"})
    assert floe(monkeypatch, "run", "-c", str(config), "--entities", "a", "--entities", "d.c") == 0  # fmt: skip
    assert [e["name"] for e in summary(tmp_path)["entities"]] == ["d.a", "d.c"]


def test_unknown_entity_exits_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = write(tmp_path, {"a": "id\n1\n"})
    assert floe(monkeypatch, "run", "-c", str(config), "--entities", "a,zz") == 1
    assert capsys.readouterr().err == "Error: entities not found: zz\n"


def test_1078_env_sets_the_variables_the_run_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:  # fmt: skip
    config = write(tmp_path, {"a": "id\n1\n"})
    # `--env` wins over an inherited value; monkeypatch restores both after the test
    monkeypatch.setenv("DAGSTER_RUN_ID", "inherited")
    monkeypatch.setenv("DAGSTER_JOB_NAME", "inherited")
    env = ["--env", "DAGSTER_RUN_ID=r1", "--env", "DAGSTER_JOB_NAME=daily"]
    assert floe(monkeypatch, "run", "-c", str(config), "--log-format", "json", *env) == 0  # fmt: skip
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    started = next(e for e in events if e["event"] == "run_started")
    assert (started["dagster_run_id"], started["dagster_job_name"]) == ("r1", "daily")


@pytest.mark.parametrize("token", ["NOEQUALS", "=v"])
def test_1078_env_without_a_key_is_a_usage_error(
    token: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:  # fmt: skip
    with pytest.raises(SystemExit) as exit_:
        floe(monkeypatch, "run", "-c", "config.yml", "--env", token)
    assert exit_.value.code == 64
    assert f"argument --env: expected KEY=VALUE, got '{token}'" in capsys.readouterr().err  # fmt: skip


def two_domains(tmp_path: Path) -> Path:
    (tmp_path / "in").mkdir()
    config = 'version: "0.3"\ndomains:\n  - name: d\n  - name: e\nentities:\n'
    for name, domain in (("a", "d"), ("b", "e"), ("c", "d")):
        (tmp_path / "in" / f"{name}.csv").write_text("id\n1\n")
        config += ENTITY.format(name=name).replace("domain: d", f"domain: {domain}")
    (tmp_path / "config.yml").write_text(config + "report: {path: ./report}\n")
    return tmp_path / "config.yml"


def test_domain_selects_every_entity_of_the_domain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = two_domains(tmp_path)
    assert floe(monkeypatch, "run", "-c", str(config), "--domain", "d") == 0
    (path,) = (tmp_path / "report").glob("d/run_*/run.summary.json")
    assert [e["name"] for e in json.loads(path.read_text())["entities"]] == ["d.a", "d.c"]  # fmt: skip
    assert not (tmp_path / "out/accepted/b").exists()


def test_domain_is_repeatable_and_comma_separated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = two_domains(tmp_path)
    assert floe(monkeypatch, "run", "-c", str(config), "--domain", "e", "--domain", "d") == 0  # fmt: skip
    (path,) = (tmp_path / "report").glob("run_*/run.summary.json")
    assert [e["name"] for e in json.loads(path.read_text())["entities"]] == ["d.a", "e.b", "d.c"]  # fmt: skip


def test_unknown_domain_exits_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = two_domains(tmp_path)
    assert floe(monkeypatch, "run", "-c", str(config), "--domain", "d,zz") == 1
    assert capsys.readouterr().err == "Error: domains not found: zz\n"
    assert not (tmp_path / "out").exists()


def test_domain_cannot_be_combined_with_entities(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = two_domains(tmp_path)
    assert floe(monkeypatch, "run", "-c", str(config), "--domain", "d", "--entities", "a") == 1  # fmt: skip
    assert capsys.readouterr().err == "Error: --domain cannot be combined with --entities\n"  # fmt: skip


def test_full_refresh_overwrites_an_append_sink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = write(tmp_path, {"a": "id\n1\n"})
    config.write_text(config.read_text().replace("    sink:\n", "    sink:\n      write_mode: append\n"))  # fmt: skip
    for _ in range(2):
        assert floe(monkeypatch, "run", "-c", str(config)) == 0
    assert len(list((tmp_path / "out/accepted/a").glob("*.parquet"))) == 2
    assert floe(monkeypatch, "run", "-c", str(config), "-F") == 0
    assert len(list((tmp_path / "out/accepted/a").glob("*.parquet"))) == 1


def test_profile_variables_reach_the_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = write(tmp_path, {"a": "id\n1\n"})
    config.write_text(config.read_text().replace("./out/accepted/a", "'./out/{{ZONE}}/a'"))  # fmt: skip
    (tmp_path / "p.yml").write_text(
        "apiVersion: floe/v1\nkind: EnvironmentProfile\nmetadata: {name: dev}\nvariables: {ZONE: bronze}\n"
    )
    assert floe(monkeypatch, "run", "-c", str(config), "-p", str(tmp_path / "p.yml")) == 0  # fmt: skip
    assert (tmp_path / "out" / "bronze" / "a").exists()


REPORT_PROFILE = """\
apiVersion: floe/v1
kind: EnvironmentProfile
metadata: {name: uat}
storages:
  default: work
  definitions:
    - {name: work, type: local}
    - {name: ops, type: local, prefix: ops}
report: {storage: ops, prefix: activations/uat}
"""


def test_1237_the_profile_fixes_where_reports_go(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = write(tmp_path, {"a": "id\n1\n"})
    (tmp_path / "p.yml").write_text(REPORT_PROFILE)
    assert floe(monkeypatch, "run", "-c", str(config), "-p", str(tmp_path / "p.yml"), "--run-id", "r1") == 0  # fmt: skip
    run_dir = tmp_path / "activations/uat/report/d/run_r1"
    assert (run_dir / "d/a/run.json").exists()
    report = json.loads((run_dir / "run.summary.json").read_text())["report"]
    assert report["report_file"] == f"{run_dir}/run.summary.json"
    assert not (tmp_path / "report").exists()


@pytest.mark.parametrize(
    ("args", "error"),
    [
        ([], "Error: one of --config or --manifest is required\n"),
    ],
)
def test_run_needs_a_config(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    args: list[str],
    error: str,
) -> None:
    assert floe(monkeypatch, "run", *args) == 1
    assert capsys.readouterr().err == error


def test_decimal_column_is_written_exact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import polars as pl

    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_text("amt\n12345678901234567.89\n-0.10\n")
    entity = ENTITY.format(name="a").replace(
        "{name: id, type: int64}", "{name: amt, type: 'decimal(19,2)'}"
    )
    (tmp_path / "config.yml").write_text(
        'version: "0.3"\ndomains:\n  - name: d\nentities:\n'
        + entity
        + "report: {path: ./report}\n"
    )
    monkeypatch.setattr(
        sys, "argv", ["floe", "run", "-c", str(tmp_path / "config.yml")]
    )
    assert main() == 0
    out = pl.read_parquet(next((tmp_path / "out" / "accepted" / "a").glob("*.parquet")))
    assert out.schema["amt"] == pl.Decimal(19, 2)
    assert out["amt"].cast(pl.String).to_list() == ["12345678901234567.89", "-0.10"]


@pytest.mark.parametrize(
    ("entities", "run_dir", "domain"),
    [(["a", "b"], "sales/run_r", "sales"), (["a", "b", "h"], "run_r", None)],
)
def test_d37_a_single_domain_run_reports_under_its_domain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    entities: list[str],
    run_dir: str,
    domain: str | None,
) -> None:
    config = write(tmp_path, dict.fromkeys(entities, "id\n1\n"))
    text = config.read_text().replace("domain: d", "domain: sales")
    text = text.replace("  - name: d\n", "  - name: sales\n  - name: hr\n")
    config.write_text(text.replace("  - name: h\n    domain: sales", "  - name: h\n    domain: hr"))  # fmt: skip
    assert floe(monkeypatch, "run", "-c", str(config), "--run-id", "r") == 0
    summary = json.loads((tmp_path / "report" / run_dir / "run.summary.json").read_text())  # fmt: skip
    assert summary["run"].get("domain") == domain
    assert summary["report"]["report_file"].endswith(f"/report/{run_dir}/run.summary.json")  # fmt: skip
    assert (tmp_path / "report" / run_dir / "sales" / "a" / "run.json").exists()


def test_d37_a_legacy_domain_that_is_no_directory_name_keeps_the_flat_layout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before 0.3 a domain may hold `.` or `/`; `..` must not lift the run out of `report.path`."""
    config = write(tmp_path, {"a": "id\n1\n"})
    text = config.read_text().replace('version: "0.3"', 'version: "0.2"')
    config.write_text(text.replace("name: d\n", "name: ..\n    incoming_dir: ./in\n").replace("domain: d", "domain: '..'"))  # fmt: skip
    assert floe(monkeypatch, "run", "-c", str(config), "--run-id", "r") == 0
    assert (tmp_path / "report" / "run_r" / "run.summary.json").exists()
    assert not (tmp_path / "run_r").exists()


@pytest.mark.parametrize("parallel", [False, True])
def test_verbose_output_shows_the_file_timings_of_domain_entities(
    parallel: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = write(tmp_path, {"a": "id\n1\n", "b": "id\n2\n"})
    args = ["run", "-c", str(config), "--verbose"]
    if parallel:
        (tmp_path / "p.yml").write_text(
            "apiVersion: floe/v1\nkind: EnvironmentProfile\nmetadata: {name: dev}\n"
            "execution:\n  runner: {type: local}\n  orchestration: {strategy: parallel, max_concurrent_entities: 2}\n"
        )
        args += ["-p", str(tmp_path / "p.yml")]
    assert floe(monkeypatch, *args) == 0
    lines = [ln for ln in capsys.readouterr().out.splitlines() if "SUCCESS" in ln]
    assert len(lines) == 2 and all("elapsed_ms=" in ln for ln in lines)
