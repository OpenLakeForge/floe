"""`floe profile show`: the selected profile, never resolving references (#1655)."""

import json
import sys
from pathlib import Path
from typing import Any

import pytest

from floe._cli import main  # pyright: ignore[reportPrivateUsage] -- the CLI entry point is the surface under test

PROFILE = """\
apiVersion: floe/v1
kind: EnvironmentProfile
metadata:
  name: dev
execution:
  runner:
    type: local
variables:
  CATALOG: dev_catalog
catalogs:
  default: main
  definitions:
    - name: main
      type: rest
      uri: https://catalog.example.com
      warehouse: lake
      credential: ${MY_TOKEN}
    - name: uc
      type: unity
      host: https://uc.example.com
      catalog: main
      schema: s
      token: abc123
"""


def floe(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *args: str
) -> tuple[int, str, str]:
    monkeypatch.setattr(sys, "argv", ["floe", *args])
    code = main()
    out, err = capsys.readouterr()
    return code, out, err


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "project"
    (root / ".floe/profiles").mkdir(parents=True)
    (root / ".floe/profiles/dev.yml").write_text(PROFILE)
    monkeypatch.chdir(root)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv("FLOE_PROFILE", raising=False)
    monkeypatch.setenv("MY_TOKEN", "s3cr3t-value")
    return root


def test_show_prints_name_location_and_set_blocks(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, out, _ = floe(monkeypatch, capsys, "profile", "show", "-p", "dev")
    assert code == 0
    assert "name: dev" in out
    assert str(project / ".floe/profiles/dev.yml") in out
    assert "variables:" in out and "CATALOG: dev_catalog" in out
    assert "catalogs:" in out and "warehouse: lake" in out
    assert "storages" not in out  # unset blocks are left out


@pytest.mark.parametrize("flags", [[], ["--json"]])
def test_show_redacts_literals_and_keeps_references(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    flags: list[str],
) -> None:
    code, out, err = floe(monkeypatch, capsys, "profile", "show", "-p", "dev", *flags)
    assert code == 0
    assert "abc123" not in out + err
    assert "s3cr3t-value" not in out + err
    assert "***" in out
    assert "${MY_TOKEN}" in out


def test_show_without_p_uses_the_active_profile(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (project / ".floe/active").write_text("dev\n")
    code, out, err = floe(monkeypatch, capsys, "profile", "show")
    assert code == 0
    assert "Using profile dev (from .floe/active)" in err
    assert "name: dev" in out


def test_show_with_nothing_selected_fails(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, out, err = floe(monkeypatch, capsys, "profile", "show")
    assert code == 1
    assert out == ""
    assert "no profile selected" in err


def test_show_json_shape(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, out, _ = floe(monkeypatch, capsys, "profile", "show", "-p", "dev", "--json")
    data = json.loads(out)
    assert set(data) == {"name", "location", "profile"}
    assert data["name"] == "dev"
    assert data["location"] == str(project / ".floe/profiles/dev.yml")
    assert data["profile"]["variables"] == {"CATALOG": "dev_catalog"}
    assert data["profile"]["runner"] == {"type": "local"}
    main_catalog, unity = data["profile"]["catalogs"]["definitions"]
    assert main_catalog["credential"] == "${MY_TOKEN}"
    assert unity["token"] == "***"
    assert "storages" not in data["profile"]


CONFIG = """\
version: "1.0"
env:
  file: vars.yml
  vars:
    CATALOG: config_catalog
    ONLY_VARS: v
storages:
  default: local
  definitions:
    - name: local
      type: local
      base_path: ${DATA_DIR}
catalogs:
  default: c
  definitions:
    - name: c
      type: unity
      host: https://uc.example.com
      catalog: main
      schema: s
      token: abc
report:
  path: reports
"""

WITH_REPORT = PROFILE + "report:\n  storage: local\n  prefix: runs\n"


@pytest.fixture
def with_config(project: Path) -> Path:
    (project / "vars.yml").write_text("ONLY_FILE: f\nCATALOG: file_catalog\n")
    (project / "floe.yml").write_text(CONFIG)
    return project


def show_config(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *flags: str
) -> dict[str, dict[str, Any]]:
    _, out, _ = floe(
        monkeypatch,
        capsys,
        "profile",
        "show",
        "-p",
        "dev",
        "-c",
        "floe.yml",
        "--json",
        *flags,
    )
    return json.loads(out)["profile"]


def test_config_variable_set_on_both_sides_conflicts(
    with_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    var = show_config(monkeypatch, capsys)["variables"]["CATALOG"]
    assert var == {
        "profile": "dev_catalog",
        "config_env_file": "file_catalog",
        "config_env_vars": "config_catalog",
        "wins": "config_env_vars",
        "conflict": True,
    }


def test_config_variable_only_in_env_file(
    with_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    variables = show_config(monkeypatch, capsys)["variables"]
    assert variables["ONLY_FILE"] == {
        "config_env_file": "f",
        "wins": "config_env_file",
        "conflict": False,
    }


def test_config_blocks_name_their_source_and_stay_unresolved(
    with_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("DATA_DIR", "/resolved")
    blocks = show_config(monkeypatch, capsys)["blocks"]
    assert blocks["catalogs"]["source"] == "profile"
    assert blocks["storages"]["source"] == "config"
    assert blocks["storages"]["value"]["definitions"][0]["base_path"] == "${DATA_DIR}"
    assert "report" in blocks and blocks["report"]["source"] == "config"
    assert "lineage" not in blocks


def test_config_report_with_profile_report_is_both(
    with_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (with_config / ".floe/profiles/dev.yml").write_text(WITH_REPORT)
    report = show_config(monkeypatch, capsys)["blocks"]["report"]
    assert report["source"] == "profile+config"
    assert report["value"] == {
        "profile": {"storage": "local", "prefix": "runs"},
        "config": {"path": "reports"},
    }


@pytest.mark.parametrize("flags", [[], ["--json"]])
def test_config_redacts_literals(
    with_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    flags: list[str],
) -> None:
    (with_config / ".floe/profiles/dev.yml").write_text(PROFILE.split("catalogs:")[0])
    _, out, err = floe(
        monkeypatch, capsys, "profile", "show", "-p", "dev", "-c", "floe.yml", *flags
    )
    assert "***" in out
    assert "abc" not in out + err


def test_config_alone_shows_every_source_as_config(
    with_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, out, _ = floe(
        monkeypatch, capsys, "profile", "show", "-c", "floe.yml", "--json"
    )
    data = json.loads(out)["profile"]
    assert code == 0
    assert data["variables"]["CATALOG"]["wins"] == "config_env_vars"
    assert data["variables"]["CATALOG"]["conflict"] is False
    assert {b["source"] for b in data["blocks"].values()} == {"config"}


def test_without_config_the_output_is_unchanged(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, out, _ = floe(monkeypatch, capsys, "profile", "show", "-p", "dev", "--json")
    location = str(project / ".floe/profiles/dev.yml")
    # the step-1 output, captured before `-c` existed
    assert out == (
        f'{{"name": "dev", "location": "{location}", "profile": {{"variables": {{"CATALOG": "dev_catalog"}}, '
        '"catalogs": {"default": "main", "definitions": [{"name": "main", "type": "rest", '
        '"uri": "https://catalog.example.com", "credential": "${MY_TOKEN}", "warehouse": "lake", '
        '"create_database_if_missing": true, "create_schema_if_missing": true}, {"name": "uc", '
        '"type": "unity", "uri": "", "create_database_if_missing": true, "host": "https://uc.example.com", '
        '"catalog": "main", "schema": "s", "token": "***", "create_schema_if_missing": true}]}, '
        '"runner": {"type": "local"}}}\n'
    )
    _, text, _ = floe(monkeypatch, capsys, "profile", "show", "-p", "dev")
    assert text.startswith(f"name: dev\nlocation: {location}\nvariables:\n")
