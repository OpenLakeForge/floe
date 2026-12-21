"""`floe profile show`: the selected profile, never resolving references (#1655)."""

import json
import sys
from pathlib import Path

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
