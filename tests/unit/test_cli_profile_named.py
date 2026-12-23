"""`-p NAME` resolves a named profile from the project, then the user directory (#1648)."""

import json
import shutil
import sys
from pathlib import Path

import pytest

from floe._cli import main  # pyright: ignore[reportPrivateUsage] -- the CLI entry point is the surface under test

REPO = Path(__file__).resolve().parents[2]
CONFIG = REPO / "example/standalone/config.yml"
PROFILE = REPO / "example/profiles/dev.yml"


def floe(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    monkeypatch.setattr(sys, "argv", ["floe", *args])
    code = main()
    out, err = capsys.readouterr()
    return code, out, err


def add_profile(directory: Path, name: str, suffix: str = ".yml") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    return Path(shutil.copy(PROFILE, directory / f"{name}{suffix}"))


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "project"
    (root / "sub").mkdir(parents=True)
    monkeypatch.chdir(root / "sub")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    return root


def test_validate_resolves_a_named_profile_from_the_project(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    code, out, _ = floe(monkeypatch, capsys, "validate", "-p", "dev")
    assert code == 0
    assert "Profile valid: dev" in out


def test_validate_resolves_a_named_profile_from_the_user_directory(
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (project / ".floe").mkdir()
    add_profile(tmp_path / "xdg/floe/profiles", "dev", ".yaml")
    code, out, _ = floe(monkeypatch, capsys, "validate", "-p", "dev")
    assert code == 0
    assert "Profile valid: dev" in out


def test_a_name_in_the_project_and_the_user_directory_is_ambiguous(
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mine = add_profile(project / ".floe/profiles", "dev")
    theirs = add_profile(tmp_path / "xdg/floe/profiles", "dev")
    code, _, err = floe(monkeypatch, capsys, "validate", "-p", "dev")
    assert code == 1
    assert "ambiguous" in err
    assert str(mine) in err
    assert str(theirs) in err


def test_an_unknown_name_lists_the_locations_and_the_available_names(
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "staging")
    add_profile(tmp_path / "xdg/floe/profiles", "prod")
    code, _, err = floe(monkeypatch, capsys, "validate", "-p", "dev")
    assert code == 1
    assert "profile not found: dev" in err
    assert str(project / ".floe/profiles") in err
    assert str(tmp_path / "xdg/floe/profiles") in err
    assert "staging" in err
    assert "prod" in err


def test_an_existing_file_named_like_a_profile_wins_over_lookup(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (project / ".floe").mkdir()
    (project / ".floe/profiles").mkdir()
    (project / ".floe/profiles/dev.yml").write_text("not: a profile\n")
    shutil.copy(PROFILE, project / "sub/dev")
    code, out, _ = floe(monkeypatch, capsys, "validate", "-p", "dev")
    assert code == 0
    assert "Profile valid: dev" in out


def test_manifest_generate_records_the_resolved_file_not_the_name(
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    resolved = add_profile(project / ".floe/profiles", "dev")
    code, out, _ = floe(
        monkeypatch,
        capsys,
        "manifest",
        "generate",
        "-c",
        str(CONFIG),
        "-p",
        "dev",
        "-o",
        "-",
    )
    assert code == 0
    assert Path(json.loads(out)["profile_uri"].removeprefix("local://")).resolve() == resolved.resolve()


def test_run_env_override_applies_before_the_profile_lookup(
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(tmp_path / "other/floe/profiles", "dev")
    override = f"XDG_CONFIG_HOME={tmp_path / 'other'}"
    code, _, err = floe(monkeypatch, capsys, "run", "-c", str(CONFIG), "-p", "dev", "--env", override, "--dry-run")
    assert "profile not found" not in err
    assert code == 0


def test_a_directory_named_like_the_profile_does_not_shadow_it(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    (project / "sub/dev").mkdir()
    code, out, _ = floe(monkeypatch, capsys, "validate", "-p", "dev")
    assert code == 0
    assert "Profile valid: dev" in out
