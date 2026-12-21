"""`floe profile list/use` and the project-local active profile (#1649)."""

import shutil
import sys
from pathlib import Path

import pytest

from floe._cli import main  # pyright: ignore[reportPrivateUsage] -- the CLI entry point is the surface under test

REPO = Path(__file__).resolve().parents[2]
CONFIG = REPO / "example/standalone/config.yml"
PROFILE = REPO / "example/profiles/dev.yml"


def floe(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *args: str
) -> tuple[int, str, str]:
    monkeypatch.setattr(sys, "argv", ["floe", *args])
    code = main()
    out, err = capsys.readouterr()
    return code, out, err


def add_profile(directory: Path, name: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    return Path(shutil.copy(PROFILE, directory / f"{name}.yml"))


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "project"
    (root / "sub").mkdir(parents=True)
    (root / ".floe").mkdir()
    monkeypatch.chdir(root / "sub")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv("FLOE_PROFILE", raising=False)
    return root


def test_validate_uses_the_active_profile_when_no_p_is_given(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    assert floe(monkeypatch, capsys, "profile", "use", "dev")[0] == 0
    code, out, err = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 0
    assert "Profile valid" not in out
    assert "Using profile dev (from .floe/active)" in err


def test_p_overrides_the_active_profile(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    add_profile(project / ".floe/profiles", "other")
    floe(monkeypatch, capsys, "profile", "use", "dev")
    code, _, err = floe(monkeypatch, capsys, "validate", "-p", "other")
    assert code == 0
    assert "Using profile" not in err


def test_floe_profile_overrides_the_active_profile(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    add_profile(project / ".floe/profiles", "other")
    floe(monkeypatch, capsys, "profile", "use", "dev")
    monkeypatch.setenv("FLOE_PROFILE", "other")
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 0
    assert "Using profile other (from FLOE_PROFILE)" in err


def test_floe_profile_accepts_a_location(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FLOE_PROFILE", str(PROFILE))
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 0
    assert "(from FLOE_PROFILE)" in err


def test_manifest_generate_and_run_manifest_ignore_the_active_profile(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (project / ".floe/active").write_text("gone\n")
    monkeypatch.setenv("FLOE_PROFILE", "gone")
    code, _, err = floe(
        monkeypatch, capsys, "manifest", "generate", "-c", str(CONFIG), "-o", "-"
    )
    assert code == 0
    assert "Using profile" not in err
    code, _, err = floe(monkeypatch, capsys, "run", "--manifest", "missing.json")
    assert "profile not found" not in err
    assert "Using profile" not in err


def test_a_stale_active_name_fails_closed(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    profile = add_profile(project / ".floe/profiles", "dev")
    floe(monkeypatch, capsys, "profile", "use", "dev")
    profile.unlink()
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 1
    assert "profile not found: dev" in err
    assert ".floe/active" in err


def test_use_writes_a_gitignore_and_requires_a_resolvable_name(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, _, err = floe(monkeypatch, capsys, "profile", "use", "dev")
    assert code == 1
    assert "profile not found: dev" in err
    assert not (project / ".floe/active").exists()
    add_profile(project / ".floe/profiles", "dev")
    floe(monkeypatch, capsys, "profile", "use", "dev")
    assert (project / ".floe/active").read_text().strip() == "dev"
    assert (project / ".floe/.gitignore").read_text().strip() == "active"


def test_use_creates_floe_in_the_cwd_when_there_is_no_project(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv("FLOE_PROFILE", raising=False)
    add_profile(tmp_path / "xdg/floe/profiles", "dev")
    assert floe(monkeypatch, capsys, "profile", "use", "dev")[0] == 0
    assert (work / ".floe/active").read_text().strip() == "dev"


def test_unset_removes_the_active_file(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    floe(monkeypatch, capsys, "profile", "use", "dev")
    assert floe(monkeypatch, capsys, "profile", "use", "--unset")[0] == 0
    assert not (project / ".floe/active").exists()
    assert floe(monkeypatch, capsys, "profile", "use", "--unset")[0] == 0


def test_list_shows_names_locations_and_the_active_one(
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dev = add_profile(project / ".floe/profiles", "dev")
    prod = add_profile(tmp_path / "xdg/floe/profiles", "prod")
    floe(monkeypatch, capsys, "profile", "use", "dev")
    code, out, _ = floe(monkeypatch, capsys, "profile", "list")
    assert code == 0
    lines = out.splitlines()
    assert any(line.startswith("* dev") and str(dev) in line for line in lines)
    assert any(line.startswith("  prod") and str(prod) in line for line in lines)


def test_use_rejects_a_path_and_keeps_the_active_profile(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    floe(monkeypatch, capsys, "profile", "use", "dev")
    typo = str(project / ".floe/profiles/typo.yml")
    code, _, err = floe(monkeypatch, capsys, "profile", "use", typo)
    assert code == 1
    assert "is not a profile name" in err
    assert (project / ".floe/active").read_text().strip() == "dev"


@pytest.mark.parametrize("args", [(), ("dev", "--unset")])
def test_use_without_exactly_one_of_name_or_unset_is_a_usage_error(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    args: tuple[str, ...],
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        floe(monkeypatch, capsys, "profile", "use", *args)
    assert exit_info.value.code == 64


def test_list_marks_a_floe_profile_given_as_a_path(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dev = add_profile(project / ".floe/profiles", "dev")
    monkeypatch.setenv("FLOE_PROFILE", str(dev))
    _, out, _ = floe(monkeypatch, capsys, "profile", "list")
    assert out.splitlines() == [f"* dev  {dev}"]


def test_list_shows_only_profile_files_the_resolver_accepts(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    profiles = project / ".floe/profiles"
    add_profile(profiles, "dev")
    (profiles / "cache.yml").mkdir()
    (profiles / "odd.yexampleml").write_text("")
    _, out, _ = floe(monkeypatch, capsys, "profile", "list")
    assert out == f"  dev  {profiles / 'dev.yml'}\n"


def test_a_stale_active_name_does_not_fall_back_to_a_cwd_file(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (project / ".floe/active").write_text("dev\n")
    shutil.copy(PROFILE, project / "sub/dev")
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 1
    assert "profile not found: dev" in err
    assert ".floe/active" in err


def test_a_saved_name_resolves_in_the_profile_dirs_despite_a_cwd_file(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    (project / "sub/dev").write_text("not: a profile\n")
    assert floe(monkeypatch, capsys, "profile", "use", "dev")[0] == 0
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 0, err
    assert "Using profile dev (from .floe/active)" in err


def test_empty_floe_profile_disables_the_active_profile(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    add_profile(project / ".floe/profiles", "dev")
    (project / ".floe/active").write_text("gone\n")
    monkeypatch.setenv("FLOE_PROFILE", "")
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 0
    assert "Using profile" not in err
