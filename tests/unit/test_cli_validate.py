"""`floe validate` (Rust: `crates/floe-cli/tests/validate_output.rs`)."""

import argparse
import os
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from floe._cli import _selectors, main  # pyright: ignore[reportPrivateUsage] -- a usage error has no public surface for its code
from floe.errors import FloeConfigError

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


def test_validate_default_output_is_human_text(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = floe(monkeypatch, capsys, "validate", "-c", str(CONFIG))
    assert code == 0
    assert out == (
        f"Config valid: {os.path.realpath(CONFIG)}\n"
        "Version: 0.8\n"
        "Report: ./report\n"
        "Entities: 1\n"
        "Entity: orders\n"
        "  Source: csv (./in/orders.csv)\n"
        "  Sink accepted: parquet (./out/accepted/orders)\n"
        "  Sink rejected: csv (./out/rejected/orders)\n"
        "  Severity: reject\n"
        f"Next: floe run -c {os.path.realpath(CONFIG)}\n"
    )


def test_validate_with_profile_includes_profile_in_next_command(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = floe(
        monkeypatch, capsys, "validate", "-c", str(CONFIG), "--profile", str(PROFILE)
    )
    assert code == 0
    assert out.endswith(
        f"Next: floe run -c {os.path.realpath(CONFIG)} -p {os.path.realpath(PROFILE)}\n"
    )


def test_validate_with_output_flag_is_rejected(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = floe(
        monkeypatch, capsys, "validate", "-c", str(CONFIG), "--output", "json"
    )
    assert code == 64  # EX_USAGE: 2 is an aborted run
    assert err.startswith("error: unexpected argument '--output' found\n")


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (("state", "inspect", "-c", "x.yml"), "floe state inspect: error: the following arguments are required: --entity\n"),
        (("maintain", "-c", "x.yml", "--retain-last", "two"), "floe maintain: error: argument --retain-last: invalid int value: 'two'\n"),
        (("nope",), "floe: error: argument command: invalid choice: 'nope'"),
    ],
)  # fmt: skip
def test_a_usage_error_exits_64_not_the_aborted_code(
    argv: tuple[str, ...],
    message: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, "argv", ["floe", *argv])
    with pytest.raises(SystemExit) as exit_:
        main()
    assert exit_.value.code == 64
    assert message in capsys.readouterr().err


def test_validate_invalid_config_sets_exit_1_and_error_text(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "invalid.yml").write_text('version: "0.2"\nentities: []\n')
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", str(tmp_path / "invalid.yml"))  # fmt: skip
    assert code == 1
    assert err.startswith("Error: ")


def test_validate_profile_only_output_is_human_text(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = floe(monkeypatch, capsys, "validate", "--profile", str(PROFILE))
    assert code == 0
    assert (
        out == "Profile valid: dev\nSchema: floe/v1/EnvironmentProfile\nCatalogs: 0\n"
    )


def test_validate_without_config_or_profile_fails(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = floe(monkeypatch, capsys, "validate")
    assert code == 1
    assert err == "Error: floe validate requires --config unless --profile is provided\n"  # fmt: skip


def test_validate_checks_the_entity_selection(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = floe(
        monkeypatch, capsys, "validate", "-c", str(CONFIG), "--entities", "orders,zz"
    )
    assert code == 1
    assert err == "Error: entities not found: zz\n"


def test_validate_accepts_the_tutorial_example_config(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = floe(
        monkeypatch, capsys, "validate", "-c", str(REPO / "example/config.yml")
    )
    assert (code, err) == (0, "")


def test_validate_remote_config_is_refused(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = floe(monkeypatch, capsys, "validate", "-c", "s3://b/config.yml")
    assert code == 1
    assert (
        err
        == "Error: s3://b/config.yml: a config must be a local path; download it first\n"
    )


def test_a_cli_usage_error_carries_a_code() -> None:
    with pytest.raises(FloeConfigError) as err:
        _selectors(Mock(), argparse.Namespace(domain="d", entities=["e"]))
    assert err.value.code == "config_conflict"


ARCHIVE_CONFIG = """\
version: "0.8"
entities:
  - name: orders
    incremental_mode: archive
    source: {format: csv, path: in}
    sink: {accepted: {format: parquet, path: out}, archive: {path: done}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
"""
ARCHIVE_WARNING = "warn: entity.name=orders sink.archive deletes source files under profile dev; turn it off when the source is shared or read-only\n"  # fmt: skip


@pytest.mark.parametrize("command", ["validate", "run"])
def test_1668_an_archive_under_a_profile_warns(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: str,
) -> None:
    """Profiles may share a source, and an archive deletes it for all of them; Floe cannot tell, so it warns."""
    monkeypatch.setenv("FLOE_PROFILE", "")
    (tmp_path / "in").mkdir()
    (tmp_path / "in/a.csv").write_text("id\n1\n")
    (tmp_path / "config.yml").write_text(ARCHIVE_CONFIG)
    (tmp_path / "p.yml").write_text("apiVersion: floe/v1\nkind: EnvironmentProfile\nmetadata: {name: dev}\n")  # fmt: skip
    extra = ["--dry-run"] if command == "run" else []
    code, _, err = floe(monkeypatch, capsys, command, "-c", str(tmp_path / "config.yml"), *extra)  # fmt: skip
    assert code == 0
    assert "sink.archive" not in err
    code, _, err = floe(monkeypatch, capsys, command, "-c", str(tmp_path / "config.yml"), "-p", str(tmp_path / "p.yml"), *extra)  # fmt: skip
    assert code == 0
    assert ARCHIVE_WARNING in err
