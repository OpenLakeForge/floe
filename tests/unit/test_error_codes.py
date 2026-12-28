"""Typed error codes: the reference page lists them, and every raise site passes one."""

import ast
import json
import re
from pathlib import Path
from typing import Any, get_args

import pytest

import floe
from floe.errors import ErrorCode

REPO = Path(__file__).resolve().parents[2]
SRC = REPO / "src" / "floe"
PREFIX = {
    "FloeConfigError": "config_",
    "FloeIoError": "io_",
    "FloeRunError": "run_",
    "FloeStorageError": "storage_",
    "NoInputsError": "run_",
}


def _sites(path: Path) -> list[tuple[int, str, ast.Call]]:
    """Every `Floe…Error(...)` and `NoInputsError(...)` call, and every `fail(...)` call in config/validate/ (it builds a FloeConfigError)."""
    rel = path.relative_to(SRC).as_posix()
    out: list[tuple[int, str, ast.Call]] = []
    tree = ast.parse(path.read_text(encoding="utf-8"))
    # A helper that takes `code` forwards it; its callers are the sites (`fail`, `_pii_error`).
    forwarded = {
        id(inner)
        for fn in ast.walk(tree)
        if isinstance(fn, ast.FunctionDef) and any(a.arg == "code" for a in fn.args.kwonlyargs)
        for inner in ast.walk(fn)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            name = node.func.id
            if id(node) in forwarded:
                continue
            if re.fullmatch(r"(Floe\w*|NoInputs)Error", name):
                out.append((node.lineno, name, node))
            elif name in ("fail", "_pii_error") and rel.startswith("config/validate/"):
                out.append((node.lineno, "FloeConfigError", node))
    return out


def _code(call: ast.Call) -> ast.expr | None:
    return next((k.value for k in call.keywords if k.arg == "code"), None)


def test_the_errors_page_lists_exactly_the_error_codes() -> None:
    page = (REPO / "docs" / "reference" / "errors.md").read_text(encoding="utf-8")
    assert re.findall(r"^\| `(\w+)` \|", page, re.MULTILINE) == list(get_args(ErrorCode))


def test_every_raise_site_passes_a_code_whose_prefix_matches_its_class() -> None:
    codes = set(get_args(ErrorCode))
    for path in sorted(SRC.rglob("*.py")):
        rel = path.relative_to(SRC).as_posix()
        for line, cls, call in _sites(path):
            code = _code(call)
            assert code is not None, f"{rel}:{line} {cls} has no code="
            if isinstance(code, ast.Attribute) and code.attr == "code" and isinstance(code.value, ast.Name):
                # A wrapper that re-raises a caught error keeps its code (`code=e.code`); the
                # prefix of a code that is not known statically is not checked.
                continue
            assert isinstance(code, ast.Constant), f"{rel}:{line} code is not a literal"
            assert code.value in codes, f"{rel}:{line} unknown code {code.value!r}"
            if cls in PREFIX:
                assert str(code.value).startswith(PREFIX[cls]), f"{rel}:{line} {cls} with {code.value}"


def test_a_full_refresh_without_input_files_has_a_code(tmp_path: Path) -> None:
    (tmp_path / "in").mkdir()
    config = tmp_path / "config.yml"
    config.write_text(
        """version: "0.3"
report: {path: report}
entities:
  - name: orders
    incremental_mode: file
    source: {format: csv, path: in}
    sink: {accepted: {format: parquet, path: out}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
"""
    )
    events: list[Any] = []
    floe.set_observer(events.append)
    try:
        with pytest.raises(floe.FloeRunError, match="no input files matched") as err:
            floe.run(str(config), full_refresh=True)
    finally:
        floe.clear_observer()
    assert err.value.code == "run_invalid_input"
    [failure] = tmp_path.glob("report/run_*/run.failure.json")
    assert json.loads(failure.read_text())["error"]["code"] == "run_invalid_input"
    assert events[-1]["error_code"] == "run_invalid_input"
