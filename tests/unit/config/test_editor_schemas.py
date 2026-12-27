"""`schemas/*.schema.yaml`, which editors use, agree with what Floe accepts."""

from pathlib import Path
from typing import Any

import pytest
import yaml
from jsonschema import Draft202012Validator

import floe
from floe.config.parse import parse_config
from floe.config.yaml import load_single_doc
from floe.errors import FloeError

ROOT = Path(__file__).parents[3]
# Any: the stubs type an instance as JSON, and a parsed YAML document is an `object`
SCHEMAS: dict[str, Any] = {
    name: Draft202012Validator(yaml.safe_load((ROOT / f"schemas/{name}.schema.yaml").read_text()))
    for name in ("project", "sources", "domains", "entity", "profile")
}
CONFIGS = [path for top in ("conformance", "example") for path in sorted((ROOT / top).rglob("config*.yml"))]

ORDERS = """
version: "1.8"
entities:
  - name: orders
    source: {format: csv, path: in}
    sink: {write_mode: append, accepted: {format: parquet, path: out}}
    policy: {severity: warn}
    schema:
      primary_key: [id]
      columns: [{name: id, type: string}]
"""


def accepted(path: Path, profile: Path | None = None) -> bool:
    try:
        floe.validate(str(path), profile_path=str(profile) if profile else None)
    except FloeError:
        return False
    return True


def documents(config: Path) -> list[tuple[str, Path]]:
    """The accepted config and the files it includes, each with the schema for it."""
    found = [("project", config)] if accepted(config) else []
    for path in parse_config(config).config_files[1:] if found else []:
        doc: Any = load_single_doc(path)
        found.append(("sources" if "sources" in doc else "entity" if "schema" in doc else "domains", path))
    profile = config.with_name("profile.yml")
    if profile.exists() and accepted(config, profile):
        found.append(("profile", profile))
    return found


def test_the_schema_accepts_what_floe_accepts() -> None:
    checked = [document for config in CONFIGS for document in documents(config)]

    refused = [
        f"{path.relative_to(ROOT)}: {error.json_path} {error.message[:200]}"
        for schema, path in checked
        for error in SCHEMAS[schema].iter_errors(load_single_doc(path))
    ]

    assert not refused
    assert {schema for schema, _ in checked} == set(SCHEMAS)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param('"1.8"', '"1"', id="version without a minor"),
        pytest.param('"1.8"', '"0.0"', id="version before 0.1"),
        pytest.param("format: csv", "format: fixed", id="fixed-width source"),
        pytest.param("format: parquet", "format: duckdb", id="DuckDB sink"),
        pytest.param("append, accepted: {format: parquet", "merge_scd1, accepted: {format: delta", id="merge on Delta"),
        pytest.param(
            "append, accepted: {format: parquet", "merge_scd1, accepted: {format: parquet", id="merge on Parquet"
        ),
        pytest.param("type: string", "type: time", id="time column"),
        pytest.param("type: string", "type: decimal", id="decimal without a precision"),
        pytest.param("type: string", "type: 'decimal(39,2)'", id="decimal with too many digits"),
        pytest.param(
            "columns:", "schema_evolution: {mode: add_columns}\n      columns:", id="schema evolution on Parquet"
        ),
    ],
)
def test_the_schema_refuses_what_floe_refuses(tmp_path: Path, old: str, new: str) -> None:
    config = tmp_path / "config.yml"
    config.write_text(ORDERS)
    assert accepted(config)
    assert SCHEMAS["project"].is_valid(load_single_doc(config))

    assert ORDERS.count(old) == 1
    config.write_text(ORDERS.replace(old, new))

    assert not accepted(config)
    assert not SCHEMAS["project"].is_valid(load_single_doc(config))
