"""A wide table: `DataFrame.schema` builds every column on each access, so the code reads it once per frame."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false
# ^ the Iceberg sink's Arrow stream is built directly: a whole run needs a catalog; pyarrow ships no type stubs

from collections.abc import Callable
from functools import partial
from pathlib import Path

import polars as pl
import pytest

from floe.config.parse import parse_config
from floe.config.types import EntityConfig
from floe.contract.diff import diff_entity
from floe.run.entity import run_entity
from floe.write.arrow import record_batches


def _entity(work: Path, width: int, fmt: str = "parquet") -> EntityConfig:
    names = [f"c{i}" for i in range(width)]
    work.mkdir()
    (work / "in.csv").write_text(f"{','.join(names)}\n{','.join('5' * width)}\n")
    (work / "config.yml").write_text(f"""
version: "0.3"
report: {{path: report}}
entities:
- name: wide
  source: {{format: csv, path: in.csv, options: {{separator: ","}}}}
  sink: {{accepted: {{format: {fmt}, path: out}}}}
  policy: {{severity: warn}}
  schema: {{columns: [{", ".join(f"{{name: {n}, type: int64, min: 0}}" for n in names)}]}}
""")
    return parse_config(work / "config.yml").entities[0]


def _run(work: Path, width: int, fmt: str) -> None:
    assert run_entity(_entity(work, width, fmt), work, "0.3").report["results"]["accepted_total"] == 1


def _iceberg(work: Path, width: int) -> None:
    names = [f"c{i}" for i in range(width)]
    frame = pl.DataFrame({n: [5] for n in names})
    assert record_batches(_entity(work, width), iter([frame]), names, "Iceberg").read_all().num_rows == 1


def _diff(work: Path, width: int) -> None:
    assert diff_entity(_entity(work, width), work / "in.csv") == []


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(partial(_run, fmt="parquet"), id="parquet"),
        pytest.param(partial(_run, fmt="delta"), id="delta"),
        pytest.param(_iceberg, id="iceberg"),
        pytest.param(_diff, id="contract-diff"),
    ],
)
def test_the_schema_is_not_built_once_per_column(
    case: Callable[[Path, int], None], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    build, builds = pl.DataFrame.schema.fget, 0
    assert build is not None

    def counted(df: pl.DataFrame) -> pl.Schema:
        nonlocal builds
        builds += 1
        return build(df)

    monkeypatch.setattr(pl.DataFrame, "schema", property(counted))
    case(tmp_path / "narrow", 2)
    narrow, builds = builds, 0
    case(tmp_path / "wide", 20)
    assert builds == narrow
