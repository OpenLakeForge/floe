"""The Arrow stream the Iceberg and Delta sinks commit."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

import subprocess
import sys
from pathlib import Path
from typing import Literal

import polars as pl
import pyarrow as pa
import pytest

from floe.config.parse import parse_config
from floe.config.types import EntityConfig
from floe.errors import FloeRunError
from floe.write.arrow import record_batches


def entity(tmp_path: Path, kind: str) -> EntityConfig:
    (tmp_path / "config.yml").write_text(f"""
version: "0.3"
report: {{path: report}}
entities:
- name: e
  source: {{format: parquet, path: in.parquet}}
  sink: {{accepted: {{format: parquet, path: out}}}}
  policy: {{severity: warn}}
  schema: {{columns: [{{name: n, type: {kind}, nullable: false}}]}}
""")
    return parse_config(tmp_path / "config.yml").entities[0]


@pytest.mark.parametrize(
    ("kind", "stored", "top"),
    [("uint8", pa.int32(), 2**8 - 1), ("uint16", pa.int32(), 2**16 - 1), ("uint32", pa.int64(), 2**32 - 1)],
)
def test_an_unsigned_column_widens_to_a_type_that_holds_its_range(
    tmp_path: Path, kind: str, stored: pa.DataType, top: int
) -> None:
    dtype = {"uint8": pl.UInt8, "uint16": pl.UInt16, "uint32": pl.UInt32}[kind]
    frames = [pl.DataFrame({"n": [v]}, schema={"n": dtype}) for v in (0, top)]
    table = record_batches(entity(tmp_path, kind), iter(frames), ["n"], "Delta").read_all()
    assert table.schema.equals(pa.schema([pa.field("n", stored, nullable=False)]))
    assert table["n"].to_pylist() == [0, top]


@pytest.mark.parametrize("table", ["Iceberg", "Delta"])
def test_uint64_is_refused_with_the_name_of_the_format(tmp_path: Path, table: Literal["Iceberg", "Delta"]) -> None:
    frames = iter([pl.DataFrame({"n": [1]}, schema={"n": pl.UInt64})])
    with pytest.raises(FloeRunError) as err:
        record_batches(entity(tmp_path, "uint64"), frames, ["n"], table)
    assert str(err.value) == (
        f"entity.name=e sink.accepted.format={table.lower()} cannot store the uint64 column n: "
        f"{table} has no unsigned integers"
    )
    assert err.value.code == "run_not_supported"


def test_the_module_needs_neither_optional_extra() -> None:
    code = "import sys, floe.write.arrow; sys.exit(bool({'pyiceberg', 'deltalake'} & set(sys.modules)))"
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0
