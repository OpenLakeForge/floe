"""The local copy of a Delta table's keys, joined by each chunk of an append."""

# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# ^ pyarrow ships no type stubs

from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, write_deltalake
from polars.testing import assert_frame_equal

from floe.delta.unique import cache_table_keys
from floe.errors import FloeRunError

AT = datetime(2024, 1, 2, 3, 4, 5, 123456)
TYPES = {
    "i8": pa.array([1, None, -3], pa.int8()),
    "i64": pa.array([2**62, None, -3], pa.int64()),
    "f32": pa.array([1.5, None, float("nan")], pa.float32()),
    "f64": pa.array([-0.0, None, float("nan")], pa.float64()),
    "flag": pa.array([True, None, False]),
    "text": pa.array(["a", None, ""]),
    "code": pa.array(["x", None, "x"]).dictionary_encode(),
    "raw": pa.array([b"a", None, b"\xff"]),
    "day": pa.array([AT.date(), None, date(1, 1, 1)]),
    "at": pa.array([AT.replace(tzinfo=UTC), None, datetime(1, 1, 1, tzinfo=UTC)], pa.timestamp("us", "UTC")),
    "local": pa.array([AT, None, datetime(1, 1, 1)], pa.timestamp("us")),
    "price": pa.array([Decimal("1.23"), None, Decimal("-9.99")], pa.decimal128(10, 2)),
    "big": pa.array([Decimal(10) ** 37, None, Decimal(-1)], pa.decimal128(38, 0)),
    "empty": pa.nulls(3, pa.string()),
}


def test_scan_batches_share_row_groups(tmp_path: Path) -> None:
    write_deltalake(str(tmp_path / "t"), pa.table({"id": pa.array(range(200_000), pa.int64())}))
    table = DeltaTable(str(tmp_path / "t"))
    batches = len(list(pa.RecordBatchReader.from_stream(table.scan(columns=["id"]))))
    assert batches > 20
    assert cache_table_keys(table, [["id"]], {}, tmp_path / "keys.parquet")
    assert pq.read_metadata(tmp_path / "keys.parquet").num_row_groups < batches / 5
    assert pl.read_parquet(tmp_path / "keys.parquet")["id"].sort().to_list() == list(range(200_000))


@pytest.mark.parametrize("rows", [3, 0])
@pytest.mark.parametrize("mapping", ["none", "name"])
def test_the_copy_keeps_values_and_types(tmp_path: Path, rows: int, mapping: str) -> None:
    source = pa.table(TYPES).slice(0, rows)
    write_deltalake(str(tmp_path / "t"), source, configuration={"delta.columnMapping.mode": mapping})
    keys = [[f"run_{n}"] for n in TYPES]
    stored = {f"run_{n}": n for n in TYPES}
    assert cache_table_keys(DeltaTable(str(tmp_path / "t")), keys, stored, tmp_path / "keys.parquet")
    expected = pl.DataFrame(source).with_columns(pl.col("code").cast(pl.String))
    assert_frame_equal(pl.read_parquet(tmp_path / "keys.parquet"), expected, check_column_order=False, check_exact=True)


def test_a_missing_data_file_is_a_run_error(tmp_path: Path) -> None:
    write_deltalake(str(tmp_path / "t"), pa.table({"id": [1]}))
    table = DeltaTable(str(tmp_path / "t"))
    next((tmp_path / "t").glob("*.parquet")).unlink()
    with pytest.raises(FloeRunError, match="^delta unique seed scan failed: ") as e:
        cache_table_keys(table, [["id"]], {}, tmp_path / "keys.parquet")
    assert e.value.code == "run_catalog_error"
