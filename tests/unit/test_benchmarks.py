"""The benchmark runner (#1459) on a small input: the same data every time, and a result with the documented fields."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
# ^ the runner is a script put on sys.path, which pyright does not follow

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import polars as pl
import pytest

SCRIPT = Path(__file__).parents[2] / "scripts" / "benchmarks" / "ingest.py"
sys.path.insert(0, str(SCRIPT.parent))

import ingest  # pyright: ignore[reportMissingImports]  # script on the sys.path entry above
from ingest import Case, frame, generate  # pyright: ignore[reportMissingImports]  # script on the sys.path entry above

CASE = Case("csv", "parquet", "id", 1000, 3, 500, 0.01, 0.9, 0.1, "local", False)


def test_the_input_is_a_function_of_the_arguments(tmp_path: Path) -> None:
    for name in ("a", "b"):
        generate(CASE, tmp_path / name)
    first, second = ([p.read_bytes() for p in sorted((tmp_path / n).iterdir())] for n in ("a", "b"))
    assert first == second
    assert len(first) == 3
    assert sum(body.count(b"\n") - 1 for body in first) == 1000  # a header per file


@pytest.mark.parametrize("fmt", ["csv", "json", "ndjson", "parquet", "avro"])
def test_a_file_written_in_chunks_holds_every_row(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str) -> None:
    monkeypatch.setattr(ingest, "CHUNK", 7)
    case = replace(CASE, format=fmt, rows=50, files=3)
    generate(case, tmp_path / "in")
    read = {
        "csv": lambda p: pl.read_csv(p, try_parse_dates=True, schema_overrides={"code": pl.String}),
        "json": lambda p: pl.read_json(p, schema_overrides={"event_date": pl.Date}),
        "ndjson": lambda p: pl.read_ndjson(p, schema_overrides={"event_date": pl.Date}),
        "parquet": pl.read_parquet,
        "avro": pl.read_avro,
    }[fmt]
    got = pl.concat([read(p) for p in sorted((tmp_path / "in").iterdir())])
    assert got.equals(frame(case, 0, 50))


@pytest.mark.parametrize(("rows", "files"), [(1000, 300), (10, 8), (10, 10), (1000, 1)])
def test_the_input_has_the_requested_number_of_files(tmp_path: Path, rows: int, files: int) -> None:
    generate(replace(CASE, rows=rows, files=files), tmp_path / "in")
    assert len(list((tmp_path / "in").iterdir())) == files


@pytest.mark.parametrize("share", [0.0, 0.01, 0.1, 0.4, 0.75, 1.0])
@pytest.mark.parametrize("distinct", [1.0, 0.9, 0.5])
def test_the_input_has_the_requested_shares(share: float, distinct: float) -> None:
    case = replace(CASE, history_rows=1000, reject_rate=share, target_hits=share, distinct_ratio=distinct)
    df = frame(case, 0, case.rows)
    ids = df["id"]
    assert ids.n_unique() == 1000 * distinct
    assert abs(df["customer"].null_count() - 1000 * share) <= 1
    assert abs((ids < 1000).sum() - 1000 * share) <= 2  # within one per round of the distinct ids
    assert ids.min() is not None and ids.is_between(0, 1999).all()


def test_a_smoke_run_checks_its_counts_and_writes_the_result(tmp_path: Path) -> None:
    out = tmp_path / "result.json"
    options = "--rows 1000 --files 3 --formats csv --keys id --history-rows 500 --distinct-ratio 0.9 --target-hits 0.1"
    subprocess.run([sys.executable, str(SCRIPT), *options.split(), "--out", str(out)], check=True)

    result = json.loads(out.read_text())
    assert result["schema"] == 1
    assert {"python", "packages", "cpu", "cpus", "ram_mib", "disk_free_mib"} <= set(result["environment"])
    (row,) = result["results"]
    # 900 ids, 90 of them in the output; the last 100 rows repeat the first 100 ids. Rejected: the 90 + 10 hits, which
    # include the 10 rows without a customer, and the other 90 repeats
    assert (row["accepted"], row["rejected"]) == (810, 190)
    assert {
        "seconds",
        "rows_per_s",
        "input_mib_per_s",
        "peak_rss_mib",
        "peak_temp_mib",
        "timings_ms",
        "unique_seed_ms",
        "commit_requests",
        "files_written",
        "small_files_count",
    } <= set(row)
