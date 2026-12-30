"""The benchmark runner (#1459) on a small input: the same data every time, and a result with the documented fields."""

# pyright: reportUnknownVariableType=false
# ^ the runner is a script put on sys.path, which pyright does not follow

import json
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).parents[2] / "scripts" / "benchmarks" / "ingest.py"
sys.path.insert(0, str(SCRIPT.parent))

from ingest import Case, generate  # pyright: ignore[reportMissingImports]  # script on the sys.path entry above

CASE = Case("csv", "parquet", "id", 1000, 3, 500, 0.01, 0.9, 0.1, "local", False)


def test_the_input_is_a_function_of_the_arguments(tmp_path: Path) -> None:
    for name in ("a", "b"):
        generate(CASE, tmp_path / name)
    first, second = ([p.read_bytes() for p in sorted((tmp_path / n).iterdir())] for n in ("a", "b"))
    assert first == second
    assert len(first) == 3
    assert sum(body.count(b"\n") - 1 for body in first) == 1000  # a header per file


def test_a_smoke_run_checks_its_counts_and_writes_the_result(tmp_path: Path) -> None:
    out = tmp_path / "result.json"
    options = "--rows 1000 --files 3 --formats csv --keys id --history-rows 500 --distinct-ratio 0.9 --target-hits 0.1"
    subprocess.run([sys.executable, str(SCRIPT), *options.split(), "--out", str(out)], check=True)

    result = json.loads(out.read_text())
    assert result["schema"] == 1
    assert {"python", "packages", "cpu", "cpus", "ram_mib", "disk_free_mib"} <= set(result["environment"])
    (row,) = result["results"]
    # ids 400 to 499 hit the history, twice each as row % 900 repeats them; 8 other rows have no customer
    assert (row["accepted"], row["rejected"]) == (792, 208)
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
