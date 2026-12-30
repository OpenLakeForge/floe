"""Opt-in ingestion benchmark (#1459): one entity, large inputs, optionally onto an output that already holds rows.

    uv run python scripts/benchmarks/ingest.py --rows 1000000 --formats csv,parquet --sinks parquet,delta --out bench.json

The input is a pure function of the arguments. Every measured run is a child process, so its peak RSS is its own, and
its accepted and rejected counts are checked against the generated data. See `scripts/benchmarks/README.md`.
"""

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import asdict, dataclass, replace
from importlib.metadata import PackageNotFoundError, version
from itertools import pairwise, product
from pathlib import Path
from typing import Any

import polars as pl
from polars.io.plugins import register_io_source

from floe.config.parse import parse_config
from floe.run import run, sinks

RESULT_SCHEMA = 1
FORMATS = ("csv", "json", "ndjson", "parquet", "avro")
# sink name -> (accepted format, write mode)
SINKS = {
    "parquet": ("parquet", "append"),
    "delta": ("delta", "append"),
    "iceberg": ("iceberg", "append"),
    "iceberg_scd1": ("iceberg", "merge_scd1"),
    "iceberg_scd2": ("iceberg", "merge_scd2"),
}
KEYS: dict[str, list[str]] = {"none": [], "id": ["id"], "composite": ["region", "code"]}
PACKAGES = ("floe-python", "polars", "pyarrow", "pyiceberg", "deltalake", "duckdb")
CHUNK = 1_000_000
SCHEMA = {
    "id": pl.Int64,
    "region": pl.String,
    "code": pl.String,
    "customer": pl.String,
    "amount": pl.Float64,
    "event_date": pl.Date,
}

CONFIG = """\
version: "0.3"
{lake}report: {{path: ./report}}
domains: [{{name: {domain}}}]
entities:
  - name: orders
    domain: {domain}
    source: {{format: {format}, path: ./{source}, options: {options}}}
    sink:
      write_mode: {mode}
      accepted: {accepted}
      rejected: {{format: csv, path: ./rejected{local}}}
    policy: {{severity: reject}}
    schema:
{key}      columns:
        - {{name: id, type: int64, nullable: false}}
        - {{name: region, type: string}}
        - {{name: code, type: string}}
        - {{name: customer, type: string, nullable: false}}
        - {{name: amount, type: float64}}
        - {{name: event_date, type: date}}
"""
LAKE = """\
storages:
  default: local
  definitions:
    - {{name: local, type: local}}
    - {{name: lake, type: s3, bucket: warehouse, region: us-east-1, endpoint: "{s3}", path_style_access: true, prefix: spike}}
catalogs:
  default: polaris
  definitions:
    - {{name: polaris, type: rest, uri: "{uri}", warehouse: spike, credential: "spike-client:spike-secret", scope: "PRINCIPAL_ROLE:ALL"}}
"""


@dataclass(frozen=True)
class Case:
    format: str
    sink: str
    key: str
    rows: int
    files: int
    history_rows: int
    reject_rate: float
    distinct_ratio: float
    target_hits: float
    storage: str
    cold: bool


def _share(n: pl.Series, share: float) -> pl.Series:
    """True for `share` of the numbers, spread evenly: within one of it over any run of them."""
    return ((n + 1) * share).floor() > (n * share).floor()


def frame(case: Case, start: int, stop: int) -> pl.DataFrame:
    """Rows `start` to `stop` of the batch: the hits take the history's last ids in order, the others follow them."""
    row = pl.int_range(start, stop, eager=True).alias("row")
    key = row % max(1, round(case.rows * case.distinct_ratio))  # numbers the distinct ids; a repeat comes a round later
    hits = (key * case.target_hits).floor().cast(pl.Int64)  # among the ids before this one
    old = case.history_rows - _hits(case) + hits
    ids = pl.select(id=pl.when(_share(key, case.target_hits)).then(old).otherwise(case.history_rows + key - hits))["id"]
    return _columns(ids, _share(row, case.reject_rate), 0.5)


def _hits(case: Case) -> int:
    """How many distinct ids of the batch the output already holds."""
    return int(max(1, round(case.rows * case.distinct_ratio)) * case.target_hits)


def _columns(ids: pl.Series, bad: pl.Series, bump: float) -> pl.DataFrame:
    return pl.select(
        id=ids,
        region=pl.format("region-{}", ids % 7),
        code=pl.format("{}", ids),
        customer=pl.when(~bad).then(pl.format("customer-{}", ids * 7919 % 1_000_003)),
        amount=(ids % 100_003) / 4 + bump,
        event_date=pl.date(2026, 1, 1) + pl.duration(days=pl.lit(ids % 365)),
    )


def expected(case: Case) -> tuple[int, int]:
    """(accepted, rejected): a bad row is rejected and claims no key; a key takes one row and none the history has."""
    # ponytail: a keyed case holds 8 bytes per row here, in the parent process, not in the measured one
    accepted = 0
    seen: list[pl.Series] = []
    for start in range(0, case.rows, CHUNK):
        ids = frame(case, start, min(case.rows, start + CHUNK)).filter(pl.col("customer").is_not_null())["id"]
        if case.key == "none":
            accepted += len(ids)
        else:
            seen.append(ids if SINKS[case.sink][1] != "append" else ids.filter(ids >= case.history_rows))
    if seen:
        accepted = pl.concat(seen).n_unique()
    return accepted, case.rows - accepted


def write(frames: Iterator[pl.DataFrame], path: Path, fmt: str) -> None:
    """One input file, streamed, but for Avro."""
    if fmt == "avro":
        # ponytail: Polars writes an Avro file in one go, so it is held in memory; raise `--files` for large inputs
        pl.concat(frames).write_avro(path)
    elif fmt == "json":
        with path.open("w") as handle:
            for n, df in enumerate(frames):
                handle.write(("," if n else "[") + df.write_json()[1:-1])
            handle.write("]")
    else:

        def source(columns: Any, predicate: Any, n_rows: Any, batch_size: Any) -> Iterator[pl.DataFrame]:
            yield from frames  # a sink of the whole source asks for no subset

        lazy = register_io_source(source, schema=SCHEMA)
        {"csv": lazy.sink_csv, "ndjson": lazy.sink_ndjson, "parquet": lazy.sink_parquet}[fmt](path)


def generate(case: Case, out: Path) -> None:
    out.mkdir()
    bounds = [case.rows * n // case.files for n in range(case.files + 1)]
    for n, (start, stop) in enumerate(pairwise(bounds)):
        frames = (frame(case, at, min(stop, at + CHUNK)) for at in range(start, stop, CHUNK))
        write(frames, out / f"part-{n:04d}.{case.format}", case.format)


def generate_history(rows: int, out: Path) -> None:
    out.mkdir()
    for n, start in enumerate(range(0, rows, CHUNK)):
        ids = pl.int_range(start, min(rows, start + CHUNK), eager=True)
        good = pl.repeat(False, len(ids), eager=True)
        _columns(ids, good, 0.0).write_parquet(out / f"part-{n:04d}.parquet")


def config(case: Case, domain: str, source: str) -> str:
    fmt, mode = SINKS[case.sink]
    lake = case.storage == "s3" or fmt == "iceberg"
    accepted = f"{{format: {fmt}, path: {domain}/accepted" + (", storage: lake" if lake else "")
    options = {"json": "{json_mode: array}", "ndjson": "{json_mode: ndjson}", "csv": '{header: true, separator: ","}'}
    return CONFIG.format(
        lake=LAKE.format(s3=os.environ["FLOE_S3_ENDPOINT"], uri=os.environ.get("FLOE_POLARIS_URI")) if lake else "",
        local=", storage: local" if lake else "",
        domain=domain,
        format="json" if case.format == "ndjson" else case.format,
        source=source,
        options=options.get(case.format, "{}"),
        mode=mode,
        accepted=accepted + (", iceberg: {catalog: polaris}}" if fmt == "iceberg" else "}"),
        key=f"      primary_key: {json.dumps(KEYS[case.key])}\n" if KEYS[case.key] else "",
    )


def _proc(path: str, field: str) -> str:
    """The value of the first `field: value` line of a /proc file, empty when it has none."""
    lines = (line.split(":", 1) for line in Path(path).read_text().splitlines())
    return next((line[1].strip() for line in lines if line[0].strip() == field), "")


def child(config_path: Path, run_id: str) -> None:
    """One Floe run, in its own process: prints its measurements as JSON."""
    spent = {"unique_seed_ms": 0.0}
    commits = {"commit_requests": 0, "commit_ms": 0.0}

    def seed_timed(cls: type[sinks.AcceptedSink]) -> None:
        original = cls.save_keys

        def save_keys(self: sinks.AcceptedSink, directory: Path) -> None:
            started = time.monotonic()
            original(self, directory)
            spent["unique_seed_ms"] += (time.monotonic() - started) * 1000

        cls.save_keys = save_keys

    # `timings_ms` has no phase for the read of the output's existing keys
    for cls in (sinks.ParquetSink, sinks.DeltaSink, sinks.IcebergSink):
        seed_timed(cls)
    with suppress(ImportError):
        from pyiceberg.catalog.rest import RestCatalog

        commit = RestCatalog.commit_table

        def commit_table(self: RestCatalog, *args: Any, **kwargs: Any) -> Any:
            started = time.monotonic()
            commits["commit_requests"] += 1
            try:
                return commit(self, *args, **kwargs)
            finally:
                commits["commit_ms"] += (time.monotonic() - started) * 1000

        RestCatalog.commit_table = commit_table

    root = parse_config(config_path, {})
    started = time.monotonic()
    report = run(config_path, root, run_id=run_id).entity_reports[0]
    seconds = time.monotonic() - started
    peak = _proc("/proc/self/status", "VmHWM").split()[0]
    output = report["accepted_output"]
    print(
        json.dumps(
            {
                "seconds": round(seconds, 3),
                "peak_rss_mib": int(peak) // 1024,
                "accepted": report["results"]["accepted_total"],
                "rejected": report["results"]["rejected_total"],
                "timings_ms": report["timings_ms"],
                **{k: round(v) for k, v in spent.items()},
                # null: the sink does not commit through PyIceberg (Parquet, Delta, DuckDB's merges)
                **{k: round(v) if commits["commit_requests"] else None for k, v in commits.items()},
                **{k: output[k] for k in ("files_written", "small_files_count", "total_bytes_written")},
            }
        )
    )


def _size(directory: Path) -> int:
    total = 0
    for root, dirs, files in os.walk(directory):  # `rglob` fails on a directory deleted meanwhile on Python 3.11
        for name in (*dirs, *files):
            with suppress(FileNotFoundError):  # the run deletes its files meanwhile
                total += os.lstat(os.path.join(root, name)).st_blocks * 512
    return total


def _evict(directory: Path) -> None:
    """Drop the files under `directory` from the page cache; a remote output stays as it is."""
    for path in directory.rglob("*"):
        if path.is_file():
            fd = os.open(path, os.O_RDONLY)
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)


def floe(config_path: Path, run_id: str) -> dict[str, Any]:
    """`child` in a process of its own, with the peak size of its temp directory."""
    temp = config_path.parent / "tmp"
    temp.mkdir(exist_ok=True)
    command = [sys.executable, __file__, "--child", str(config_path), run_id]
    peak = 0
    with (
        tempfile.TemporaryFile("w+") as out,
        subprocess.Popen(command, stdout=out, env={**os.environ, "TMPDIR": str(temp)}) as process,
    ):
        while process.poll() is None:
            peak = max(peak, _size(temp))
            time.sleep(0.05)
        out.seek(0)
        lines = out.read().splitlines()
    if process.returncode:
        raise SystemExit(f"the run of {config_path} failed")
    return {**json.loads(lines[-1]), "peak_temp_mib": peak // 2**20}


def measure(case: Case, root: Path, repeat: int) -> Iterator[dict[str, Any]]:
    want = expected(case)
    for n in range(repeat):
        work = root / f"{case.format}-{case.sink}-{case.key}-{n}"
        work.mkdir()
        domain = f"b{uuid.uuid4().hex[:8]}"  # a new output each time: the catalog and the bucket keep the old ones
        if case.history_rows:
            generate_history(case.history_rows, work / "history")
            merge = SINKS[case.sink][1] != "append"
            seed = replace(case, format="parquet", key=case.key if merge else "none")
            (work / "history.yml").write_text(config(seed, domain, "history"))
            floe(work / "history.yml", "history")
            shutil.rmtree(work / "history")
        generate(case, work / "in")
        (work / "config.yml").write_text(config(case, domain, "in"))
        input_bytes = sum(p.stat().st_size for p in (work / "in").iterdir())
        if case.cold:
            _evict(work)
        result = floe(work / "config.yml", "bench")
        if (got := (result["accepted"], result["rejected"])) != want:
            raise SystemExit(f"{work.name}: (accepted, rejected) is {got}, expected {want}")
        shutil.rmtree(work)
        yield {
            **asdict(case),
            "repeat": n,
            "input_bytes": input_bytes,
            "rows_per_s": round(case.rows / result["seconds"]),
            "input_mib_per_s": round(input_bytes / 2**20 / result["seconds"], 1),
            **result,
        }


def _version(package: str) -> str | None:
    with suppress(PackageNotFoundError):
        return version(package)
    return None


def environment(root: Path) -> dict[str, Any]:
    return {
        "python": platform.python_version(),
        "packages": {p: _version(p) for p in PACKAGES},
        "platform": platform.platform(),
        "cpu": _proc("/proc/cpuinfo", "model name"),
        "cpus": os.cpu_count(),
        "ram_mib": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // 2**20,
        "disk_free_mib": shutil.disk_usage(root).free // 2**20,
    }


def _choices(allowed: Any) -> Any:
    def parse(text: str) -> list[str]:
        names = text.split(",")
        if unknown := [n for n in names if n not in allowed]:
            raise argparse.ArgumentTypeError(f"{unknown[0]} is not one of {', '.join(allowed)}")
        return names

    return parse


def main(argv: list[str]) -> None:
    if argv[:1] == ["--child"]:
        return child(Path(argv[1]), argv[2])
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=100_000, help="rows of the measured batch")
    parser.add_argument("--files", type=int, default=1, help="input files the batch is split into")
    parser.add_argument("--formats", type=_choices(FORMATS), default=["csv"], help=",".join(FORMATS))
    parser.add_argument("--sinks", type=_choices(SINKS), default=["parquet"], help=",".join(SINKS))
    parser.add_argument("--keys", type=_choices(KEYS), default=["none"], help="unique key: " + ",".join(KEYS))
    parser.add_argument("--history-rows", type=int, default=0, help="rows the output holds before the measured run")
    parser.add_argument("--reject-rate", type=float, default=0.01, help="share of rows with a null `customer`")
    parser.add_argument("--distinct-ratio", type=float, default=1.0, help="distinct ids over rows")
    parser.add_argument("--target-hits", type=float, default=0.0, help="share of rows whose id the output holds")
    parser.add_argument("--storage", choices=("local", "s3"), default="local", help="of a Parquet or Delta output")
    parser.add_argument("--cold", action="store_true", help="drop the local files from the page cache first")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--workdir", type=Path, default=None, help="default: a temporary directory")
    parser.add_argument("--out", type=Path, required=True, help="the JSON result")
    args = parser.parse_args(argv)
    remote = args.storage == "s3" or any(SINKS[s][0] == "iceberg" for s in args.sinks)
    if remote and not {"FLOE_S3_ENDPOINT", "FLOE_POLARIS_URI"} <= set(os.environ):
        parser.error("set FLOE_S3_ENDPOINT and FLOE_POLARIS_URI for an iceberg sink or --storage s3")
    if any(SINKS[s][1] != "append" for s in args.sinks) and "none" in args.keys:
        parser.error("an iceberg_scd1 or iceberg_scd2 sink needs --keys id or composite")
    if not args.history_rows and args.target_hits:
        parser.error("--target-hits needs --history-rows")
    if not 1 <= args.files <= args.rows:
        parser.error("--files must be between 1 and --rows")
    if not all(0 <= share <= 1 for share in (args.reject_rate, args.distinct_ratio, args.target_hits)):
        parser.error("--reject-rate, --distinct-ratio and --target-hits are shares between 0 and 1")
    if max(1, round(args.rows * args.distinct_ratio)) * args.target_hits > args.history_rows:
        parser.error("--target-hits asks for more ids than --history-rows holds")
    if args.workdir:
        args.workdir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="floe-bench-", dir=args.workdir) as temp:
        root = Path(temp)
        result: dict[str, Any] = {"schema": RESULT_SCHEMA, "environment": environment(root), "results": []}
        for fmt, sink, key in product(args.formats, args.sinks, args.keys):
            case = Case(
                fmt,
                sink,
                key,
                args.rows,
                args.files,
                args.history_rows,
                args.reject_rate,
                args.distinct_ratio,
                args.target_hits,
                "s3" if SINKS[sink][0] == "iceberg" else args.storage,
                args.cold,
            )
            for row in measure(case, root, args.repeat):
                result["results"].append(row)
                args.out.write_text(json.dumps(result, indent=2) + "\n")  # a long matrix keeps what it has
                print(
                    f"{fmt:<8}{sink:<14}{key:<10}{row['seconds']:8.2f} s{row['rows_per_s']:>12,} rows/s"
                    f"{row['input_mib_per_s']:8.1f} MiB/s{row['peak_rss_mib']:7} MiB RSS{row['peak_temp_mib']:7} MiB temp"
                    f"{row['unique_seed_ms']:8} ms keys",
                    flush=True,
                )


if __name__ == "__main__":
    main(sys.argv[1:])
