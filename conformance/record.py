"""Record the expected outputs of a golden case from the Python core.

Usage: uv run --group conformance python conformance/record.py --case NAME

Re-record a case only for an intended behaviour change, and review the diff.
`snapshot` is shared with check.py: it turns one finished run into the normalized files that
`expected/` holds.
"""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable

from floe._cli import main as floe_main

HERE = Path(__file__).resolve().parent
FLOE = ["uv", "run", "--project", str(HERE.parent), "floe"]
os.environ["FLOE_RUNTIME"] = "cli"  # recorded in the manifests; a container would say `image`

# Paths in expected/ use filesystem-safe tokens (run_ID, part-UUID): `<` and `>` break Windows checkouts.
# Differ between any two runs of the same binary: masked when recording.
VOLATILE_KEYS = {
    "run_id",
    "started_at",
    "finished_at",
    "failed_at",
    "duration_ms",
    "elapsed_ms",
    "ts_ms",
    "timings_ms",
    "report_write_ms",
    "input_mtime",  # the source file's mtime
    "input_hash",  # hashes the absolute source path and mtime
}
# Recorded, but ignored on compare (maintainer ruling).
WRITER_BYTES_KEYS = {"total_bytes_written", "avg_file_size_mb"}
RUN_DIR = re.compile(r"run_[0-9T:.\-Z]+")
RUN_ID = re.compile(r"\d{4}-\d\d-\d\dT\d\d-\d\d-\d\d\.\d+Z")  # the default run id, as a rejected CSV row carries it
# Archived file names embed the run id and a hash of the absolute source URI.
ARCHIVE_NAME = re.compile(r"__run-.+?__src-[0-9a-f]{16}")
UUID_PART = re.compile(
    # Delta names a file part-00000-<uuid>-c000.snappy.parquet
    r"part-(?:\d{5}-)?[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
)

Snapshot = dict[str, str | Any]  # str: text file; Any: pyarrow Table


def cases() -> list[Path]:
    found = (p.parent for p in HERE.rglob("config.yml") if not {"in", "expected"} & set(p.relative_to(HERE).parts))
    return sorted(found)


def case_name(case: Path) -> str:
    return case.relative_to(HERE).as_posix()


def is_validate(case: Path) -> bool:
    """Cases under `config/` run `floe validate` (outcome only); all others run `floe run`."""
    return case.relative_to(HERE).parts[0] == "config"


def normalize(value: object, root: str) -> object:
    if isinstance(value, dict):
        return {
            k: "<volatile>" if k in VOLATILE_KEYS else "<snapshot_id>" if k == "snapshot_id" else normalize(v, root)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [normalize(v, root) for v in value]
    if isinstance(value, str):
        value = ARCHIVE_NAME.sub("__run-<id>__src-<hash>", value)
        return UUID_PART.sub("part-<uuid>", RUN_DIR.sub("run_<id>", value.replace(root, "<ROOT>")))
    return value


def snapshot(work: Path) -> Snapshot:
    """Normalized reports, accepted rows (one table per accepted dir) and rejected CSVs of a run."""
    root = str(work.resolve())
    out: Snapshot = {}
    # Python writes a single-domain run under `report/<domain>/run_<id>/`
    for path in sorted({*work.glob("report/run_*/**/*.json"), *work.glob("report/*/run_*/**/*.json")}):
        rel = RUN_DIR.sub("run_ID", path.relative_to(work).as_posix())
        # key order is part of the contract, so it is preserved
        out[f"reports/{rel}"] = json.dumps(normalize(json.loads(path.read_text()), root), indent=2) + "\n"
    deltas = {p.parent for p in work.glob("out/accepted/**/_delta_log")}
    for d in sorted({p.parent for p in work.glob("out/accepted/**/*.parquet")} - deltas):
        parts = sorted(d.glob("part-*.parquet"))
        out[f"accepted/{d.relative_to(work / 'out/accepted').as_posix()}.parquet"] = pa.concat_tables(
            [pq.read_table(p) for p in parts]
        )
    for d in sorted(deltas):  # a Delta overwrite leaves the files it removed behind: read the live ones through the log
        rows = DeltaTable(str(d)).to_pyarrow_table()
        out[f"accepted/{d.relative_to(work / 'out/accepted').as_posix()}.parquet"] = rows.sort_by(
            [(n, "ascending") for n in rows.column_names]
        )
    for d in sorted({p.parent for p in work.glob("out/rejected/**/rows/part-*.parquet")}):
        table = pa.concat_tables([pq.read_table(p) for p in sorted(d.glob("part-*.parquet"))])
        # volatile: the run id and the temp dir
        n = table.num_rows
        for name, values in (
            ("__floe_run_id", ["<run_id>"] * n),
            ("__floe_source_uri", [normalize(v, root) for v in table["__floe_source_uri"].to_pylist()]),
        ):
            table = table.set_column(table.schema.get_field_index(name), name, pa.array(values, pa.string()))
        out[f"rejected/{d.relative_to(work / 'out/rejected').as_posix()}.parquet"] = table
    same_name: dict[
        str, list[str]
    ] = {}  # rejected output appends: a run can leave several keyed parts in one directory
    for path in work.glob("out/rejected/**/*.csv"):
        key = f"rejected/{UUID_PART.sub('part-UUID', path.relative_to(work / 'out/rejected').as_posix())}"
        # volatile: the run id and the temp dir
        same_name.setdefault(key, []).append(RUN_ID.sub("<run_id>", path.read_text().replace(root, "<ROOT>")))
    for key, texts in sorted(same_name.items()):
        for i, text in enumerate(sorted(texts)):  # by content: the part names are not stable
            out[key if i == 0 else key.replace(".csv", f"-{i + 1}.csv")] = text
    return out


def run_floe(case: Path, cmd: list[str], args: list[str], work: Path) -> subprocess.CompletedProcess[str]:
    """One `floe` command in `work`: in this process for a validate case, which saves the start-up time."""
    if not is_validate(case):
        return subprocess.run([*cmd, *args], cwd=work, check=False, capture_output=True, text=True)
    out, err = io.StringIO(), io.StringIO()
    with (
        contextlib.chdir(work),
        patch.object(sys, "argv", ["floe", *args]),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        try:
            code = floe_main()
        except (Exception, SystemExit):  # noqa: BLE001 -- one broken case must not stop the others
            traceback.print_exc()
            code = 1
    return subprocess.CompletedProcess(args, code, out.getvalue(), err.getvalue())


def validate_snapshot(work: Path, proc: subprocess.CompletedProcess[str]) -> Snapshot:
    """`floe validate` outcome: `ok`, or the message from the last `Error: ` line of stderr."""
    out: dict[str, object] = {"ok": proc.returncode == 0}
    if proc.returncode != 0:
        lines = proc.stderr.strip().splitlines()
        start = max((i for i, l in enumerate(lines) if l.startswith("Error: ")), default=0)
        message = "\n".join(lines[start:]).removeprefix("Error: ")
        out["error"] = normalize(message, str(work.resolve()))
    return {"validate.json": json.dumps(out, indent=2) + "\n"}


def events_snapshot(proc: subprocess.CompletedProcess[str], work: Path) -> Snapshot:
    """A `--log-format json` run: its stdout event lines, normalized."""
    if "--log-format" not in proc.args:
        return {}
    root = str(work.resolve())
    lines = [json.dumps(normalize(json.loads(l), root)) for l in proc.stdout.splitlines()]
    return {"events.jsonl": "".join(f"{l}\n" for l in lines)}


def case_snapshot(case: Path, work: Path, proc: subprocess.CompletedProcess[str]) -> Snapshot:
    if is_validate(case):
        return validate_snapshot(work, proc)
    return snapshot(work) | events_snapshot(proc, work)


def manifest_snapshot(case: Path, cmd: list[str], work: Path) -> Snapshot:
    """`floe manifest generate` of the case, with `floe_version`, `spec_version`, `manifest_id` and
    `manifest_revision` (they depend on the version string and the absolute paths) and the temp dir that holds
    the work dir masked.

    Empty when the config does not generate (validate cases that fail) or needs a profile.
    """
    if (case / "profile.yml").exists():
        return {}
    args = ["manifest", "generate", "-c", "config.yml", "-o", "-", "--deterministic"]
    proc = run_floe(case, cmd, args, work)
    if proc.returncode != 0:
        return {}
    manifest = json.loads(proc.stdout)
    for key in ("floe_version", "spec_version", "manifest_id", "manifest_revision"):
        manifest[key] = "<volatile>"
    text = json.dumps(manifest, indent=2, ensure_ascii=False) + "\n"
    return {"manifest.json": text.replace(str(work.resolve().parent), "<ROOT>")}  # `..` paths leave the work dir


def run_in_copy(case: Path, cmd: list[str], tmp: Path) -> tuple[Path, subprocess.CompletedProcess[str]]:
    work = tmp / "work"
    shutil.copytree(case, work, ignore=shutil.ignore_patterns("expected"))
    args = ["run", "-c", "config.yml"]
    if is_validate(case):
        profile = ["--profile", "profile.yml"] if (case / "profile.yml").exists() else []
        args = ["validate", "-c", "config.yml", *profile]
    if (case / "manifest_run").exists():  # run from the manifest this implementation generates
        generate = ["manifest", "generate", "-c", "config.yml", "-o", "manifest.json"]
        subprocess.run([*cmd, *generate], cwd=work, check=True, capture_output=True)
        args = ["run", "--manifest", "manifest.json"]
    # optional `runs`: a run count, or one line of extra `run` args per run (`-` for none); only the last run's report is kept
    marker = case / "runs"
    text = marker.read_text().strip() if marker.exists() else "1"
    runs = ["-"] * int(text) if text.isdigit() else text.splitlines()
    while True:
        shutil.rmtree(work / "report", ignore_errors=True)
        line = runs.pop(0).strip()
        extra = [] if line == "-" else line.split()
        proc = run_floe(case, cmd, [*args, *extra], work)
        if not runs:
            return work, proc


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--case", required=True)
    args = parser.parse_args()
    for case in cases():
        if args.case != case_name(case):
            continue
        with tempfile.TemporaryDirectory(prefix="conformance-") as tmp:
            work, proc = run_in_copy(case, FLOE, Path(tmp))
            failed = proc.returncode not in (0, 2)  # 2 = aborted
            if failed and not is_validate(case) and "--log-format" not in proc.args:
                sys.stderr.write(proc.stdout + proc.stderr)
                raise SystemExit(f"{case_name(case)}: floe exited {proc.returncode}")
            shutil.rmtree(case / "expected", ignore_errors=True)
            snap = case_snapshot(case, work, proc) | manifest_snapshot(case, FLOE, work)
            if proc.returncode and not is_validate(case):
                snap["exit_code"] = f"{proc.returncode}\n"  # absent file means 0
            if not is_validate(case) and not any(k.startswith(("accepted/", "rejected/", "events")) for k in snap):
                raise SystemExit(f"{case_name(case)}: no accepted or rejected output found under out/")
            for rel, content in snap.items():
                dest = case / "expected" / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                if isinstance(content, str):
                    dest.write_text(content)
                else:
                    pq.write_table(content, dest)
        print(f"recorded {case_name(case)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
