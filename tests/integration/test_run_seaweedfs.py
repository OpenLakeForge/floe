"""`floe run` end to end on the S3-compatible service of the local test harness (SeaweedFS).

Skipped unless `FLOE_S3_ENDPOINT` is set, e.g. `FLOE_S3_ENDPOINT=http://localhost:8333`.
"""

import io
import json
import os
import threading
import time
import uuid
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from floe.config.parse import parse_config
from floe.run import run
from floe.storage.prefetch import PREFETCH_WINDOW
from floe.storage.s3 import S3Client
from floe.storage.types import StoredObject

pytestmark = [
    pytest.mark.s3,
    pytest.mark.skipif(not os.environ.get("FLOE_S3_ENDPOINT"), reason="FLOE_S3_ENDPOINT not set"),
]
BUCKET = os.environ.get("FLOE_S3_BUCKET", "warehouse")

CONFIG = """\
version: "0.3"
storages:
  default: local
  definitions:
    - {{name: local, type: local}}
    - {{name: lake, type: s3, bucket: {bucket}, region: us-east-1, endpoint: "{endpoint}", path_style_access: true, prefix: {prefix}}}
domains:
  - name: d
entities:
  - name: orders
    domain: d
    incremental_mode: file
    source: {{format: csv, path: in/, storage: lake, options: {{header: true, separator: ","}}}}
    sink:
      accepted: {{format: parquet, path: out/accepted, storage: lake}}
    policy: {{severity: reject}}
    schema:
      columns:
        - {{name: id, type: int64}}
report: {{path: runs, storage: lake}}
"""


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> S3Client:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "spike")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "spike-s3-secret")
    return S3Client(BUCKET, "us-east-1", os.environ["FLOE_S3_ENDPOINT"], True)


def test_csv_on_s3_to_parquet_on_s3_then_an_incremental_skip(s3: S3Client, tmp_path: Path) -> None:
    prefix = f"it-{uuid.uuid4().hex}"
    s3.write(s3.resolve_uri(f"{prefix}/in/a.csv"), b"id\n1\n2\n")
    config = tmp_path / "config.yml"
    config.write_text(CONFIG.format(bucket=BUCKET, endpoint=os.environ["FLOE_S3_ENDPOINT"], prefix=prefix))
    out = run(config, parse_config(config), run_id="r1")
    assert out.summary["run"]["status"] == "success"
    part = s3.read(s3.resolve_uri(f"{prefix}/out/accepted/part-00000.parquet"))
    assert part is not None
    assert pl.read_parquet(io.BytesIO(part.body)).height == 2
    stored = s3.read(s3.resolve_uri(f"{prefix}/runs/d/run_r1/d/orders/run.json"))
    assert stored is not None
    report = json.loads(stored.body)
    assert [f["input_file"] for f in report["files"]] == [f"s3://{BUCKET}/{prefix}/in/a.csv"]
    again = run(config, parse_config(config), run_id="r2")
    assert again.summary["results"]["files_skipped"] == 1
    assert s3.read(s3.resolve_uri(f"{prefix}/in/.floe/state/d/orders/state.json"))


def test_an_append_checks_its_unique_keys_against_the_s3_parts(
    s3: S3Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only the key columns are read, in place: no part goes through the storage client."""
    prefix = f"it-{uuid.uuid4().hex}"
    config = tmp_path / "config.yml"
    config.write_text(
        CONFIG.replace("incremental_mode: file", "incremental_mode: none")
        .replace("path: out/accepted", 'path: "out/a%20b [x]*"')  # neither a pattern nor an escaped URL
        .replace("    policy:", "      rejected: {{format: csv, path: out/rejected, storage: lake}}\n    policy:")
        .replace("    sink:\n", "    sink:\n      write_mode: append\n")
        .replace("      columns:\n", "      unique_keys: [[id]]\n      columns:\n")
        .format(bucket=BUCKET, endpoint=os.environ["FLOE_S3_ENDPOINT"], prefix=prefix)
    )
    real, read = S3Client.read, list[str]()

    def spy(self: S3Client, uri: str) -> StoredObject | None:
        read.append(uri)
        return real(self, uri)

    monkeypatch.setattr(S3Client, "read", spy)
    rejected: list[int] = []
    for i, rows in enumerate((b"id\n1\n", b"id\n2\n", b"id\n1\n2\n3\n")):  # the third run reads two parts
        s3.write(s3.resolve_uri(f"{prefix}/in/a.csv"), rows)
        rejected.append(run(config, parse_config(config), run_id=f"r{i}").summary["results"]["rejected_total"])
    assert rejected == [0, 0, 2]
    assert not [u for u in read if u.endswith(".parquet")]


def test_d28_a_partitioned_s3_source_loads_by_date_with_derived_columns(s3: S3Client, tmp_path: Path) -> None:
    prefix = f"it-{uuid.uuid4().hex}"
    s3.write(s3.resolve_uri(f"{prefix}/in/2026/10/25/c3d4/y.csv"), b"id\n1\n")
    s3.write(s3.resolve_uri(f"{prefix}/in/2026/10/24/a1b2/x.csv"), b"id\n2\n")
    partitioning = 'partitioning: {{pattern: "{{yyyy}}/{{MM}}/{{dd}}/{{batch}}", date_column: ingest_date, batch_column: batch_id}}, '
    config = tmp_path / "config.yml"
    config.write_text(
        CONFIG.replace("incremental_mode: file", "incremental_mode: none")
        .replace("storage: lake, options:", f"storage: lake, {partitioning}options:")
        .format(bucket=BUCKET, endpoint=os.environ["FLOE_S3_ENDPOINT"], prefix=prefix)
    )
    out = run(config, parse_config(config), run_id="r1")
    assert out.summary["run"]["status"] == "success"
    part = s3.read(s3.resolve_uri(f"{prefix}/out/accepted/part-00000.parquet"))
    assert part is not None
    assert pl.read_parquet(io.BytesIO(part.body)).rows() == [
        (2, date(2026, 10, 24), "a1b2"),
        (1, date(2026, 10, 25), "c3d4"),
    ]
    stored = s3.read(s3.resolve_uri(f"{prefix}/runs/d/run_r1/d/orders/run.json"))
    assert stored is not None
    assert json.loads(stored.body)["source"]["resolved_inputs"]["files"] == [
        f"s3://{BUCKET}/{prefix}/in/2026/10/24/a1b2/x.csv",
        f"s3://{BUCKET}/{prefix}/in/2026/10/25/c3d4/y.csv",
    ]


def test_d30_file_mode_lists_the_s3_source_from_the_window(s3: S3Client, tmp_path: Path) -> None:
    prefix = f"it-{uuid.uuid4().hex}"
    for day in (20, 23, 24):
        s3.write(s3.resolve_uri(f"{prefix}/in/2026/10/{day}/a/x.csv"), b"id\n1\n")
    partitioning = 'partitioning: {{pattern: "{{yyyy}}/{{MM}}/{{dd}}/{{batch}}", date_column: ingest_date}}, '
    config = tmp_path / "config.yml"
    config.write_text(
        CONFIG.replace("storage: lake, options:", f"storage: lake, {partitioning}options:").format(
            bucket=BUCKET, endpoint=os.environ["FLOE_S3_ENDPOINT"], prefix=prefix
        )
    )
    run(config, parse_config(config), run_id="r1")
    s3.write(s3.resolve_uri(f"{prefix}/in/2026/10/24/b/x.csv"), b"id\n2\n")
    run(config, parse_config(config), run_id="r2")
    stored = s3.read(s3.resolve_uri(f"{prefix}/runs/d/run_r2/d/orders/run.json"))
    assert stored is not None
    root = f"s3://{BUCKET}/{prefix}/in/2026/10"
    report = json.loads(stored.body)
    assert report["source"]["resolved_inputs"]["files"] == [
        f"{root}/23/a/x.csv",
        f"{root}/24/a/x.csv",
        f"{root}/24/b/x.csv",
    ]
    assert [f["status"] for f in report["files"]] == ["skipped", "skipped", "success"]
    state = s3.read(s3.resolve_uri(f"{prefix}/in/.floe/state/d/orders/state.json"))
    assert state is not None
    assert json.loads(state.body)["watermark"] == "2026-10-24"


def test_1102_more_inputs_than_the_prefetch_window_are_each_ingested_once(s3: S3Client, tmp_path: Path) -> None:
    prefix = f"it-{uuid.uuid4().hex}"
    count = PREFETCH_WINDOW * 2 + 4
    for i in range(count):
        s3.write(s3.resolve_uri(f"{prefix}/in/f{i:02}.csv"), f"id\n{i}\n".encode())
    config = tmp_path / "config.yml"
    config.write_text(CONFIG.format(bucket=BUCKET, endpoint=os.environ["FLOE_S3_ENDPOINT"], prefix=prefix))
    out = run(config, parse_config(config), run_id="r1")
    assert out.summary["run"]["status"] == "success"
    part = s3.read(s3.resolve_uri(f"{prefix}/out/accepted/part-00000.parquet"))
    assert part is not None
    assert sorted(pl.read_parquet(io.BytesIO(part.body))["id"]) == list(range(count))
    stored = s3.read(s3.resolve_uri(f"{prefix}/runs/d/run_r1/d/orders/run.json"))
    assert stored is not None
    assert [f["input_file"] for f in json.loads(stored.body)["files"]] == [
        f"s3://{BUCKET}/{prefix}/in/f{i:02}.csv" for i in range(count)
    ]
    assert not [t for t in threading.enumerate() if t.name.startswith("floe-prefetch")]


def test_1271_the_archive_run_index_orders_a_full_refresh_on_real_s3(s3: S3Client, tmp_path: Path) -> None:
    """The per-run source mtime index is written next to the archive and replays same-day batches in source order.

    Batch `ff00` is uploaded first (older source mtime) but sorts after `a1b2`. The archive copies of one run usually
    share a `LastModified` second, so only the index keeps `ff00` first, and its row wins the unique key.
    """
    prefix = f"it-{uuid.uuid4().hex}"
    s3.write(s3.resolve_uri(f"{prefix}/in/2026/10/24/ff00/x.csv"), b"id,v\n1,old\n")
    time.sleep(1.1)  # S3 `LastModified` is to the second
    s3.write(s3.resolve_uri(f"{prefix}/in/2026/10/24/a1b2/y.csv"), b"id,v\n1,new\n")
    partitioning = 'partitioning: {{pattern: "{{yyyy}}/{{MM}}/{{dd}}/{{batch}}", date_column: day}}, '
    config = tmp_path / "config.yml"
    config.write_text(
        CONFIG.replace("incremental_mode: file", "incremental_mode: archive")
        .replace("storage: lake, options:", f"storage: lake, {partitioning}options:")
        .replace(
            "      accepted:",
            "      archive: {{path: archive/, storage: lake}}\n      rejected: {{format: csv, path: out/rejected, storage: lake}}\n      accepted:",
        )
        .replace(
            "        - {{name: id, type: int64}}\n",
            "        - {{name: id, type: int64}}\n        - {{name: v, type: string}}\n      unique_keys: [[id]]\n",
        )
        .format(bucket=BUCKET, endpoint=os.environ["FLOE_S3_ENDPOINT"], prefix=prefix)
    )
    # the second batch repeats key 1, so one row is rejected
    assert run(config, parse_config(config), run_id="r1").summary["run"]["status"] in ("success", "rejected")
    stored = s3.read(s3.resolve_uri(f"{prefix}/archive/orders/.floe/source_mtime/r1.json"))
    assert stored is not None
    index = json.loads(stored.body)
    assert sorted(k.split("/")[3] for k in index) == ["a1b2", "ff00"]
    assert index[next(k for k in index if "/ff00/" in k)] < index[next(k for k in index if "/a1b2/" in k)]
    out = run(config, parse_config(config), run_id="r2", full_refresh=True)
    assert out.summary["run"]["status"] in ("success", "rejected")
    report = s3.read(s3.resolve_uri(f"{prefix}/runs/d/run_r2/d/orders/run.json"))
    assert report is not None
    loaded = [f["input_file"].split("/")[-2] for f in json.loads(report.body)["files"]]
    assert loaded == ["ff00", "a1b2"]
