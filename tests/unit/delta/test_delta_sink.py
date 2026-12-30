"""`run_entity` with a Delta accepted sink on local storage."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportMissingTypeStubs=false
# ^ deltalake and pyarrow ship no type stubs

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError

from floe.config.parse import parse_config
from floe.config.storage import StorageDefinition
from floe.delta.sink import storage_options
from floe.errors import FloeRunError
from floe.run.entity import run_entity

CONFIG = """\
version: "0.3"
domains:
  - name: d
entities:
  - name: orders
    domain: d
    source: {{format: csv, path: ./in, options: {{header: true, separator: ","}}}}
    sink:
      write_mode: {mode}
      accepted: {{format: delta, path: ./out/accepted{part}}}
      rejected: {{format: csv, path: ./out/rejected}}
    policy: {{severity: reject}}
    schema:
      {extra}
      columns:
{columns}
report: {{path: ./report}}
"""
COLUMNS = ("id", "int64"), ("name", "string")


def run(
    tmp_path: Path, rows: str, mode: str = "overwrite", columns: Any = COLUMNS, extra: str = "", part: str = ""
) -> dict[str, Any]:
    (tmp_path / "in").mkdir(exist_ok=True)
    for old in (tmp_path / "in").glob("*.csv"):
        old.unlink()
    (tmp_path / "in" / "orders.csv").write_text(rows)
    cols = "\n".join(f"        - {{name: {n}, type: {t}}}" for n, t in columns)
    (tmp_path / "config.yml").write_text(CONFIG.format(mode=mode, columns=cols, extra=extra, part=part))
    entity = parse_config(tmp_path / "config.yml").entities[0]
    return run_entity(entity, tmp_path, "0.3").report


def table(tmp_path: Path) -> pl.DataFrame:
    return pl.DataFrame(
        pa.RecordBatchReader.from_stream(DeltaTable(str(tmp_path / "out" / "accepted")).scan()).read_all()
    )


def test_two_overwrites_leave_only_the_second_batch(tmp_path: Path) -> None:
    run(tmp_path, "id,name\n1,a\n2,b\n")
    report = run(tmp_path, "id,name\n3,c\n")
    assert table(tmp_path)["id"].to_list() == [3]
    assert report["accepted_output"]["table_version"] == 1
    assert report["accepted_output"]["files_written"] == 1
    assert report["accepted_output"]["accepted_rows"] == 1


def test_append_adds_a_batch_and_reports_only_its_files(tmp_path: Path) -> None:
    run(tmp_path, "id,name\n1,a\n", "append")
    report = run(tmp_path, "id,name\n2,b\n", "append")
    assert sorted(table(tmp_path)["id"].to_list()) == [1, 2]
    assert report["accepted_output"]["table_version"] == 1
    assert report["accepted_output"]["files_written"] == 1


def test_uint8_value_above_the_signed_range_round_trips(tmp_path: Path) -> None:
    run(tmp_path, "id,name\n200,a\n", columns=(("id", "uint8"), ("name", "string")))
    assert table(tmp_path)["id"].to_list() == [200]


def test_uint64_is_refused(tmp_path: Path) -> None:
    with pytest.raises(FloeRunError, match="cannot store the uint64 column id") as e:
        run(tmp_path, "id,name\n1,a\n", columns=(("id", "uint64"), ("name", "string")))
    assert e.value.code == "run_not_supported"


def test_append_with_a_type_mismatch_is_refused(tmp_path: Path) -> None:
    run(tmp_path, "id,name\n1,a\n", "append")
    with pytest.raises(FloeRunError, match="column id is int64 in the table, string in the batch") as e:
        run(tmp_path, "id,name\nx,b\n", "append", columns=(("id", "string"), ("name", "string")))
    assert e.value.code == "run_schema_evolution"
    assert table(tmp_path)["id"].to_list() == [1]


def test_table_with_an_unsupported_writer_feature_is_refused_untouched(tmp_path: Path) -> None:
    run(tmp_path, "id,name\n1,a\n")
    first = tmp_path / "out" / "accepted" / "_delta_log" / "00000000000000000000.json"
    lines = [json.loads(l) for l in first.read_text().splitlines()]
    for line in lines:
        if "protocol" in line:
            line["protocol"] = {"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["identityColumns"]}
    first.write_text("\n".join(json.dumps(l) for l in lines) + "\n")
    with pytest.raises(FloeRunError, match=r"table feature delta-rs cannot write .*IdentityColumns") as e:
        run(tmp_path, "id,name\n2,b\n")
    assert e.value.code == "run_not_supported"
    assert DeltaTable(str(tmp_path / "out" / "accepted")).version() == 0


def test_table_created_by_another_writer_is_appended_to(tmp_path: Path) -> None:
    write_deltalake(str(tmp_path / "out" / "accepted"), pa.table({"id": pa.array([9], pa.int64()), "name": ["z"]}))
    run(tmp_path, "id,name\n1,a\n", "append")
    assert sorted(table(tmp_path)["id"].to_list()) == [1, 9]


def _seeded(tmp_path: Path, **kw: Any) -> None:
    write_deltalake(
        str(tmp_path / "out" / "accepted"), pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]}), **kw
    )


@pytest.mark.parametrize("keys", ["unique_keys: [[id]]", "primary_key: [id]"])
@pytest.mark.parametrize(
    "config", [{}, {"configuration": {"delta.columnMapping.mode": "name"}}], ids=["plain", "column-mapped"]
)
def test_append_rejects_a_key_already_in_the_table(tmp_path: Path, keys: str, config: dict[str, Any]) -> None:
    _seeded(tmp_path, **config)
    report = run(tmp_path, "id,name\n2,dup\n3,c\n", "append", extra=keys)
    assert (report["results"]["accepted_total"], report["results"]["rejected_total"]) == (1, 1)
    assert sorted(table(tmp_path)["id"].to_list()) == [1, 2, 3]


def test_multi_file_table_keys_are_streamed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for i in range(3):
        write_deltalake(
            str(tmp_path / "out" / "accepted"),
            pa.table({"id": pa.array([i], pa.int64()), "name": ["x"]}),
            mode="append",
        )

    def boom(*_: Any, **__: Any) -> None:
        raise AssertionError("the whole table was materialised")

    for fn in ("to_pyarrow_table", "to_pyarrow_dataset"):
        monkeypatch.setattr(DeltaTable, fn, boom)
    report = run(tmp_path, "id,name\n2,dup\n9,n\n", "append", extra="unique_keys: [[id]]")
    assert (report["results"]["accepted_total"], report["results"]["rejected_total"]) == (1, 1)
    monkeypatch.undo()
    assert sorted(table(tmp_path)["id"].to_list()) == [0, 1, 2, 9]


S3 = StorageDefinition(
    name="s",
    type="s3",
    bucket="b",
    region="eu-west-1",
    account=None,
    container=None,
    prefix=None,
    endpoint="http://localhost:9000",
    path_style_access=False,
)


def test_s3_storage_options_follow_the_storage_definition() -> None:
    assert storage_options(S3) == {
        "AWS_REGION": "eu-west-1",
        "AWS_ENDPOINT_URL": "http://localhost:9000",
        "AWS_ALLOW_HTTP": "true",
    }
    assert storage_options(None) == {}


@pytest.mark.parametrize("from_env", [False, True], ids=["config", "env"])
def test_a_custom_endpoint_is_asked_for_the_bucket(monkeypatch: pytest.MonkeyPatch, from_env: bool) -> None:
    """Also with `path_style_access: false`."""
    asked: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            asked.append(self.path)
            self.send_response(403)
            self.end_headers()

        do_HEAD = do_GET

        def log_message(self, format: str, *args: object) -> None:
            pass

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "x")
    monkeypatch.setenv("NO_PROXY", "*")
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        endpoint = f"http://127.0.0.1:{server.server_port}"
        if from_env:
            monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint)
            monkeypatch.setenv("AWS_ALLOW_HTTP", "true")
        s3 = S3.model_copy(update={"endpoint": None if from_env else endpoint})
        with pytest.raises((DeltaError, OSError)):
            DeltaTable("s3://b/t", storage_options=storage_options(s3))
        server.shutdown()
    assert asked[0].startswith("/b/t/_delta_log/")


def test_repeated_writes_with_datetime_and_date_columns_match_the_table(tmp_path: Path) -> None:
    columns = (("id", "int64"), ("at", "datetime"), ("day", "date"))
    run(tmp_path, "id,at,day\n1,2024-01-02T03:04:00,2024-01-02\n", columns=columns)
    run(tmp_path, "id,at,day\n2,2024-01-03T03:04:00,2024-01-03\n", columns=columns)
    run(tmp_path, "id,at,day\n3,2024-01-04T03:04:00,2024-01-04\n", "append", columns=columns)
    assert sorted(table(tmp_path)["id"].to_list()) == [2, 3]


def test_partition_by_creates_a_partitioned_table_and_appends_to_it(tmp_path: Path) -> None:
    by = ", partition_by: [name]"
    run(tmp_path, "id,name\n1,a\n2,b\n", "append", part=by)
    root = tmp_path / "out" / "accepted"
    assert DeltaTable(str(root)).metadata().partition_columns == ["name"]
    assert sorted(p.name for p in root.iterdir() if p.name != "_delta_log") == ["name=a", "name=b"]
    run(tmp_path, "id,name\n3,a\n", "append", part=by)
    assert sorted(table(tmp_path)["id"].to_list()) == [1, 2, 3]


def test_partition_by_differing_from_the_table_is_refused(tmp_path: Path) -> None:
    run(tmp_path, "id,name\n1,a\n", part=", partition_by: [name]")
    with pytest.raises(FloeRunError) as e:
        run(tmp_path, "id,name\n2,b\n", part=", partition_by: [id]")
    assert e.value.code == "run_schema_evolution"
    assert str(e.value).endswith(
        "sink.accepted.partition_by does not match the partitioning of the delta table at "
        f'{tmp_path / "out" / "accepted"} (Specified table partitioning does not match table partitioning: expected: ["name"], got: ["id"]. '
        "To change partition columns, use full table overwrite with schema overwrite and no replaceWhere predicate.); "
        "the partition columns of an existing table cannot change"
    )
    assert DeltaTable(str(tmp_path / "out" / "accepted")).version() == 0
