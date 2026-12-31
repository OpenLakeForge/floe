"""`run_entity` with a Delta accepted sink on local storage."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportMissingTypeStubs=false
# ^ deltalake and pyarrow ship no type stubs

import json
import os
import threading
from collections.abc import Iterator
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
from floe.config.types import EntityConfig
from floe.delta.sink import existing_table, storage_options, write_delta
from floe.errors import FloeRunError, FloeStorageError
from floe.run.entity import run_entity
from floe.storage.resolve import clear_storage_clients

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


def test_rejected_overwrite_of_logically_empty_delta_table(tmp_path: Path) -> None:
    root = tmp_path / "out" / "accepted"
    write_deltalake(
        str(root),
        pa.table({"id": [1, 2], "name": ["a", "b"]}),
        configuration={"delta.enableDeletionVectors": "true"},
    )
    log = next((root / "_delta_log").glob("*.json"))
    actions = [json.loads(line) for line in log.read_text().splitlines()]
    # Inline Delta RoaringBitmapArray for row offsets {0, 1}. A normal DELETE would remove the whole file.
    add = next(action["add"] for action in actions if "add" in action)
    add["deletionVector"] = {
        "storageType": "i",
        "pathOrInlineDv": "^Bg9^0rr910000000000iXQKl0rr91000315c8Xg00031",
        "sizeInBytes": 36,
        "cardinality": 2,
    }
    log.write_text("".join(json.dumps(action) + "\n" for action in actions))
    assert table(tmp_path).is_empty()

    report = run(tmp_path, "name\nc\n", extra="mismatch: {missing_columns: reject_file}")
    assert report["files"][0]["status"] == "rejected"
    assert DeltaTable(str(root)).version() == 1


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


@pytest.fixture
def aws(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """An empty `~/.aws` and no `AWS_*` variables, whatever this machine has."""
    for name in [n for n in os.environ if n.upper().startswith("AWS_")]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("NO_PROXY", "*")
    (tmp_path / ".aws").mkdir()
    clear_storage_clients()
    yield tmp_path / ".aws"
    clear_storage_clients()


@pytest.mark.usefixtures("aws")
def test_s3_storage_options_follow_the_storage_definition() -> None:
    assert storage_options(S3) == {
        "AWS_REGION": "eu-west-1",
        "AWS_ENDPOINT_URL": "http://localhost:9000",
        "AWS_ALLOW_HTTP": "true",
    }
    assert storage_options(None) == {}


@pytest.mark.usefixtures("aws")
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


# what S3 answers to a session token it refuses
REFUSED = (
    "<Error><Code>InvalidToken</Code><Message>The provided token is malformed.</Message>"
    "<Token-0>{token}</Token-0><RequestId>r</RequestId></Error>"
)
# what STS answers to a web identity
ASSUMED = (
    b"<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>KEY</AccessKeyId>"
    b"<SecretAccessKey>x</SecretAccessKey><SessionToken>TOKEN</SessionToken><Expiration>2100-01-01T00:00:00Z</Expiration>"
    b"</Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"
)


@pytest.fixture
def s3_server(aws: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[str, list[Any]]]:
    """An S3 endpoint with no objects, also STS and the metadata service: its URL and (method, access key, token) per S3 or metadata request."""
    asked: list[Any] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            key = self.headers.get("Authorization", "").partition("Credential=")[2].partition("/")[0]
            token = self.headers.get("x-amz-security-token")
            sent = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            sts = b"Action=AssumeRoleWithWebIdentity" in sent
            if not sts:
                asked.append((self.command, key, token))
            status, body = 200 if self.command == "PUT" else 404, b""
            if token == "REFUSED":
                status, body = 400, REFUSED.format(token=token).encode()
            elif sts:
                status, body = 200, ASSUMED
            elif "list-type=2" in self.path:
                status, body = 200, b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
            self.send_response(status)
            self.send_header("ETag", '"e"')
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_HEAD = do_PUT = do_POST = do_GET

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}"
        monkeypatch.setenv("AWS_METADATA_ENDPOINT", url)
        monkeypatch.setenv("AWS_ENDPOINT_URL_STS", url)
        yield url, asked
        server.shutdown()


def _entity(tmp_path: Path) -> EntityConfig:
    cols = "\n".join(f"        - {{name: {n}, type: {t}}}" for n, t in COLUMNS)
    (tmp_path / "config.yml").write_text(CONFIG.format(mode="append", columns=cols, extra="", part=""))
    return parse_config(tmp_path / "config.yml").entities[0]


@pytest.mark.parametrize("source", ["credentials", "config", "process", "web-identity"])
@pytest.mark.parametrize("from_env", [False, True], ids=["config-endpoint", "env-endpoint"])
def test_a_profile_signs_the_reads_and_writes_at_a_custom_endpoint(
    tmp_path: Path,
    aws: Path,
    s3_server: tuple[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    from_env: bool,
) -> None:
    keys = "aws_access_key_id = KEY\naws_secret_access_key = x\naws_session_token = TOKEN\n"
    if source == "process":
        out = {"Version": 1, "AccessKeyId": "KEY", "SecretAccessKey": "x", "SessionToken": "TOKEN"}
        (tmp_path / "out.json").write_text(json.dumps(out))
        keys = f'credential_process = cat "{tmp_path / "out.json"}"\n'
    elif source == "web-identity":
        (tmp_path / "jwt").write_text("header.payload")
        keys = f"region = eu-west-1\nrole_arn = arn:aws:iam::1:role/r\nweb_identity_token_file = {tmp_path / 'jwt'}\n"
    head, file = ("[p]", "credentials") if source == "credentials" else ("[profile p]", "config")
    (aws / file).write_text(f"{head}\n{keys}")
    monkeypatch.setenv("AWS_PROFILE", "p")
    url, asked = s3_server
    if from_env:
        monkeypatch.setenv("AWS_ENDPOINT_URL", url)
        monkeypatch.setenv("AWS_ALLOW_HTTP", "true")
    s3 = S3.model_copy(update={"endpoint": None if from_env else url})
    entity = _entity(tmp_path)

    assert existing_table(entity, "s3://b/t", s3) is None
    assert {(key, token) for _, key, token in asked} == {("KEY", "TOKEN")}
    asked.clear()
    rows = iter([pl.DataFrame({"id": [1], "name": ["a"]})])
    with pytest.raises(FloeRunError):  # the server keeps nothing, so the table is not there after the commit
        write_delta(entity, "s3://b/t", s3, rows, ["id", "name"], "append", "r", None, None)
    assert "PUT" in {method for method, _, _ in asked}
    assert {(key, token) for _, key, token in asked} == {("KEY", "TOKEN")}


@pytest.mark.parametrize(
    ("env", "endpoint"),
    [
        ({"AWS_ACCESS_KEY_ID": "ENV", "AWS_SECRET_ACCESS_KEY": "x"}, "http://localhost:9000"),
        ({"AWS_WEB_IDENTITY_TOKEN_FILE": "/t", "AWS_ROLE_ARN": "arn:aws:iam::1:role/r"}, "http://localhost:9000"),
        ({}, None),
    ],
    ids=["env-keys", "web-identity", "no-endpoint"],
)
def test_a_source_delta_rs_reads_itself_is_left_to_it(
    aws: Path, monkeypatch: pytest.MonkeyPatch, env: dict[str, str], endpoint: str | None
) -> None:
    """It renews those; the environment wins over a profile, as in boto3."""
    (aws / "credentials").write_text("[p]\naws_access_key_id = KEY\naws_secret_access_key = x\n")
    for name, value in {"AWS_PROFILE": "p", **env}.items():
        monkeypatch.setenv(name, value)
    options = storage_options(S3.model_copy(update={"endpoint": endpoint}))
    assert options.keys() <= {"AWS_REGION", "AWS_ENDPOINT_URL", "AWS_ALLOW_HTTP"}


def test_a_profile_without_a_token_does_not_send_the_one_of_the_environment(
    tmp_path: Path, aws: Path, s3_server: tuple[str, list[Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """delta-rs fills an option it is not given from the environment; boto3 ignores a token without an access key."""
    (aws / "credentials").write_text("[default]\naws_access_key_id = KEY\naws_secret_access_key = x\n")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "OTHER")
    url, asked = s3_server
    assert existing_table(_entity(tmp_path), "s3://b/t", S3.model_copy(update={"endpoint": url})) is None
    assert {key for _, key, _ in asked} == {"KEY"}
    assert not any(token for _, _, token in asked)


def test_a_profile_whose_keys_stay_expired_is_access_denied(tmp_path: Path, aws: Path) -> None:
    out = {"Version": 1, "AccessKeyId": "KEY", "SecretAccessKey": "x", "SessionToken": "TOKEN"}
    (tmp_path / "out.json").write_text(json.dumps(out | {"Expiration": "2020-01-01T00:00:00Z"}))
    (aws / "config").write_text(f'[default]\ncredential_process = cat "{tmp_path / "out.json"}"\n')
    with pytest.raises(FloeStorageError, match="s3 credentials failed: ") as e:
        storage_options(S3.model_copy(update={"endpoint": "http://localhost:9000"}))
    assert e.value.code == "storage_access_denied"


def test_a_refused_session_token_is_not_in_the_error(
    tmp_path: Path, aws: Path, s3_server: tuple[str, list[Any]]
) -> None:
    """S3 repeats the token in its answer, and delta-rs quotes the answer."""
    (aws / "credentials").write_text(
        "[default]\naws_access_key_id = KEY\naws_secret_access_key = x\naws_session_token = REFUSED\n"
    )
    with pytest.raises(FloeRunError, match="<Message>The provided token is malformed.</Message></Error>") as e:
        existing_table(_entity(tmp_path), "s3://b/t", S3.model_copy(update={"endpoint": s3_server[0]}))
    assert "REFUSED" not in f"{e.value} {e.value.__cause__}"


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
