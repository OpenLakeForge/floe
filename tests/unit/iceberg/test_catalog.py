"""Messages come from `iceberg/schema.rs`; no catalog involved."""

import json
import os
import re
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import duckdb
import pytest
from pydantic import SecretStr
from pyiceberg.exceptions import (
    NamespaceAlreadyExistsError,
    NoSuchNamespaceError,
    NoSuchTableError,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.metadata import TableMetadataV2, new_table_metadata
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
from pyiceberg.types import LongType, NestedField, StringType, TimestampType

from floe.config.storage import CatalogDefinition, StorageDefinition
from floe.errors import FloeConfigError, FloeRunError
from floe.iceberg.catalog import (
    _credential_props,  # pyright: ignore[reportPrivateUsage] -- Rust tests its private `expand_env_refs` the same way
    _duckdb_setup,  # pyright: ignore[reportPrivateUsage] -- the statements are checked without a catalog
    _open_catalog,  # pyright: ignore[reportPrivateUsage] -- the FileIO props are checked without a catalog
    additive_columns,
    build_partition_spec,
    check_partition_spec_matches,
    check_schema_matches,
    ensure_table,
    open_duckdb,
    run_error,
    transform_name,
)


def schema(*fields: NestedField) -> Schema:
    return Schema(*fields)


ID = NestedField(1, "id", LongType(), required=True)
NAME = NestedField(2, "name", StringType(), required=False)
TS = NestedField(3, "ts", TimestampType(), required=False)


def test_schema_match_accepts_equal_schemas() -> None:
    check_schema_matches(schema(ID, NAME), schema(ID, NAME), "e")


@pytest.mark.parametrize(
    ("incoming", "message"),
    [
        (
            schema(ID, NAME, TS),
            "entity.name=e iceberg schema evolution is not supported (column count differs: existing=2, incoming=3)",
        ),
        (
            schema(ID, NestedField(2, "name", StringType(), required=True)),
            "entity.name=e iceberg schema evolution is not supported (column 1 differs: existing=name:string:optional incoming=name:string:required)",
        ),
        (
            schema(ID, NestedField(2, "label", StringType(), required=False)),
            "entity.name=e iceberg schema evolution is not supported (column 1 differs: existing=name:string:optional incoming=label:string:optional)",
        ),
        (
            schema(NestedField(1, "id", StringType(), required=True), NAME),
            "entity.name=e iceberg schema evolution is not supported (column 0 differs: existing=id:long:required incoming=id:string:required)",
        ),
    ],
)
def test_schema_match_rejects_any_difference(incoming: Schema, message: str) -> None:
    with pytest.raises(FloeRunError) as e:
        check_schema_matches(schema(ID, NAME), incoming, "e")
    assert str(e.value) == message
    assert e.value.code == "run_schema_evolution"


def test_partition_spec_names_and_transforms() -> None:
    spec = build_partition_spec(
        schema(ID, NAME, TS),
        [(" id ", "Identity"), ("ts", " DAY"), ("name", " Bucket[16]")],
        "e",
    )
    assert [(f.source_id, f.name, transform_name(f)) for f in spec.fields] == [
        (1, "id", "identity"),
        (3, "ts_day", "day"),
        (2, "name_bucket", "bucket[16]"),
    ]


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        (
            [("nope", "identity")],
            "entity.name=e iceberg partition_spec column nope was not found in runtime schema",
        ),
        (
            [("id", "bucket")],
            "entity.name=e iceberg partition_spec column id has unsupported runtime transform bucket",
        ),
        (
            [("id", "bucket[0]")],
            "entity.name=e iceberg partition_spec column id has unsupported runtime transform bucket[0]",
        ),
    ],
)
def test_partition_spec_rejects(fields: list[tuple[str, str]], message: str) -> None:
    with pytest.raises(FloeRunError) as e:
        build_partition_spec(schema(ID, NAME, TS), fields, "e")
    assert str(e.value) == message


def test_partition_spec_match() -> None:
    s = schema(ID, NAME, TS)
    day = build_partition_spec(s, [("ts", "day")], "e")
    check_partition_spec_matches(day, None, "e")
    check_partition_spec_matches(day, build_partition_spec(s, [("ts", "day")], "e"), "e")
    with pytest.raises(FloeRunError) as e:
        check_partition_spec_matches(day, build_partition_spec(s, [("id", "identity")], "e"), "e")
    assert str(e.value) == (
        "entity.name=e iceberg partition spec evolution is not supported (existing=3:ts_day:Day incoming=1:id:Identity)"
    )
    with pytest.raises(FloeRunError) as e:
        check_partition_spec_matches(build_partition_spec(s, [], "e"), day, "e")
    assert str(e.value).startswith(
        "entity.name=e iceberg partition spec evolution is not supported (existing=unpartitioned "
    )


def test_additive_columns_returns_new_columns() -> None:
    assert additive_columns(schema(ID, NAME), schema(ID, NAME, TS), "e") == [TS]


@pytest.mark.parametrize(
    ("incoming", "detail"),
    [
        (schema(ID), "missing existing column name"),
        (
            schema(NestedField(1, "id", StringType(), required=True), NAME),
            "column id type changed from long to string",
        ),
        (
            schema(NestedField(1, "id", LongType(), required=False), NAME),
            "column id nullability changed from non-nullable to nullable",
        ),
        (
            schema(NestedField(2, "name", LongType(), required=False)),
            "missing existing column id; column name type changed from string to long",
        ),
    ],
)
def test_additive_columns_rejects_incompatible_changes(incoming: Schema, detail: str) -> None:
    with pytest.raises(FloeRunError) as e:
        additive_columns(schema(ID, NAME), incoming, "e")
    assert str(e.value) == (
        "entity.name=e iceberg schema evolution failed: add_columns supports additive changes only; "
        f"incompatible changes detected: {detail}"
    )


def test_credential_routing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLOE_TEST_ID", "client-id")
    monkeypatch.setenv("FLOE_TEST_SECRET", "client-secret")
    monkeypatch.setenv("FLOE_TEST_TOKEN", "pat-token")
    assert _credential_props("polaris", "client_credentials:${FLOE_TEST_ID}:${FLOE_TEST_SECRET}") == {
        "credential": "client-id:client-secret"
    }
    assert _credential_props("polaris", "id:secret") == {"credential": "id:secret"}
    assert _credential_props("nessie", "token:${FLOE_TEST_TOKEN}") == {"token": "pat-token"}
    assert _credential_props("nessie", "token:abc${def}ghi") == {"token": "abc${def}ghi"}


@pytest.mark.parametrize(
    ("credential", "message"),
    [
        (
            "client_credentials:${FLOE_TEST_MISSING}:secret",
            "rest iceberg catalog polaris credential references env var FLOE_TEST_MISSING which is not set",
        ),
        (
            "client_credentials:${ID}:literal-secret:${UNCLOSED",
            "rest iceberg catalog polaris credential has unclosed env placeholder",
        ),
        (
            "client_credentials:${}:x",
            "rest iceberg catalog polaris credential has invalid env placeholder",
        ),
    ],
)
def test_credential_errors(monkeypatch: pytest.MonkeyPatch, credential: str, message: str) -> None:
    monkeypatch.delenv("FLOE_TEST_MISSING", raising=False)
    monkeypatch.setenv("ID", "client-id")
    with pytest.raises(FloeRunError) as e:
        _credential_props("polaris", credential)
    assert str(e.value) == message
    assert e.value.code == "run_invalid_setup"
    assert "literal-secret" not in str(e.value)


def rest_catalog(credential: str) -> CatalogDefinition:
    return CatalogDefinition(
        name="polaris",
        uri="http://localhost:1/api/catalog",
        credential=SecretStr(credential),
        warehouse="w",
        oauth2_server_uri=None,
        scope=None,
        warehouse_storage=None,
        warehouse_prefix=None,
    )


def test_duckdb_rejects_a_secret_only_credential() -> None:
    with pytest.raises(FloeConfigError, match="needs client_id:client_secret"):
        open_duckdb(rest_catalog("only-a-secret"))


def test_duckdb_without_s3_storage_creates_no_s3_secret() -> None:
    statements = _duckdb_setup(rest_catalog("id:secret"), None)
    assert not any("TYPE s3" in s for s in statements)


def storage(kind: str, endpoint: str | None = None) -> StorageDefinition:
    return StorageDefinition(
        name="lake",
        type=kind,
        bucket="b",
        region=None,
        account="acct",
        container="c",
        prefix=None,
        endpoint=endpoint,
        path_style_access=None,
    )


ADLS_ENV = (
    "AZURE_STORAGE_ACCOUNT_KEY",
    "AZURE_STORAGE_SAS_TOKEN",
    "AZURE_TENANT_ID",
    "AZURE_CLIENT_ID",
    "AZURE_CLIENT_SECRET",
)


@pytest.fixture
def no_azure_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for env in ADLS_ENV:
        monkeypatch.delenv(env, raising=False)
    return monkeypatch


def azure_secret(kind: str = "adls", endpoint: str | None = None) -> str:
    statements = _duckdb_setup(rest_catalog("id:secret"), storage(kind, endpoint))
    (secret,) = (s for s in statements if "TYPE azure" in s)
    assert not any("TYPE s3" in s for s in statements)
    return secret


def test_duckdb_setup_adls_secret(no_azure_env: pytest.MonkeyPatch) -> None:
    assert azure_secret() == "CREATE SECRET (TYPE azure, PROVIDER 'credential_chain', ACCOUNT_NAME 'acct')"


def test_duckdb_adls_secret_uses_the_account_key_from_the_environment(
    no_azure_env: pytest.MonkeyPatch,
) -> None:
    no_azure_env.setenv("AZURE_STORAGE_ACCOUNT_KEY", "k3y")
    assert (
        azure_secret()
        == "CREATE SECRET (TYPE azure, CONNECTION_STRING 'AccountName=acct;BlobEndpoint=https://acct.blob.core.windows.net;AccountKey=k3y')"
    )


def test_duckdb_adls_secret_uses_the_sas_token_and_endpoint(
    no_azure_env: pytest.MonkeyPatch,
) -> None:
    no_azure_env.setenv("AZURE_STORAGE_SAS_TOKEN", "?sv=1&sig=x")
    assert (
        azure_secret(endpoint="http://127.0.0.1:10000/acct/")
        == "CREATE SECRET (TYPE azure, CONNECTION_STRING 'AccountName=acct;BlobEndpoint=http://127.0.0.1:10000/acct;SharedAccessSignature=sv=1&sig=x')"
    )


def test_duckdb_setup_failures_do_not_echo_the_account_key(
    no_azure_env: pytest.MonkeyPatch,
) -> None:
    no_azure_env.setenv("AZURE_STORAGE_ACCOUNT_KEY", "k3y-not-base64")

    def broken_statement(*_: object) -> list[str]:
        return ["CREATE SECRET ((( 'AccountKey=k3y-not-base64'"]

    no_azure_env.setattr("floe.iceberg.catalog._duckdb_setup", broken_statement)
    with pytest.raises(FloeRunError) as e:
        open_duckdb(rest_catalog("id:secret"), storage("adls"))
    assert "k3y-not-base64" not in str(e.value) and "***" in str(e.value)  # DuckDB echoed the statement
    assert e.value.code == "run_catalog_error"


def test_duckdb_refuses_gcs_storage() -> None:
    with pytest.raises(FloeConfigError) as e:
        _duckdb_setup(rest_catalog("id:secret"), storage("gcs"))
    assert (
        str(e.value)
        == "iceberg merges and compaction are not supported on gcs storage lake (DuckDB's GCS secret takes HMAC keys only, no ADC)"
    )
    assert e.value.code == "config_not_supported"


def fileio_props(monkeypatch: pytest.MonkeyPatch, kind: str, endpoint: str | None = None) -> dict[str, str]:
    seen: dict[str, str] = {}

    def fake_load_catalog(_name: str, **props: str) -> object:
        seen.update(props)
        return object()

    monkeypatch.setattr("floe.iceberg.catalog.load_catalog", fake_load_catalog)
    _open_catalog(rest_catalog("id:secret"), storage(kind, endpoint))
    return seen


def test_adls_fileio_props_take_credentials_from_the_environment(
    no_azure_env: pytest.MonkeyPatch,
) -> None:
    no_azure_env.setenv("AZURE_STORAGE_ACCOUNT_KEY", "key")
    props = fileio_props(no_azure_env, "adls")
    assert props["py-io-impl"] == "pyiceberg.io.fsspec.FsspecFileIO"
    assert props["adls.account-name"] == "acct"
    assert props["adls.account-key"] == "key"
    assert "adls.sas-token" not in props
    assert not any(k.startswith("s3.") for k in props)


def test_adls_fileio_props_forward_the_service_principal_only_whole(
    no_azure_env: pytest.MonkeyPatch,
) -> None:
    no_azure_env.setenv("AZURE_STORAGE_ACCOUNT_KEY", "key")
    no_azure_env.setenv("AZURE_CLIENT_ID", "stray")  # PyIceberg raises on a partial trio
    props = fileio_props(no_azure_env, "adls")
    assert props["adls.account-key"] == "key"
    assert not {"adls.client-id", "adls.client-secret", "adls.tenant-id"} & props.keys()
    no_azure_env.setenv("AZURE_CLIENT_SECRET", "secret")
    no_azure_env.setenv("AZURE_TENANT_ID", "tenant")
    props = fileio_props(no_azure_env, "adls")
    assert (props["adls.client-id"], props["adls.client-secret"], props["adls.tenant-id"]) == (
        "stray",
        "secret",
        "tenant",
    )


def test_adls_fileio_props_carry_the_endpoint_in_a_connection_string(
    no_azure_env: pytest.MonkeyPatch,
) -> None:
    no_azure_env.setenv("AZURE_STORAGE_ACCOUNT_KEY", "key")
    props = fileio_props(no_azure_env, "adls", "http://127.0.0.1:10000/acct")
    assert props["adls.connection-string"] == "AccountName=acct;BlobEndpoint=http://127.0.0.1:10000/acct;AccountKey=key"
    assert "adls.connection-string" not in fileio_props(no_azure_env, "adls")


def test_gcs_fileio_props_use_the_endpoint_for_a_fake_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    props = fileio_props(monkeypatch, "gcs", "http://127.0.0.1:4443")
    assert props["py-io-impl"] == "pyiceberg.io.pyarrow.PyArrowFileIO"
    assert props["gcs.service.host"] == "http://127.0.0.1:4443"
    assert "gcs.service.host" not in fileio_props(monkeypatch, "gcs")


def test_1431_s3_fileio_reads_without_response_checksums(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OVHcloud refuses the `x-amz-checksum-mode` header PyArrow's AWS SDK sends on GetObject; the SDK reads this variable per filesystem."""
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "")  # recorded, so teardown restores it
    monkeypatch.delenv("AWS_RESPONSE_CHECKSUM_VALIDATION")
    fileio_props(monkeypatch, "s3", "https://s3.gra.io.cloud.ovh.net")
    assert os.environ["AWS_RESPONSE_CHECKSUM_VALIDATION"] == "when_required"
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_supported")
    fileio_props(monkeypatch, "s3")
    assert os.environ["AWS_RESPONSE_CHECKSUM_VALIDATION"] == "when_supported"


def test_open_duckdb_sets_the_adr_limits_and_cleans_the_spill_dir(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def no_statements(*_: object) -> list[str]:  # no catalog to attach
        return []

    monkeypatch.setattr("floe.iceberg.catalog._duckdb_setup", no_statements)
    con = open_duckdb(rest_catalog("id:secret"))
    memory, spill, size = con.execute(
        "SELECT current_setting('memory_limit'), current_setting('temp_directory'), current_setting('max_temp_directory_size')"
    ).fetchone() or ("", "", "")
    assert (memory, size) == (
        "3.7 GiB",
        "46.5 GiB",
    )  # 4GB and 50GB, not 80% of RAM and 90% of the disk
    assert Path(spill).is_dir()
    con.close()
    del con
    assert not Path(spill).exists()


class ExpiringS3(ThreadingHTTPServer):
    """A bucket that takes one access key and answers any other as S3 answers an expired one, plus the call ATTACH makes."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), ExpiringS3Handler)
        self.valid = ""
        self.objects: dict[str, bytes] = {}
        self.requests: list[tuple[str, str]] = []  # method, access key


class ExpiringS3Handler(BaseHTTPRequestHandler):
    server: ExpiringS3  # pyright: ignore[reportIncompatibleVariableOverride] -- the only server that uses it

    def do_GET(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if self.path.startswith("/v1/config"):
            return self.reply(200, b'{"defaults": {}, "overrides": {}}')
        signed = re.search(r"Credential=([^/]+)/", self.headers.get("Authorization", ""))
        key = signed[1] if signed else ""
        self.server.requests.append((self.command, key))
        if key != self.server.valid:
            return self.reply(400, b"<Error><Code>ExpiredToken</Code><Message>The token has expired.</Message></Error>")
        if self.command == "PUT":
            self.server.objects[self.path] = body
            return self.reply(200, b"")
        self.reply(200, self.server.objects[self.path])

    do_HEAD = do_PUT = do_GET

    def reply(self, status: int, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def expiring_s3(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[ExpiringS3]:
    for env in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(env, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "none"))
    monkeypatch.setenv("AWS_PROFILE", "p")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("NO_PROXY", "*")
    with ExpiringS3() as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server
        server.shutdown()


def open_on(server: ExpiringS3) -> duckdb.DuckDBPyConnection:
    url = f"http://127.0.0.1:{server.server_port}"
    catalog = rest_catalog("id:secret").model_copy(update={"uri": url, "credential": None})
    s3 = storage("s3", url).model_copy(update={"region": "us-east-1", "path_style_access": True})
    return open_duckdb(catalog, s3)


def test_1922_duckdb_renews_an_expired_s3_key(expiring_s3: ExpiringS3, tmp_path: Path) -> None:
    (tmp_path / "config").write_text(f"[profile p]\ncredential_process = cat {tmp_path}/key.json\n")

    def issue(key: str) -> None:
        credentials = {"Version": 1, "AccessKeyId": key, "SecretAccessKey": "s", "SessionToken": "t"}
        (tmp_path / "key.json").write_text(json.dumps(credentials | {"Expiration": "2099-01-01T00:00:00Z"}))
        expiring_s3.valid = key

    issue("KEY1")
    with open_on(expiring_s3) as con:
        con.execute("COPY (SELECT 7 AS a) TO 's3://b/x.csv'")
        issue("KEY2")
        assert con.execute("SELECT a FROM read_csv('s3://b/x.csv')").fetchall() == [(7,)]
        issue("KEY3")
        con.execute("COPY (SELECT 8 AS a) TO 's3://b/y.csv'")
    assert expiring_s3.requests[:2] == [("PUT", "KEY1"), ("HEAD", "KEY1")]
    assert expiring_s3.requests[-2:] == [("PUT", "KEY2"), ("PUT", "KEY3")]


ROLE = "[profile src]\naws_access_key_id = K\naws_secret_access_key = s\n[profile p]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = src\n"
SSO = "[profile p]\nsso_session = s\nsso_account_id = 1\nsso_role_name = r\n[sso-session s]\nsso_start_url = https://x\nsso_region = us-east-1\n"


@pytest.mark.parametrize(
    ("config", "kind", "pyarrow_reads_it"), [(ROLE, "assumes a role", False), (SSO, "signs in with SSO", True)]
)
def test_1941_a_profile_that_a_library_skips_stops_the_run(
    expiring_s3: ExpiringS3,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    config: str,
    kind: str,
    pyarrow_reads_it: bool,
) -> None:
    monkeypatch.setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")  # recorded, so teardown restores it
    (tmp_path / "config").write_text(config)
    message = (
        "iceberg on s3 storage lake: AWS profile p {}, which {} does not support; set AWS_PROFILE to a profile with "
        "`credential_process = aws configure export-credentials --profile p`"
    )
    with pytest.raises(FloeRunError) as e:
        open_on(expiring_s3)
    assert str(e.value) == message.format(kind, "DuckDB (merges and compaction)")
    assert e.value.code == "run_not_supported"
    if pyarrow_reads_it:
        fileio_props(monkeypatch, "s3")
    else:
        with pytest.raises(FloeRunError) as e:
            fileio_props(monkeypatch, "s3")
        assert str(e.value) == message.format(kind, "PyArrow")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "KEY")  # environment keys win over the profile
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    fileio_props(monkeypatch, "s3")
    open_on(expiring_s3).close()


def test_1922_an_expired_static_key_fails_without_the_secret(
    expiring_s3: ExpiringS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "OLDKEY")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s3cr3t")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "t0k3n")
    monkeypatch.delenv("AWS_PROFILE")
    expiring_s3.valid = "NEWKEY"
    with open_on(expiring_s3) as con, pytest.raises(duckdb.Error, match="ExpiredToken: The token has expired") as e:
        con.execute("COPY (SELECT 7 AS a) TO 's3://b/x.csv'")
    assert not re.search("OLDKEY|s3cr3t|t0k3n", str(e.value))
    assert expiring_s3.requests == [("PUT", "OLDKEY")]


class RacedNamespace:
    """A catalog whose namespace appears between `namespace_exists` and `create_namespace`, as when another entity creates it first."""

    created = False

    def namespace_exists(self, _: object) -> bool:
        return False

    def create_namespace(self, _: object) -> None:
        raise NamespaceAlreadyExistsError("exists")

    def load_table(self, _: object) -> str:
        raise NoSuchTableError("missing")

    def create_table(self, identifier: object, *_: object, **__: object) -> str:
        self.created = True
        return "table"


def test_a_namespace_created_by_another_entity_is_not_an_error() -> None:
    catalog = RacedNamespace()
    table, added = ensure_table(catalog, "ns", "t", schema(ID), "e")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType] -- a double with the calls ensure_table makes
    assert catalog.created and added == [] and table == "table"  # pyright: ignore[reportUnnecessaryComparison] -- the double returns a str


class Recording:
    """Logs every catalog call; the table exists once `create_table` ran. `missing` is what a missing table raises."""

    def __init__(self, missing: type[Exception] = NoSuchTableError) -> None:
        self.calls, self.tables, self.missing = list[str](), set[tuple[str, str]](), missing

    def load_table(self, identifier: tuple[str, str]) -> Table:
        self.calls.append("load_table")
        if identifier not in self.tables:
            raise self.missing("missing")
        return Table(identifier, metadata(), "loc", None, None)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType] -- never touches IO or catalog

    def namespace_exists(self, _: object) -> bool:
        self.calls.append("namespace_exists")
        return False

    def table_exists(self, identifier: tuple[str, str]) -> bool:
        # the earlier path calls it, so the old code fails on the count
        self.calls.append("table_exists")
        return identifier in self.tables

    def create_namespace(self, _: object) -> None:
        self.calls.append("create_namespace")

    def create_table(self, identifier: tuple[str, str], *_: object, **__: object) -> str:
        self.calls.append("create_table")
        self.tables.add(identifier)
        return "table"


def metadata() -> TableMetadataV2:
    # v2 by default
    return new_table_metadata(schema(ID), PartitionSpec(), UNSORTED_SORT_ORDER, "file:///x", {})  # type: ignore[return-value]  # pyright: ignore[reportReturnType] -- v2 by default


def test_opening_an_existing_table_is_one_catalog_call() -> None:
    catalog = Recording()
    catalog.tables.add(("ns", "t"))
    table, added = ensure_table(catalog, "ns", "t", schema(ID), "e")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType] -- a double
    assert catalog.calls == ["load_table"] and added == []
    assert table.schema() == schema(ID)


@pytest.mark.parametrize("missing", [NoSuchTableError, NoSuchNamespaceError])
def test_a_missing_table_or_namespace_is_created(missing: type[Exception]) -> None:
    catalog = Recording(missing)
    table, _ = ensure_table(catalog, "ns", "t", schema(ID), "e")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType] -- a double
    assert catalog.calls == ["load_table", "namespace_exists", "create_namespace", "create_table"]
    assert table == "table"  # pyright: ignore[reportUnnecessaryComparison] -- the double returns a str


def test_run_error_wraps_io_families_and_lets_bugs_propagate() -> None:
    with pytest.raises(FloeRunError, match="^ctx: disk full") as e, run_error("ctx"):
        raise OSError("disk full")
    assert e.value.code == "run_catalog_error"
    with pytest.raises(KeyError), run_error("ctx"):
        raise KeyError("bug")
