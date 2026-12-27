"""Floe's ADLS settings for PyIceberg's FileIO and for DuckDB, against Azurite (the blob service).

Skipped unless `FLOE_AZURITE_ENDPOINT` is set (the `object-stores` job), e.g. `http://127.0.0.1:10000/devstoreaccount1`;
the container is `FLOE_AZURITE_CONTAINER` (default `warehouse`) and the key `AZURE_STORAGE_ACCOUNT_KEY` (Azurite's
public dev key when unset). The FileIO is built from the props `_open_catalog` hands PyIceberg; the run that writes a
table uses it with an in-process catalog, so no REST catalog is covered here.
"""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUntypedBaseClass=false
# ^ the in-process catalog comes from a unit test module that pyright does not find

import base64
import hashlib
import hmac
import os
import sys
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyiceberg.io import FileIO, load_file_io
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table

sys.path.insert(0, str(Path(__file__).parents[1] / "unit/run"))  # the Iceberg catalog stub's module
from test_run_iceberg import (  # pyright: ignore[reportMissingImports] -- a unit test module, put on the path above
    LocalCatalog,
)

import floe
from floe.config.storage import CatalogDefinition, StorageDefinition
from floe.iceberg.catalog import (
    _duckdb_setup,  # pyright: ignore[reportPrivateUsage] -- the secret statement is what is under test
    _open_catalog,  # pyright: ignore[reportPrivateUsage] -- the props it builds are what is under test
)
from floe.storage.object_store import azure_store

ENDPOINT = os.environ.get("FLOE_AZURITE_ENDPOINT")
ACCOUNT = "devstoreaccount1"
KEY = (
    os.environ.get("AZURE_STORAGE_ACCOUNT_KEY")
    or "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
CONTAINER = os.environ.get("FLOE_AZURITE_CONTAINER", "warehouse")
CATALOG = CatalogDefinition(
    name="rest",
    uri="http://localhost:1",
    credential=None,
    warehouse="w",
    oauth2_server_uri=None,
    scope=None,
    warehouse_storage=None,
    warehouse_prefix=None,
)

pytestmark = [
    pytest.mark.adls,
    pytest.mark.skipif(ENDPOINT is None, reason="FLOE_AZURITE_ENDPOINT is not set"),
]


def create_container(endpoint: str, name: str) -> None:
    """A SharedKey signed `Create Container`; an existing container is fine."""
    date = datetime.now(UTC).strftime("%a, %d %b %Y %H:%M:%S GMT")
    headers = f"x-ms-date:{date}\nx-ms-version:2021-08-06\n"
    resource = f"/{ACCOUNT}/{ACCOUNT}/{name}\nrestype:container"
    to_sign = f"PUT\n\n\n\n\n\n\n\n\n\n\n\n{headers}{resource}"
    signature = base64.b64encode(hmac.new(base64.b64decode(KEY), to_sign.encode(), hashlib.sha256).digest()).decode()
    request = urllib.request.Request(
        f"{endpoint.rstrip('/')}/{name}?restype=container",
        method="PUT",
        headers={
            "x-ms-date": date,
            "x-ms-version": "2021-08-06",
            "Authorization": f"SharedKey {ACCOUNT}:{signature}",
            "Content-Length": "0",
        },
    )
    try:
        urllib.request.urlopen(request).close()
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise


@pytest.fixture
def storage(monkeypatch: pytest.MonkeyPatch) -> StorageDefinition:
    assert ENDPOINT is not None
    create_container(ENDPOINT, CONTAINER)
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_KEY", KEY)
    for env in ("AZURE_STORAGE_SAS_TOKEN", "AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET"):
        monkeypatch.delenv(env, raising=False)
    return StorageDefinition(
        name="lake",
        type="adls",
        bucket=None,
        region=None,
        account=ACCOUNT,
        container=CONTAINER,
        prefix=None,
        endpoint=ENDPOINT,
        path_style_access=None,
    )


def floe_file_io(storage: StorageDefinition, monkeypatch: pytest.MonkeyPatch, location: str) -> FileIO:
    """The FileIO PyIceberg builds from the props `_open_catalog` passes to `load_catalog`."""
    seen: dict[str, str] = {}

    def capture(_name: str, **props: str) -> object:
        seen.update(props)
        return object()

    monkeypatch.setattr("floe.iceberg.catalog.load_catalog", capture)
    _open_catalog(CATALOG, storage)
    return load_file_io(seen, location)


def round_trip(io: FileIO, location: str) -> bytes:
    with io.new_output(location).create(overwrite=True) as out:
        out.write(b"floe")
    with io.new_input(location).open() as src:
        return src.read()


def test_the_fileio_props_reach_azurite_at_a_container_location(
    storage: StorageDefinition, monkeypatch: pytest.MonkeyPatch
) -> None:
    location = f"abfs://{CONTAINER}/floe-it/{uuid.uuid4().hex}.bin"
    assert round_trip(floe_file_io(storage, monkeypatch, location), location) == b"floe"


def test_the_fileio_reads_and_writes_floes_own_abfss_location(
    storage: StorageDefinition, monkeypatch: pytest.MonkeyPatch
) -> None:
    location = azure_store(storage).resolve_uri(f"floe-it/{uuid.uuid4().hex}.bin")
    assert location.startswith(f"abfss://{CONTAINER}@{ACCOUNT}.dfs.core.windows.net/")
    assert round_trip(floe_file_io(storage, monkeypatch, location), location) == b"floe"


def test_duckdb_reaches_azurite_through_the_connection_string_secret(
    storage: StorageDefinition,
) -> None:
    import duckdb

    secret = next(s for s in _duckdb_setup(CATALOG, storage) if "TYPE azure" in s)
    assert "CONNECTION_STRING" in secret
    con = duckdb.connect()
    con.execute(secret)
    uri = f"azure://{CONTAINER}/floe-it/{uuid.uuid4().hex}.parquet"
    con.execute(f"COPY (SELECT 1 AS id, 'a' AS name) TO '{uri}' (FORMAT parquet)")
    assert con.execute(f"SELECT id, name FROM read_parquet('{uri}')").fetchall() == [(1, "a")]


class AdlsCatalog(LocalCatalog):
    """Tables at the location Floe asks for, read and written through the FileIO it configures."""

    def __init__(self, io: FileIO) -> None:
        super().__init__(Path())
        self.io = io

    def create_table(
        self,
        identifier: tuple[str, str],
        schema: Schema,
        location: str | None,
        partition_spec: PartitionSpec,
    ) -> Table:
        table = super().create_table(identifier, schema, location, partition_spec)
        table.metadata = table.metadata.model_copy(update={"location": location})
        table.io = self.io
        return table


def test_a_run_writes_and_reads_a_table_on_an_adls_warehouse_storage(
    storage: StorageDefinition, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    prefix = f"floe-it/{uuid.uuid4().hex}"
    root = azure_store(storage).resolve_uri(prefix)
    catalog = AdlsCatalog(floe_file_io(storage, monkeypatch, root))
    monkeypatch.setattr("floe.iceberg.sink.open_catalog", lambda *_: catalog)  # pyright: ignore[reportUnknownLambdaType] -- stub
    config = """\
version: "0.3"
storages:
  default: local
  definitions:
    - {{name: local, type: local}}
    - {{name: lake, type: adls, account: {account}, container: {container}, endpoint: "{endpoint}"}}
catalogs:
  default: rest
  definitions:
    - {{name: rest, type: rest, uri: "http://localhost:1", warehouse_storage: lake, warehouse_prefix: "{prefix}"}}
entities:
  - name: orders
    source: {{format: csv, path: in}}
    sink:
      write_mode: {mode}
      accepted: {{format: iceberg, path: out, iceberg: {{namespace: sales}}}}
    policy: {{severity: warn}}
    schema: {{columns: [{{name: id, type: int64}}, {{name: name, type: string}}]}}
report: {{path: report}}
"""
    names = {"account": ACCOUNT, "container": CONTAINER, "endpoint": ENDPOINT, "prefix": prefix}
    (tmp_path / "in").mkdir()

    def run(mode: str, rows: str) -> list[tuple[int, str]]:
        (tmp_path / "in/orders.csv").write_text(f"id;name\n{rows}")
        (tmp_path / "floe.yml").write_text(config.format(mode=mode, **names))
        assert floe.run(str(tmp_path / "floe.yml")).summary["run"]["status"] == "success"
        found = catalog.load_table(("sales", "orders")).scan().to_arrow().to_pylist()
        return sorted((row["id"], row["name"]) for row in found)

    assert run("overwrite", "1;a\n2;b\n") == [(1, "a"), (2, "b")]
    assert run("append", "3;c\n") == [(1, "a"), (2, "b"), (3, "c")]
    assert run("overwrite", "4;d\n") == [(4, "d")]
    table = catalog.load_table(("sales", "orders"))
    assert table.location() == f"{root}/sales/orders"
    assert all(t.file.file_path.startswith(f"{root}/sales/orders/data/") for t in table.scan().plan_files())
