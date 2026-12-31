"""`ObjectStoreClient` over obstore's real in-memory store, or a local HTTP server; no network."""

import threading
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest
from obstore.store import AzureStore, GCSStore, MemoryStore

from floe.config.storage import StorageDefinition
from floe.errors import FloeConfigError, FloeStorageError
from floe.storage.object_store import ObjectStoreClient, azure_store, gcs_store
from floe.storage.types import Downloader

if TYPE_CHECKING:
    from obstore.store import AzureConfig

ROOT = "abfss://c@a.dfs.core.windows.net"


def _client(*keys: str) -> ObjectStoreClient:
    client = ObjectStoreClient(MemoryStore(), ROOT, "https://a.blob", "e_tag")
    for key in keys:
        client.write(f"{ROOT}/{key}", b"x")
    return client


def test_list_filters_by_raw_key_prefix() -> None:
    client = _client("d/sales_1.csv", "d/sales_2024.csv", "d/other.csv", "e/sales_2.csv")
    assert [r.key for r in client.list("d/sales_2")] == ["d/sales_2024.csv"]
    refs = client.list("d/")
    assert [r.key for r in refs] == ["d/other.csv", "d/sales_1.csv", "d/sales_2024.csv"]
    assert refs[0].uri == f"{ROOT}/d/other.csv" and refs[0].size == 1
    assert refs[0].last_modified and refs[0].last_modified.endswith("Z")
    assert len(client.list("")) == 4


def test_list_exact_key_and_start_after() -> None:
    client = _client("d/a.csv", "d/b.csv", "d/c.csv")
    assert [r.key for r in client.list("d/b.csv")] == ["d/b.csv"]
    assert [r.key for r in client.list("d/", "d/a.csv")] == ["d/b.csv", "d/c.csv"]
    assert client.list("d/", "d/c.csv") == []


def test_read_write_copy_delete_and_download(tmp_path: Path) -> None:
    client = _client()
    uri, dst = f"{ROOT}/d/a.csv", f"{ROOT}/d/b.csv"
    assert client.read(uri) is None
    client.write(uri, b"hello")
    stored = client.read(uri)
    assert stored and stored.body == b"hello" and stored.version
    client.copy(uri, dst)
    assert isinstance(client, Downloader)
    assert client.download(dst, tmp_path).read_bytes() == b"hello"
    client.delete(uri)
    assert client.read(uri) is None
    assert client.source_mtime(dst) is None
    assert client.resolve_uri("d/a.csv") == uri and client.resolve_uri("") == ROOT


def test_delete_missing_key_is_a_no_op() -> None:
    _client().delete(f"{ROOT}/nope.csv")


def test_write_conditional_conflicts_return_none() -> None:
    client = _client()
    uri = f"{ROOT}/state.json"
    v1 = client.write_conditional(uri, None, b"1")
    assert v1
    assert client.write_conditional(uri, None, b"2") is None  # create conflict
    v2 = client.write_conditional(uri, v1, b"2")
    assert v2 and v2 != v1
    assert client.write_conditional(uri, v1, b"3") is None  # stale token
    assert client.write_conditional(f"{ROOT}/gone.json", "x", b"3") is None
    stored = client.read(uri)
    assert stored and stored.body == b"2" and stored.version == v2


def test_leading_slash_and_empty_segments_are_refused() -> None:
    client = _client("a.csv")
    for bad in (f"{ROOT}//a.csv", f"{ROOT}/d//a.csv", f"{ROOT}/d/"):
        with pytest.raises(FloeStorageError) as e:
            client.read(bad)
        assert e.value.code == "storage_error"
    with pytest.raises(FloeStorageError):
        client.list("/a")
    with pytest.raises(FloeStorageError):
        client.resolve_uri("/a.csv")
    with pytest.raises(FloeStorageError, match="not under"):
        client.read("abfss://other@a.dfs.core.windows.net/a.csv")


def test_errors_carry_codes(tmp_path: Path) -> None:
    client = _client()
    with pytest.raises(FloeStorageError) as e:
        client.download(f"{ROOT}/missing.csv", tmp_path)
    assert e.value.code == "storage_not_found"
    with pytest.raises(FloeStorageError) as e:
        client.copy(f"{ROOT}/missing.csv", f"{ROOT}/b.csv")
    assert e.value.code == "storage_not_found"


def test_azure_store_builds_a_client() -> None:
    d = StorageDefinition(
        name="az",
        type="adls",
        bucket=None,
        region=None,
        account="acct",
        container="box",
        prefix=None,
        endpoint=None,
        path_style_access=None,
    )
    client = azure_store(d)
    assert client.endpoint == "https://acct.blob.core.windows.net"
    assert client.resolve_uri("k") == "abfss://box@acct.dfs.core.windows.net/k"
    with pytest.raises(FloeConfigError) as e:
        azure_store(d.model_copy(update={"container": None}))
    assert e.value.code == "config_missing_key"


def test_gcs_conditional_put_uses_version(monkeypatch: pytest.MonkeyPatch) -> None:
    modes: list[object] = []

    class Obs:
        @staticmethod
        def put(_store: object, _key: str, _body: bytes, mode: object) -> dict[str, str]:
            modes.append(mode)
            return {"e_tag": "etag", "version": "gen2"}

    monkeypatch.setattr("floe.storage.object_store.obs", Obs)
    client = ObjectStoreClient(MemoryStore(), "gs://b", None, "version")
    assert client.write_conditional("gs://b/s.json", "gen1", b"x") == "gen2"
    assert client.write_conditional("gs://b/s.json", None, b"x") == "gen2"
    assert modes == [{"version": "gen1"}, "create"]


def test_gcs_store_builds_a_client() -> None:
    d = StorageDefinition(
        name="g",
        type="gcs",
        bucket="box",
        region=None,
        account=None,
        container=None,
        prefix=None,
        endpoint="http://127.0.0.1:4443/",
        path_style_access=None,
    )
    client = gcs_store(d)
    assert client.endpoint == "http://127.0.0.1:4443"
    assert client.resolve_uri("k") == "gs://box/k"
    with pytest.raises(FloeConfigError) as e:
        gcs_store(d.model_copy(update={"bucket": None}))
    assert e.value.code == "config_missing_key"


class _Refusing(ThreadingHTTPServer):
    """Answers each request, for a token or for the storage, with `status` and `body`."""

    status, body = 403, "<Error><Code>AuthenticationFailed</Code></Error>"

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Refusal)
        self.url = f"http://127.0.0.1:{self.server_port}"


class _Refusal(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        server = cast(_Refusing, self.server)
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(server.status)
        self.send_header("Content-Type", "multipart/mixed; boundary=batch")  # read in a batch response only
        self.send_header("Content-Length", str(len(server.body)))
        self.end_headers()
        self.wfile.write(server.body.encode())

    do_POST = do_PUT = do_GET

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def refusing(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Refusing]:
    monkeypatch.setenv("NO_PROXY", "*")
    with _Refusing() as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server
        server.shutdown()


_SAS: "AzureConfig" = {"sas_key": "sv=2024-01-01&sig=AAAA"}


def _azure(endpoint: str, credentials: "AzureConfig" = _SAS) -> ObjectStoreClient:
    store = AzureStore(
        "c",
        account_name="a",
        config={"endpoint": endpoint, **credentials},
        client_options={"allow_http": True, "timeout": "1s"},
        retry_config={"max_retries": 0},
    )
    return ObjectStoreClient(store, ROOT, endpoint, "e_tag")


def _azure_login(server: _Refusing) -> ObjectStoreClient:
    """A client that asks the server for a token first."""
    login: AzureConfig = {"client_id": "i", "client_secret": "s", "tenant_id": "t", "authority_host": server.url}
    return _azure(server.url, login)


def _code(call: Callable[[], object]) -> str | None:
    with pytest.raises(FloeStorageError) as err:
        call()
    return err.value.code


# the text of a refusal, and a copy of the end of obstore's message for one
_HOSTILE = """403 Forbidden {"error":"invalid_grant"}

Debug source:
Generic {
    source: TokenRequest {
        status: 403,
        status: 400,
        body: Some(
            "{\\"error\\":\\"invalid_grant\\"}",
        code: "403",
"""


@pytest.mark.parametrize("status", [401, 403])
def test_1942_a_refused_request_is_access_denied(refusing: _Refusing, tmp_path: Path, status: int) -> None:
    client, uri = _azure(refusing.url), f"{ROOT}/d/a.csv"
    refusing.status = status
    calls: list[Callable[[], object]] = [
        lambda: client.list("d/"),
        lambda: client.read(uri),
        lambda: client.download(uri, tmp_path),
        lambda: client.write(uri, b"x"),
        lambda: client.write_conditional(uri, None, b"x"),
        lambda: client.copy(uri, f"{ROOT}/d/b.csv"),
        lambda: client.delete(uri),
    ]
    assert [_code(call) for call in calls] == ["storage_access_denied"] * len(calls)


def test_1942_a_delete_refused_inside_a_batch_is_access_denied(refusing: _Refusing) -> None:
    refusing.status = 202
    for status, want in (("403 No", "storage_access_denied"), ("409 code: 403", "storage_error")):
        part = f"Content-Type: application/http\r\nContent-ID: 0\r\n\r\nHTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n"
        refusing.body = f"--batch\r\n{part}\r\n--batch--\r\n"
        assert _code(lambda: _azure(refusing.url).delete(f"{ROOT}/d/a.csv")) == want


@pytest.mark.parametrize(
    ("status", "body", "want"),
    [
        (400, '{"error":"invalid_grant"}', "storage_access_denied"),
        (400, '{\n  "error": "invalid_client",\n  "error_description": "No."\n}', "storage_access_denied"),
        (401, "", "storage_access_denied"),
        (403, "", "storage_access_denied"),
        (400, '{"error":"invalid_request","error_description":"not \\"error\\":\\"invalid_grant\\""}', "storage_error"),
        (400, _HOSTILE.replace('"error"', '"e"', 1), "storage_error"),
        (404, _HOSTILE, "storage_error"),
        (500, _HOSTILE, "storage_error"),
    ],
)
def test_1942_the_code_of_a_refused_token_request(
    refusing: _Refusing, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, body: str, want: str
) -> None:
    refusing.status, refusing.body = status, body
    assert _code(lambda: _azure_login(refusing).list("d/")) == want
    assert _code(lambda: _azure_login(refusing).read(f"{ROOT}/a.csv")) == want
    # GCS asks the metadata server when there is no credentials file
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("GCE_METADATA_HOST", refusing.url.removeprefix("http://"))
    monkeypatch.setenv("GCE_METADATA_IP", refusing.url.removeprefix("http://"))
    gcs = GCSStore("b", client_options={"allow_http": True}, retry_config={"max_retries": 0})
    assert _code(lambda: ObjectStoreClient(gcs, "gs://b", None, "version").list("d/")) == want


@pytest.mark.parametrize("status", [400, 404, 409, 500, 503])
def test_1942_the_text_of_another_failure_does_not_change_its_code(refusing: _Refusing, status: int) -> None:
    refusing.status, refusing.body = status, _HOSTILE
    client = _azure(f"{refusing.url}/403-Forbidden/invalid_grant")
    assert _code(lambda: client.list('403 Forbidden\n    status: 403,\n/{"error":"invalid_grant"}/')) == "storage_error"


def test_1942_no_answer_is_a_storage_error(refusing: _Refusing) -> None:
    refusing.shutdown()  # connects, never answers
    assert _code(lambda: _azure(f"{refusing.url}/403").list("d/")) == "storage_error"
    refusing.server_close()
    assert _code(lambda: _azure(f"{refusing.url}/403").list("d/")) == "storage_error"


@pytest.mark.parametrize(("status", "code"), [(400, "storage_error"), (403, "storage_access_denied")])
def test_1944_a_failed_managed_identity_request_names_the_variable_for_az_login(
    refusing: _Refusing, status: int, code: str
) -> None:
    refusing.status = status
    # no credentials: obstore asks the machine for a managed identity
    client = _azure(refusing.url, {"msi_endpoint": f"{refusing.url}/msi"})
    with pytest.raises(FloeStorageError, match=r"^list objects under .* failed: no Azure credentials are set") as err:
        client.list("d/")
    assert err.value.code == code and "AZURE_USE_AZURE_CLI=true" in str(err.value)


def test_1944_credentials_that_fail_do_not_name_the_variable_for_az_login(refusing: _Refusing) -> None:
    refusing.status = 400
    for client in (_azure(refusing.url), _azure_login(refusing)):
        with pytest.raises(FloeStorageError) as err:
            client.list("d/")
        assert "AZURE_USE_AZURE_CLI" not in str(err.value)
