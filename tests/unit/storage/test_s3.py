"""Ported from `crates/floe-core/tests/unit/io/storage/` (s3 option cases); no network."""

import json
import threading
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import cast

import polars as pl
import pytest
from botocore import exceptions as aws
from botocore.awsrequest import AWSPreparedRequest
from botocore.stub import Stubber

from floe.errors import FloeRunError, FloeStorageError
from floe.storage.inputs import InputFile, localize_input
from floe.storage.s3 import S3Client, resolve_path_style_access


def test_path_style_config_beats_env_and_env_accepts_1_or_true(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("AWS_S3_FORCE_PATH_STYLE", raising=False)
    assert resolve_path_style_access(None) is False
    for value, want in [("1", True), (" TRUE ", True), ("yes", False), ("", False)]:
        monkeypatch.setenv("AWS_S3_FORCE_PATH_STYLE", value)
        assert resolve_path_style_access(None) is want
    assert resolve_path_style_access(False) is False
    monkeypatch.setenv("AWS_S3_FORCE_PATH_STYLE", "false")
    assert resolve_path_style_access(True) is True


def test_resolve_uri_and_client_options(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = S3Client("b", "eu-west-1", "http://localhost:9000", True)
    assert client.resolve_uri("/a/b.csv") == "s3://b/a/b.csv"
    assert client.resolve_uri("") == "s3://b"


def test_localize_requires_client_and_temp_dir(tmp_path: Path) -> None:
    file = InputFile("s3://b/k.csv", "k.csv", "k", None, None)
    with pytest.raises(FloeRunError, match="storage client required to download"):
        localize_input(file, None, tmp_path)


def test_localize_local_uri_is_not_copied(tmp_path: Path) -> None:
    file = InputFile("local:///data/k.csv", "k.csv", "k", None, None)
    local = localize_input(file, None, None)
    assert local.local_path == Path("/data/k.csv")
    assert not local.is_ephemeral


def test_list_keeps_leading_slash_in_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = S3Client("b", "us-east-1")
    with Stubber(client._client) as stub:  # pyright: ignore[reportPrivateUsage]
        stub.add_response(  # pyright: ignore[reportUnknownMemberType]
            "list_objects_v2",
            {"Contents": [{"Key": "/in/a.csv", "Size": 1}]},
            {"Bucket": "b", "Prefix": "/in/"},
        )
        assert [r.uri for r in client.list("/in/")] == ["s3://b//in/a.csv"]


def test_d30_list_passes_start_after(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = S3Client("b", "us-east-1")
    with Stubber(client._client) as stub:  # pyright: ignore[reportPrivateUsage]
        stub.add_response(  # pyright: ignore[reportUnknownMemberType]
            "list_objects_v2",
            {"Contents": [{"Key": "in/2026/10/23/a/x.csv", "Size": 1}]},
            {"Bucket": "b", "Prefix": "in/", "StartAfter": "in/2026/10/23"},
        )
        assert len(client.list("in/", "in/2026/10/23")) == 1


def test_endpoint_ignores_a_trailing_slash() -> None:
    """The same-store check compares endpoints to tell two stores apart: `http://minio:9000/` is the same store."""
    assert (
        S3Client("b", "us-east-1", "http://minio:9000/").endpoint
        == S3Client("b", "us-east-1", "http://minio:9000").endpoint
    )


def test_939_source_mtime_reads_the_legacy_copy_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    """An archive copy no longer sets metadata (a plain server-side copy), but one written before still carries it."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = S3Client("b", "us-east-1")
    meta = {"owner": "x", "floe-source-mtime": "2026-10-24T10:00:00Z"}
    with Stubber(client._client) as stub:  # pyright: ignore[reportPrivateUsage]
        stub.add_response(
            "copy_object", {}, {"Bucket": "b", "Key": "arch/a.csv", "CopySource": {"Bucket": "b", "Key": "in/a.csv"}}
        )  # pyright: ignore[reportUnknownMemberType]
        stub.add_response("head_object", {"Metadata": meta}, {"Bucket": "b", "Key": "arch/a.csv"})  # pyright: ignore[reportUnknownMemberType]
        stub.add_response("head_object", {"Metadata": {}}, {"Bucket": "b", "Key": "arch/old.csv"})  # pyright: ignore[reportUnknownMemberType]
        stub.add_response(
            "head_object",
            {"Metadata": {"Floe-Source-Mtime": "2026-10-24T10:00:00Z"}},
            {"Bucket": "b", "Key": "arch/go.csv"},
        )  # pyright: ignore[reportUnknownMemberType]
        client.copy("s3://b/in/a.csv", "s3://b/arch/a.csv")
        assert client.source_mtime("s3://b/arch/a.csv") == "2026-10-24T10:00:00Z"
        assert client.source_mtime("s3://b/arch/old.csv") is None
        assert client.source_mtime("s3://b/arch/go.csv") == "2026-10-24T10:00:00Z"  # header case kept by botocore
        stub.assert_no_pending_responses()


class _Sent(Exception):
    pass


def test_1432_conditional_puts_send_no_expect_continue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scaleway answers a refused precondition without `100 Continue`, then reads the next request on the connection as the unsent body."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = S3Client("b", "us-east-1")
    expect: list[object] = []

    def capture(request: AWSPreparedRequest, **_: object) -> None:
        expect.append(request.headers.get("Expect"))
        raise _Sent

    client._client.meta.events.register_last("before-send.s3.PutObject", capture)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]
    for expected in (None, '"etag"'):
        with pytest.raises(_Sent):
            client.write_conditional("s3://b/state.json", expected, b"x")
    with pytest.raises(_Sent):
        client.write("s3://b/data.parquet", b"x")
    assert expect == [None, None, b"100-continue"]


def test_polars_asks_for_an_object_as_the_client_does(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The endpoint, region and credentials come from the AWS environment, and `path_style_access: false` keeps the bucket."""
    asked: list[tuple[str, str]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            asked.append((self.path, self.headers["Authorization"].split(" ")[1]))
            self.send_response(403)
            self.end_headers()

        do_HEAD = do_GET

        def log_message(self, format: str, *args: object) -> None:
            pass

    (tmp_path / "config").write_text("[profile p]\nregion = eu-west-3\n")
    (tmp_path / "credentials").write_text("[p]\naws_access_key_id = KEY\naws_secret_access_key = x\n")
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION", "AWS_DEFAULT_REGION"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_PROFILE", "p")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("NO_PROXY", "*")
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.setenv("AWS_ENDPOINT_URL", f"http://127.0.0.1:{server.server_port}")
        client = S3Client("b", path_style_access=False)
        with pytest.raises(FloeStorageError):
            client.read("s3://b/a/k.parquet")
        with pytest.raises(OSError):
            pl.scan_parquet("s3://b/a/k.parquet", storage_options=client.scan_options(), glob=False).collect()
        server.shutdown()
    path, credential = asked[0]
    assert path == "/b/a/k.parquet"
    assert credential.startswith("Credential=KEY/") and "/eu-west-3/s3/" in credential
    assert set(asked) == {asked[0]}


class _Refusing(ThreadingHTTPServer):
    """Answers each request with `status` and an S3 error body, which repeats the access key as S3 does."""

    status, code = 400, "ExpiredToken"

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Refusal)


class _Refusal(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        server = cast(_Refusing, self.server)
        body = f"<Error><Code>{server.code}</Code><Message>No.</Message><AWSAccessKeyId>KEYID</AWSAccessKeyId></Error>"
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(server.status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body.encode())

    do_HEAD = do_PUT = do_DELETE = do_GET

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def refusing(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Refusing]:
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "KEYID")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "SECRET")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "TOKEN")
    monkeypatch.setenv("AWS_MAX_ATTEMPTS", "1")
    monkeypatch.setenv("NO_PROXY", "*")
    with _Refusing() as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server
        server.shutdown()


def _client(server: _Refusing) -> S3Client:
    return S3Client("b", "us-east-1", f"http://127.0.0.1:{server.server_port}", True)


def _calls(client: S3Client, temp_dir: Path) -> list[tuple[str, Callable[[], object]]]:
    """Every request of the client, with the start of its error message."""
    uri = "s3://b/k"
    return [
        ("s3 list objects failed for bucket b: ", lambda: client.list("in/")),
        ("s3 get object failed: ", lambda: client.read(uri)),
        ("s3 get object failed: ", lambda: client.download(uri, temp_dir)),
        ("s3 put object failed: ", lambda: client.write(uri, b"x")),
        ("s3 put object failed: ", lambda: client.write_conditional(uri, None, b"x")),
        ("s3 copy object failed: ", lambda: client.copy(uri, "s3://b/k2")),
        ("s3 delete object failed: ", lambda: client.delete(uri)),
        ("s3 head object failed for s3://b/k: ", lambda: client.source_mtime(uri)),
    ]


def _failure(call: Callable[[], object]) -> FloeStorageError:
    with pytest.raises(FloeStorageError) as err:
        call()
    assert not any(secret in str(err.value) for secret in ("KEYID", "SECRET", "TOKEN"))
    return err.value


def test_1923_an_expired_token_is_access_denied(refusing: _Refusing, tmp_path: Path) -> None:
    *calls, (_, head) = _calls(_client(refusing), tmp_path)
    for message, call in calls:
        err = _failure(call)
        assert str(err).startswith(f"{message}An error occurred (ExpiredToken) when calling the ")
        assert err.code == "storage_access_denied"
    # a HEAD response has no body: only the status is known, and a 400 can be anything
    assert _failure(head).code == "storage_error"
    refusing.status = 403
    assert _failure(head).code == "storage_access_denied"


@pytest.mark.parametrize(
    ("status", "code", "want"),
    [
        (401, "Unauthorized", "storage_access_denied"),
        (403, "AccessDenied", "storage_access_denied"),
        (400, "ExpiredTokenException", "storage_access_denied"),
        (400, "InvalidAccessKeyId", "storage_access_denied"),
        (400, "InvalidIdentityToken", "storage_access_denied"),
        (400, "InvalidToken", "storage_access_denied"),
        (400, "SignatureDoesNotMatch", "storage_access_denied"),
        (400, "TokenRefreshRequired", "storage_access_denied"),
        (400, "InvalidArgument", "storage_error"),
        (500, "InternalError", "storage_error"),
    ],
)
def test_1923_the_code_of_a_refused_request(refusing: _Refusing, status: int, code: str, want: str) -> None:
    refusing.status, refusing.code = status, code
    assert _failure(lambda: _client(refusing).read("s3://b/k")).code == want


def test_1923_a_lost_race_and_a_missing_key_are_not_errors(refusing: _Refusing) -> None:
    client = _client(refusing)
    for refusing.status, refusing.code in ((409, "ConditionalRequestConflict"), (412, "PreconditionFailed")):
        assert client.write_conditional("s3://b/k", None, b"x") is None
        assert client.write_conditional("s3://b/k", '"etag"', b"x") is None
    refusing.status, refusing.code = 404, "NoSuchKey"
    assert client.read("s3://b/k") is None


@pytest.mark.parametrize(
    ("error", "want"),
    [
        (aws.NoCredentialsError(), "storage_access_denied"),
        (aws.PartialCredentialsError(provider="p", cred_var="v"), "storage_access_denied"),
        (aws.CredentialRetrievalError(provider="p", error_msg="m"), "storage_access_denied"),
        (aws.RefreshWithMFAUnsupportedError(), "storage_access_denied"),
        (aws.TokenRetrievalError(provider="p", error_msg="m"), "storage_access_denied"),
        (aws.UnauthorizedSSOTokenError(), "storage_access_denied"),
        # newer than the oldest boto3 Floe accepts
        *([(aws.LoginRefreshRequired(), "storage_access_denied")] if hasattr(aws, "LoginRefreshRequired") else []),
        (aws.ReadTimeoutError(endpoint_url="http://x"), "storage_error"),
        (aws.EndpointConnectionError(endpoint_url="http://x"), "storage_error"),
    ],
    ids=lambda v: type(v).__name__ if isinstance(v, Exception) else str(v),
)
def test_1923_the_code_of_a_botocore_error(refusing: _Refusing, error: Exception, want: str) -> None:
    client = _client(refusing)

    def fail(**_: object) -> None:
        raise error

    client._client.meta.events.register("before-send.s3", fail)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]  # hooks are only on the wrapped client; stubs leave `register` untyped
    assert _failure(lambda: client.read("s3://b/k")).code == want


def test_1923_renewed_credentials_that_are_expired_too_are_access_denied(
    refusing: _Refusing, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """botocore raises a plain `RuntimeError` for them, which left the client as it was."""
    creds = {"Version": 1, "AccessKeyId": "KEYID", "SecretAccessKey": "SECRET", "SessionToken": "TOKEN"}
    (tmp_path / "creds.json").write_text(json.dumps({**creds, "Expiration": "2020-01-01T00:00:00Z"}))
    (tmp_path / "config").write_text(f"[default]\ncredential_process = cat '{tmp_path / 'creds.json'}'\n")
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "none"))
    for message, call in _calls(_client(refusing), tmp_path):
        err = _failure(call)
        assert str(err).startswith(f"{message}Credentials were refreshed, but ")
        assert err.code == "storage_access_denied"
