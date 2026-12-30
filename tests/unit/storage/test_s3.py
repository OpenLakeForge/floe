"""Ported from `crates/floe-core/tests/unit/io/storage/` (s3 option cases); no network."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import polars as pl
import pytest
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
