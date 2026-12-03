"""Ported from `crates/floe-core/tests/unit/io/storage/` (s3 option cases); no network."""

from pathlib import Path

import pytest
from botocore.awsrequest import AWSPreparedRequest
from botocore.stub import Stubber

from floe.errors import FloeRunError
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
    assert S3Client("b", "us-east-1", "http://minio:9000/").endpoint == S3Client("b", "us-east-1", "http://minio:9000").endpoint  # fmt: skip


def test_939_source_mtime_reads_the_legacy_copy_metadata(monkeypatch: pytest.MonkeyPatch) -> None:  # fmt: skip
    """An archive copy no longer sets metadata (a plain server-side copy), but one written before still carries it."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = S3Client("b", "us-east-1")
    meta = {"owner": "x", "floe-source-mtime": "2026-10-24T10:00:00Z"}
    with Stubber(client._client) as stub:  # pyright: ignore[reportPrivateUsage]
        stub.add_response("copy_object", {}, {"Bucket": "b", "Key": "arch/a.csv", "CopySource": {"Bucket": "b", "Key": "in/a.csv"}})  # pyright: ignore[reportUnknownMemberType]  # fmt: skip
        stub.add_response("head_object", {"Metadata": meta}, {"Bucket": "b", "Key": "arch/a.csv"})  # pyright: ignore[reportUnknownMemberType]  # fmt: skip
        stub.add_response("head_object", {"Metadata": {}}, {"Bucket": "b", "Key": "arch/old.csv"})  # pyright: ignore[reportUnknownMemberType]  # fmt: skip
        stub.add_response("head_object", {"Metadata": {"Floe-Source-Mtime": "2026-10-24T10:00:00Z"}}, {"Bucket": "b", "Key": "arch/go.csv"})  # pyright: ignore[reportUnknownMemberType]  # fmt: skip
        client.copy("s3://b/in/a.csv", "s3://b/arch/a.csv")
        assert client.source_mtime("s3://b/arch/a.csv") == "2026-10-24T10:00:00Z"
        assert client.source_mtime("s3://b/arch/old.csv") is None
        assert client.source_mtime("s3://b/arch/go.csv") == "2026-10-24T10:00:00Z"  # header case kept by botocore  # fmt: skip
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

    client._client.meta.events.register_last("before-send.s3.PutObject", capture)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]  # fmt: skip
    for expected in (None, '"etag"'):
        with pytest.raises(_Sent):
            client.write_conditional("s3://b/state.json", expected, b"x")
    with pytest.raises(_Sent):
        client.write("s3://b/data.parquet", b"x")
    assert expect == [None, None, b"100-continue"]
