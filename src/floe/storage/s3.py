"""S3 storage client, ported from `io/storage/providers/s3.rs` (`S3Client`)."""

import os
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from floe.errors import FloeStorageError
from floe.extras import missing
from floe.storage.paths import fnv1a_hex, parse_s3_uri
from floe.storage.types import ObjectRef, StoredObject

if TYPE_CHECKING:
    from botocore.awsrequest import AWSPreparedRequest
    from botocore.exceptions import BotoCoreError, ClientError
else:
    try:
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError:
        # no s3 extra: `S3Client()` raises, so nothing below is ever caught
        BotoCoreError = ClientError = Exception

_CONFLICT = ("PreconditionFailed", "ConditionalRequestConflict", "412", "409")
_NOT_FOUND = ("NoSuchKey", "NotFound", "404")
# the token codes come with a 400: from S3, or from STS while botocore renews the credentials
_DENIED = (
    "401",
    "403",
    "InvalidAccessKeyId",
    "SignatureDoesNotMatch",
    "ExpiredToken",
    "ExpiredTokenException",
    "InvalidIdentityToken",
    "InvalidToken",
    "TokenRefreshRequired",
)
# botocore has no usable credentials; by name, as `LoginError` is newer than the oldest boto3 Floe accepts
_NO_CREDENTIALS = {
    "NoCredentialsError",
    "PartialCredentialsError",
    "CredentialRetrievalError",
    "RefreshWithMFAUnsupportedError",
    "TokenRetrievalError",
    "SSOError",
    "LoginError",
    "RuntimeError",  # raised as is when the renewed credentials are expired too
}
# the metadata key archive copies carried before the source-mtime sidecar; still read, so older archives keep their partition order
_SOURCE_MTIME = "floe-source-mtime"
# botocore's names for environment keys, container and instance metadata
_NO_PROFILE = ("env", "container-role", "iam-role")


def resolve_path_style_access(configured: bool | None) -> bool:
    if configured is not None:
        return configured
    env = os.environ.get("AWS_S3_FORCE_PATH_STYLE", "").strip()
    return env == "1" or env.lower() == "true"


def _code(err: ClientError) -> str:
    return str(err.response.get("Error", {}).get("Code", ""))


def _is(err: ClientError, codes: tuple[str, ...]) -> bool:
    status = str(err.response.get("ResponseMetadata", {}).get("HTTPStatusCode", ""))
    return _code(err) in codes or status in codes


def _fail(what: str, e: Exception) -> FloeStorageError:
    msg = f"{what}: {e}"
    if _is(e, _DENIED) if isinstance(e, ClientError) else any(c.__name__ in _NO_CREDENTIALS for c in type(e).__mro__):
        return FloeStorageError(msg, code="storage_access_denied")
    return FloeStorageError(msg, code="storage_error")


def _no_expect_on_conditional_put(request: "AWSPreparedRequest", **_: object) -> None:
    """Scaleway refuses a precondition (412) without `100 Continue`, then reads the next request on the connection as the unsent body."""
    if "If-Match" in request.headers or "If-None-Match" in request.headers:
        del request.headers["Expect"]


def _iso(ts: datetime | None) -> str | None:
    return ts and ts.astimezone(UTC).isoformat().replace("+00:00", "Z")


def temp_path_for_key(temp_dir: Path, key: str) -> Path:
    name = key.rsplit("/", 1)[-1] or "object"
    safe = "".join(c if c.isascii() and (c.isalnum() or c in "-_.") else "_" for c in name)
    return temp_dir / f"{fnv1a_hex(key)}_{safe}"


class S3Client:
    def __init__(
        self,
        bucket: str,
        region: str | None = None,
        endpoint: str | None = None,
        path_style_access: bool | None = None,
    ) -> None:
        try:
            import boto3
            from botocore.config import Config
        except ImportError as e:
            raise missing("s3", "an s3 storage") from e
        self.bucket = bucket
        self._session = boto3.session.Session()
        self._client = self._session.client(  # pyright: ignore[reportUnknownMemberType]  # stubs cover s3 only
            "s3",
            region_name=region,
            endpoint_url=endpoint,
            config=Config(
                s3={"addressing_style": "path"} if resolve_path_style_access(path_style_access) else None,
                # boto3 >= 1.36 adds CRC checksums that S3-compatible services may reject.
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )
        self._client.meta.events.register("before-send.s3.PutObject", _no_expect_on_conditional_put)
        self.endpoint: str = self._client.meta.endpoint_url.rstrip("/")  # pyright: ignore[reportUnknownMemberType]  # identifies the store behind a bucket name

    def scan_options(self) -> dict[str, str]:
        """The options for Polars to read an object as this client does: its resolved endpoint and region, path-style.

        Polars takes the credentials from the same boto3 chain, but not if there is any other option: with
        `AWS_ALLOW_HTTP` it ignores a profile. It allows an `http://` endpoint without it.
        """
        return {"AWS_ENDPOINT_URL": self.endpoint, "AWS_REGION": self._client.meta.region_name}

    def profile_keys(self) -> dict[str, str]:
        """The `AWS_*` keys this client signs with if they come from the AWS files (a profile's keys, process, SSO or role), else empty."""
        found = self._session.get_credentials()
        if found is None or found.method in _NO_PROFILE:
            return {}
        # a web identity can also be in a profile
        in_env = {"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN"} <= os.environ.keys()
        if found.method == "assume-role-with-web-identity" and in_env:
            return {}
        try:
            keys = found.get_frozen_credentials()
        except (ClientError, BotoCoreError) as e:
            raise FloeStorageError(f"s3 credentials failed: {e}", code="storage_error") from e
        named = {
            "AWS_ACCESS_KEY_ID": keys.access_key,
            "AWS_SECRET_ACCESS_KEY": keys.secret_key,
            "AWS_SESSION_TOKEN": keys.token or "",
        }
        # delta-rs takes a key it is not given from the environment, so a token there is replaced with an empty one
        return {k: v for k, v in named.items() if v or k in os.environ}

    def resolve_uri(self, path: str) -> str:
        key = path.lstrip("/")
        return f"s3://{self.bucket}/{key}" if key else f"s3://{self.bucket}"

    def list(self, prefix: str, start_after: str = "") -> list[ObjectRef]:
        """Keys under `prefix`; only those after `start_after`."""
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            pages = (
                paginator.paginate(Bucket=self.bucket, Prefix=prefix, StartAfter=start_after)
                if start_after
                else paginator.paginate(Bucket=self.bucket, Prefix=prefix)
            )
            return [
                ObjectRef(
                    f"s3://{self.bucket}/{o['Key']}",
                    o["Key"],
                    _iso(o.get("LastModified")),
                    o.get("Size"),
                )
                for page in pages
                for o in page.get("Contents", [])
                if "Key" in o
            ]
        except (ClientError, BotoCoreError, RuntimeError) as e:
            raise _fail(f"s3 list objects failed for bucket {self.bucket}", e) from e

    def download(self, uri: str, temp_dir: Path) -> Path:
        bucket, key = parse_s3_uri(uri)
        dest = temp_path_for_key(temp_dir, key)
        try:
            body = self._client.get_object(Bucket=bucket, Key=key)["Body"]
            dest.parent.mkdir(parents=True, exist_ok=True)
            with dest.open("wb") as f:
                shutil.copyfileobj(body, f)
        except (ClientError, BotoCoreError, RuntimeError, OSError) as e:
            raise _fail("s3 get object failed", e) from e
        return dest

    def write(self, uri: str, body: bytes) -> None:
        bucket, key = parse_s3_uri(uri)
        try:
            self._client.put_object(Bucket=bucket, Key=key, Body=body)
        except (ClientError, BotoCoreError, RuntimeError) as e:
            raise _fail("s3 put object failed", e) from e

    def copy(self, src_uri: str, dst_uri: str) -> None:
        (sb, sk), (db, dk) = parse_s3_uri(src_uri), parse_s3_uri(dst_uri)
        try:
            self._client.copy_object(Bucket=db, Key=dk, CopySource={"Bucket": sb, "Key": sk})
        except (ClientError, BotoCoreError, RuntimeError) as e:
            raise _fail("s3 copy object failed", e) from e

    def source_mtime(self, uri: str) -> str | None:
        """The source mtime in the metadata of an archive copy made before the sidecar; None otherwise."""
        bucket, key = parse_s3_uri(uri)
        try:
            meta = self._client.head_object(Bucket=bucket, Key=key).get("Metadata", {})
            # a Go server (MinIO, SeaweedFS) may send the header canonicalised: `X-Amz-Meta-Floe-Source-Mtime`
            return next((v for k, v in meta.items() if k.lower() == _SOURCE_MTIME), None)
        except (ClientError, BotoCoreError, RuntimeError) as e:
            raise _fail(f"s3 head object failed for {uri}", e) from e

    def delete(self, uri: str) -> None:
        bucket, key = parse_s3_uri(uri)
        try:
            self._client.delete_object(Bucket=bucket, Key=key)
        except (ClientError, BotoCoreError, RuntimeError) as e:
            raise _fail("s3 delete object failed", e) from e

    def read(self, uri: str) -> StoredObject | None:
        bucket, key = parse_s3_uri(uri)
        try:
            resp = self._client.get_object(Bucket=bucket, Key=key)
            return StoredObject(resp["Body"].read(), resp.get("ETag", ""))
        except ClientError as e:
            if _is(e, _NOT_FOUND):
                return None
            raise _fail("s3 get object failed", e) from e
        except (BotoCoreError, RuntimeError) as e:
            raise _fail("s3 get object failed", e) from e

    def write_conditional(self, uri: str, expected_version: str | None, body: bytes) -> str | None:
        bucket, key = parse_s3_uri(uri)
        try:
            if expected_version is None:
                resp = self._client.put_object(Bucket=bucket, Key=key, Body=body, IfNoneMatch="*")
            else:
                resp = self._client.put_object(Bucket=bucket, Key=key, Body=body, IfMatch=expected_version)
            return resp.get("ETag", "")
        except ClientError as e:
            if _is(e, _CONFLICT):
                return None
            raise _fail("s3 put object failed", e) from e
        except (BotoCoreError, RuntimeError) as e:
            raise _fail("s3 put object failed", e) from e
