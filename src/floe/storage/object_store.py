"""obstore-backed storage client (Azure with the `e_tag` CAS token, GCS with the object `version`)."""

import re
from datetime import UTC
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast

from floe.config.storage import StorageDefinition
from floe.errors import FloeConfigError, FloeStorageError
from floe.extras import missing
from floe.storage.s3 import temp_path_for_key
from floe.storage.types import ObjectRef, StoredObject

if TYPE_CHECKING:
    import obstore as obs
    from obstore import PutMode, UpdateVersion
    from obstore import exceptions as oe
    from obstore.store import ObjectStore
else:
    try:
        import obstore as obs
        from obstore import exceptions as oe
    except ImportError:
        # no adls/gcs extra: `azure_store()` raises, so nothing below is ever called
        obs = oe = None


# A refusal in the debug dump that ends obstore's message: HTTP 401 or 403, or the OAuth error of a token request (a 400).
# The dump escapes the line ends and quotes of a key or a server's answer, so these lines are never their text.
_REFUSED = re.compile(
    r"""^\ +(?:
        status:\ 40[13],$
        | code:\ "40[13]",$  # one delete of a batch
        | source:\ TokenRequest\ \{\n(?:.*\n)+?\ +status:\ 400,\n\ +body:\ Some\(\n
          \ +".*\\"error\\":\ *\\"invalid_(?:grant|client)\\"
    )""",
    re.MULTILINE | re.VERBOSE,
)
# The URL of a managed identity request in that dump: obstore sends one when no credentials are set.
_MANAGED_IDENTITY = re.compile(r"^ +http\S+&resource=https%3A%2F%2Fstorage\.azure\.com,$", re.MULTILINE)


def _refused(e: Exception) -> bool:
    """obstore has no class or attribute for a refused listing, batch delete or token request: only its message tells."""
    if isinstance(e, (oe.PermissionDeniedError, oe.UnauthenticatedError)):
        return True
    _, dump, text = str(e).rpartition("\n\nDebug source:\n")
    return isinstance(e, oe.GenericError) and bool(dump and _REFUSED.search(text))


def _fail(what: str, e: Exception) -> FloeStorageError:
    hint = ""
    if _MANAGED_IDENTITY.search(str(e)):
        hint = "no Azure credentials are set, and this machine's managed identity gave no token. Set AZURE_USE_AZURE_CLI=true to use `az login`: "
    msg = f"{what} failed: {hint}{e}"
    if isinstance(e, FileNotFoundError):
        return FloeStorageError(msg, code="storage_not_found")
    if _refused(e):
        return FloeStorageError(msg, code="storage_access_denied")
    if isinstance(e, (oe.AlreadyExistsError, oe.PreconditionError)):
        return FloeStorageError(msg, code="storage_conflict")
    return FloeStorageError(msg, code="storage_error")


def _check(key: str, *, prefix: bool = False) -> str:
    """obstore strips a leading `/` and rejects `a//b`: refuse both, so a key never names another object."""
    if key.startswith("/") or "//" in key or (not prefix and (not key or key.endswith("/"))):
        raise FloeStorageError(
            f"invalid object key {key!r}: a key has no leading or empty path segment", code="storage_error"
        )
    return key


class ObjectStoreClient:
    def __init__(
        self,
        store: "ObjectStore",
        root_uri: str,
        endpoint: str | None,
        token_field: Literal["e_tag", "version"],
    ) -> None:
        self._store, self._root = store, root_uri.rstrip("/")
        self.endpoint, self._token = endpoint, token_field

    def _key(self, uri: str) -> str:
        if not uri.startswith(f"{self._root}/"):
            raise FloeStorageError(f"{uri} is not under {self._root}", code="storage_error")
        return _check(uri.removeprefix(f"{self._root}/"))

    def resolve_uri(self, path: str) -> str:
        return f"{self._root}/{_check(path)}" if path else self._root

    def list(self, prefix: str, start_after: str = "") -> list[ObjectRef]:
        """Keys starting with the raw `prefix` after `start_after`, in key order, as S3 lists them."""
        _check(prefix, prefix=True)
        # obstore lists whole directories only: list the parent, then filter on the raw prefix
        directory = prefix.rpartition("/")[0]
        try:
            metas = [m for chunk in obs.list(self._store, directory or None) for m in chunk]
        except (oe.BaseError, OSError, ValueError) as e:
            raise _fail(f"list objects under {self._root}/{prefix}", e) from e
        return [
            ObjectRef(
                f"{self._root}/{m['path']}",
                m["path"],
                m["last_modified"].astimezone(UTC).isoformat().replace("+00:00", "Z"),
                m["size"],
            )
            for m in sorted(metas, key=lambda m: m["path"])
            if m["path"].startswith(prefix) and m["path"] > start_after
        ]

    def download(self, uri: str, temp_dir: Path) -> Path:
        key = self._key(uri)
        dest = temp_path_for_key(temp_dir, key)
        try:
            result = obs.get(self._store, key)
            dest.parent.mkdir(parents=True, exist_ok=True)
            with dest.open("wb") as f:
                for chunk in result:
                    f.write(chunk)
        except (oe.BaseError, OSError, ValueError) as e:
            raise _fail(f"get object {uri}", e) from e
        return dest

    def write(self, uri: str, body: bytes) -> None:
        try:
            obs.put(self._store, self._key(uri), body)
        except (oe.BaseError, OSError, ValueError) as e:
            raise _fail(f"put object {uri}", e) from e

    def copy(self, src_uri: str, dst_uri: str) -> None:
        try:
            obs.copy(self._store, self._key(src_uri), self._key(dst_uri))
        except (oe.BaseError, OSError, ValueError) as e:
            raise _fail(f"copy object {src_uri} to {dst_uri}", e) from e

    def source_mtime(self, uri: str) -> str | None:
        return None

    def delete(self, uri: str) -> None:
        try:
            obs.delete(self._store, self._key(uri))
        except FileNotFoundError:
            pass  # a missing key is a no-op, as on S3
        except (oe.BaseError, OSError, ValueError) as e:
            raise _fail(f"delete object {uri}", e) from e

    def read(self, uri: str) -> StoredObject | None:
        try:
            result = obs.get(self._store, self._key(uri))
            return StoredObject(bytes(result.bytes()), result.meta[self._token] or "")
        except FileNotFoundError:
            return None
        except (oe.BaseError, OSError, ValueError) as e:
            raise _fail(f"get object {uri}", e) from e

    def write_conditional(self, uri: str, expected_version: str | None, body: bytes) -> str | None:
        """The new version, or None when the object is not at `expected_version` (None: not there yet)."""
        mode: PutMode = "create" if expected_version is None else cast("UpdateVersion", {self._token: expected_version})
        try:
            put = obs.put(self._store, self._key(uri), body, mode=mode)
            return (put["e_tag"] if self._token == "e_tag" else put["version"]) or ""
        except (oe.AlreadyExistsError, oe.PreconditionError, FileNotFoundError):
            return None
        except (oe.BaseError, OSError, ValueError) as e:
            raise _fail(f"put object {uri}", e) from e


def azure_store(definition: StorageDefinition, *, env_endpoint: bool = False) -> ObjectStoreClient:
    """Credentials come from the environment (`AZURE_STORAGE_*`, `AZURE_CLIENT_*`). `env_endpoint`: no endpoint of its own, so `AZURE_STORAGE_ENDPOINT` and `AZURE_ALLOW_HTTP` apply."""
    try:
        from obstore.store import AzureStore
    except ImportError as e:
        raise missing("adls", "an adls storage") from e
    if not (definition.account and definition.container):
        raise FloeConfigError(
            f"storage {definition.name} requires account and container for type adls", code="config_missing_key"
        )
    account, container = definition.account, definition.container
    endpoint = definition.endpoint or (None if env_endpoint else f"https://{account}.blob.core.windows.net")
    endpoint = endpoint.rstrip("/") if endpoint else None
    try:
        store = AzureStore(
            container,
            account_name=account,
            config={"endpoint": endpoint} if endpoint else None,  # none: obstore reads AZURE_STORAGE_ENDPOINT
            client_options={"allow_http": True} if endpoint and endpoint.startswith("http://") else None,
        )
    except (oe.BaseError, ValueError) as e:
        raise _fail(f"azure store for {account}/{container}", e) from e
    return ObjectStoreClient(store, f"abfss://{container}@{account}.dfs.core.windows.net", endpoint, "e_tag")


def gcs_store(definition: StorageDefinition) -> ObjectStoreClient:
    """Credentials come from the environment (`GOOGLE_*`, Application Default Credentials). The CAS token is the object generation."""
    try:
        from obstore.store import GCSStore
    except ImportError as e:
        raise missing("gcs", "a gcs storage") from e
    if not definition.bucket:
        raise FloeConfigError(f"storage {definition.name} requires bucket for type gcs", code="config_missing_key")
    endpoint = definition.endpoint.rstrip("/") if definition.endpoint else None
    try:
        store = GCSStore(
            definition.bucket,
            config={"base_url": endpoint} if endpoint else None,
            client_options={"allow_http": True} if endpoint and endpoint.startswith("http://") else None,
        )
    except (oe.BaseError, ValueError) as e:
        raise _fail(f"gcs store for {definition.bucket}", e) from e
    return ObjectStoreClient(store, f"gs://{definition.bucket}", endpoint, "version")
