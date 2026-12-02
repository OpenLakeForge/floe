"""Local storage client, ported from `io/storage/providers/local.rs` (`LocalClient`)."""

import hashlib
import os
import shutil
import tempfile
import time
from collections.abc import Generator
from contextlib import contextmanager, suppress
from pathlib import Path

from floe.errors import FloeStorageError
from floe.storage.paths import normalize_local_path
from floe.storage.types import ObjectRef, StoredObject

_LOCK_STALE_TTL_S = 5 * 60
_LOCK_TIMEOUT_S = 10


def _path(uri: str) -> Path:
    return Path(uri.removeprefix("local://"))


def _version(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _lock_is_stale(lock: Path) -> bool:
    try:
        acquired_ms = int(lock.read_text().split(":")[0].strip())
        age = time.time() - acquired_ms / 1000
    except (ValueError, OSError):
        try:
            age = time.time() - lock.stat().st_mtime
        except OSError:
            return False
    return age > _LOCK_STALE_TTL_S


def _break_stale_lock(lock: Path) -> bool:
    """Single-winner break: a hard link to a per-inode claim name succeeds once."""
    try:
        ino = lock.stat().st_ino
        claim = Path(f"{lock}.{ino}.742.claim")
        os.link(lock, claim)
    except OSError:  # lock vanished, or another waiter already holds the claim
        return False
    try:
        # the lock may have been released and retaken between the check and the link
        if claim.stat().st_ino == ino and _lock_is_stale(claim):
            lock.unlink(missing_ok=True)
            return True
        return False
    finally:
        # ponytail: a crash before this unlink leaves the claim; the lock then times out
        claim.unlink(missing_ok=True)


@contextmanager
def _file_lock(base: Path) -> Generator[None]:
    lock = Path(f"{base}.lock")
    deadline = time.monotonic() + _LOCK_TIMEOUT_S
    while True:
        try:
            fd = os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        except FileExistsError:
            if _lock_is_stale(lock) and _break_stale_lock(lock):
                continue
            if time.monotonic() >= deadline:
                raise FloeStorageError(
                    f"timed out acquiring local state lock {lock}",
                    code="storage_conflict",
                ) from None
            time.sleep(0.01)
            continue
        with os.fdopen(fd, "w") as f:
            f.write(f"{time.time_ns() // 1_000_000}:{os.getpid()}")
        break
    try:
        yield
    finally:
        lock.unlink(missing_ok=True)


class LocalClient:
    endpoint: None = None  # no endpoint: one local store, and nothing to download

    def resolve_uri(self, path: str) -> str:
        return f"local://{normalize_local_path(Path.cwd() / path)}"

    def list(self, prefix: str, start_after: str = "") -> list[ObjectRef]:
        p = Path(prefix)
        if p.is_file():
            return [ObjectRef(self.resolve_uri(prefix), prefix, None, None)]
        if not p.exists():
            return []
        keys = [str(c) for c in p.iterdir() if c.is_file() and str(c) > start_after]
        return sorted(
            (ObjectRef(self.resolve_uri(k), k, None, None) for k in keys),
            key=lambda r: r.uri,
        )

    def copy(self, src_uri: str, dst_uri: str) -> None:
        src, dst = _path(src_uri), _path(dst_uri)
        tmp: str | None = None
        try:
            dst.parent.mkdir(parents=True, exist_ok=True)
            mode = src.stat().st_mode & 0o777
            # renamed over the target once complete: a crash never leaves it half written, and the rename never
            # writes through a symlink or shared inode; a short name (the target's may be near the 255-byte limit)
            # that matches no `part-*` listing
            fd, tmp = tempfile.mkstemp(prefix=".floe-copy-", suffix=".tmp", dir=dst.parent)  # fmt: skip
            with os.fdopen(fd, "wb") as fout, src.open("rb") as fin:
                os.fchmod(fout.fileno(), mode)  # #779: mkstemp creates it 0600
                shutil.copyfileobj(fin, fout)
            os.replace(tmp, dst)
        except OSError as e:
            if tmp is not None:
                with suppress(
                    OSError
                ):  # best effort: the copy's error is the one to report
                    Path(tmp).unlink(missing_ok=True)
            raise FloeStorageError(
                f"local copy failed from {src} to {dst}: {e}", code="storage_error"
            ) from e

    def source_mtime(self, uri: str) -> str | None:
        return None

    def write(self, uri: str, body: bytes) -> None:
        path = _path(uri)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
        except OSError as e:
            raise FloeStorageError(
                f"local write failed for {path}: {e}", code="storage_error"
            ) from e

    def delete(self, uri: str) -> None:
        path = _path(uri)
        try:
            path.unlink(missing_ok=True)
        except OSError as e:
            raise FloeStorageError(
                f"local delete failed for {path}: {e}", code="storage_error"
            ) from e

    def read(self, uri: str) -> StoredObject | None:
        path = _path(uri)
        try:
            if not path.exists():
                return None
            with _file_lock(path):
                if not path.exists():
                    return None
                return StoredObject(path.read_bytes(), _version(path))
        except OSError as e:
            raise FloeStorageError(
                f"local read failed for {path}: {e}", code="storage_error"
            ) from e

    def write_conditional(
        self, uri: str, expected_version: str | None, body: bytes
    ) -> str | None:
        path = _path(uri)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with _file_lock(path):
                current = _version(path) if path.exists() else None
                if current != expected_version:
                    return None
                tmp = path.with_name(f"{path.name}.{os.getpid()}.742.tmp")
                try:
                    with tmp.open("wb") as f:
                        if current is not None:
                            shutil.copymode(path, tmp)
                        f.write(body)
                        f.flush()
                        os.fsync(f.fileno())
                    os.replace(tmp, path)
                finally:
                    tmp.unlink(missing_ok=True)
                return _version(path)
        except OSError as e:
            raise FloeStorageError(
                f"local write failed for {path}: {e}", code="storage_error"
            ) from e
