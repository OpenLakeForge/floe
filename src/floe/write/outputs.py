"""Accepted Parquet and rejected CSV writers; `base` is a `local://`, `s3://`, `abfss://` or `gs://` URI."""

import io
import math
import os
import re
import uuid
from collections.abc import Callable, Generator, Iterable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from typing import Self

import polars as pl

from floe.config.types import SinkOptions, WriteMode
from floe.errors import FloeError, FloeStorageError
from floe.storage.paths import split_uri
from floe.storage.types import StorageClient

DEFAULT_MAX_SIZE_PER_FILE = 256 * 1024 * 1024
MAX_REPORTED_PARTS = 50
_MIB = 1024 * 1024
_PART = re.compile(r"part-.+")


@contextmanager
def _os_errors() -> Generator[None]:
    """An `OSError` while writing becomes a bare `FloeError`, which logs with code `error`."""
    try:
        yield
    except (
        OSError,
        FloeStorageError,
    ) as e:  # the storage client wraps the OSError
        os = e if isinstance(e, OSError) else e.__cause__
        if not isinstance(os, OSError):
            raise
        raise FloeError(
            f"{os.strerror} (os error {os.errno})" if os.errno is not None else str(os), code="storage_error"
        ) from os


@dataclass(frozen=True)
class AcceptedWrite:
    """The accepted write output; the byte metrics are recorded, not compared (G5)."""

    files_written: int
    part_files: list[str]
    total_bytes_written: int
    avg_file_size_mb: float | None
    small_files_count: int

    @classmethod
    def of(cls, names: list[str], sizes: list[int], small_below: int) -> Self:
        """The metrics of the written files; `small_below` is the size in bytes under which one counts as small."""
        total = sum(sizes)
        return cls(
            len(sizes),
            names[:MAX_REPORTED_PARTS],
            total,
            total / len(sizes) / _MIB if sizes else None,
            sum(s < small_below for s in sizes),
        )


def part_uris(client: StorageClient, base: str, ext: str) -> list[str]:
    """The `part-*.<ext>` files directly under `base`, sorted."""
    key = split_uri(base)[1] if base.startswith(("s3://", "abfss://", "gs://")) else None
    prefix = base.removeprefix("local://") if key is None else key and f"{key}/"  # a bucket root lists every key
    uris = (r.uri for r in client.list(prefix))
    if key is None and os.sep == "\\":
        base = base.replace("\\", "/")
        uris = (uri.replace("\\", "/") for uri in uris)
    return sorted(
        u
        for u in uris
        if u.rpartition("/")[0] == base
        and u.endswith(f".{ext}")
        and _PART.fullmatch(u.rpartition("/")[2].removesuffix(f".{ext}"))
    )


def keyed_part(key: str, index: int, ext: str) -> str:
    """The name of a keyed part: the same `key` and index always give the same name."""
    return f"part-{uuid.uuid5(uuid.NAMESPACE_URL, f'{key}:{index}')}.{ext}"


@contextmanager
def _parts(
    client: StorageClient, base: str, mode: WriteMode, ext: str, key: str | None = None
) -> Generator[Callable[[bytes, str | None], str]]:
    """Yield `put(body, name) -> name`; a None `name` is chosen below. Every part is staged as `_staging-<id>-<name>`
    (invisible to `part_uris`).

    Only when all were written are they copied over `<name>`, last to first so a visible first part means every
    part is visible, and the staged copies deleted.
    Overwrite names the parts `part-NNNNN` and deletes the old parts that no new part replaced, so a
    failed write leaves them untouched. Other modes name them `part-<uuid>` and keep the old parts;
    staging keeps a killed run from leaving visible parts for a retry to duplicate (parts are
    written while the input is still read). A failed write deletes the staged parts it wrote.
    With a `key`, a non-overwrite part is named `part-<uuid5(key:index)>` so a retry replaces the same parts.
    """
    overwrite = mode == "overwrite"
    stage = f"_staging-{uuid.uuid4()}-"
    names: list[str] = []

    def put(body: bytes, name: str | None) -> str:
        name = name or (
            f"part-{len(names):05}.{ext}"
            if overwrite
            else keyed_part(key, len(names), ext)
            if key
            else f"part-{uuid.uuid4()}.{ext}"
        )
        names.append(name)  # before the write: a partial file needs cleanup too
        client.write(f"{base}/{stage}{name}", body)
        return name

    try:
        yield put
    except BaseException:
        for name in names:
            with suppress(FloeError, OSError):  # best effort: the original error wins
                client.delete(f"{base}/{stage}{name}")
        raise
    old = part_uris(client, base, ext) if overwrite else []
    for name in reversed(names):
        client.copy(f"{base}/{stage}{name}", f"{base}/{name}")
    # All parts are direct children. Windows may spell the same parent with different separators.
    replacements = set(names)
    for uri in old:
        if uri.rpartition("/")[2] not in replacements:
            client.delete(uri)
    for name in names:
        client.delete(f"{base}/{stage}{name}")


def _part_frames(
    frames: Iterable[pl.DataFrame], max_size: int, file_end: pl.DataFrame | None = None
) -> Iterator[tuple[pl.DataFrame, bool]]:
    """`frames` regrouped into parts of about `max_size` bytes in memory, each with whether it is its input file's
    first; at most one part and a frame are pooled.

    `file_end` (an empty frame, matched by identity) ends an input file: the pool is flushed there, so no part spans
    two files, and a file that left no part gets `file_end` itself as its one empty part.
    """
    pool: list[pl.DataFrame] = []
    size = height = 0
    fresh = True  # no part yielded since the last `file_end`
    for df in frames:
        if df is file_end:
            if pool or fresh:
                yield (pl.concat(pool) if pool else df), fresh
            pool, size, height, fresh = [], 0, 0, True
            continue
        pool.append(df)
        size += df.estimated_size()
        height += df.height
        rows = max(1, max_size // max(1, math.ceil(size / height))) if height else 1
        if height >= rows:
            whole = pl.concat(pool)
            full = height - height % rows
            yield from ((whole.slice(i, rows), fresh and not i) for i in range(0, full, rows))
            fresh = fresh and not full
            rest = whole.slice(full)
            pool = [rest] if rest.height else []
            size, height = rest.estimated_size(), rest.height
    if pool:  # also the one empty part of a run that accepted no row
        yield pl.concat(pool), fresh


def write_accepted(
    frames: Iterable[pl.DataFrame],
    client: StorageClient,
    base: str,
    mode: WriteMode = "overwrite",
    options: SinkOptions | None = None,
    file_end: pl.DataFrame | None = None,
    markers: Iterator[str] | None = None,
) -> AcceptedWrite:
    """Write `frames` (at least one) as `part-*.parquet` files under `base`, each holding about `max_size_per_file`.

    With a `file_end`, each input file's frames end with it and no part spans two files.
    `markers` name the first part of each input file in turn.
    """
    base = base.rstrip("/")
    max_size = (options and options.max_size_per_file) or DEFAULT_MAX_SIZE_PER_FILE
    kwargs: dict[str, str | int] = {}
    if options and options.compression:
        kwargs["compression"] = options.compression
    if options and options.row_group_size:
        kwargs["row_group_size"] = options.row_group_size
    files: list[str] = []
    sizes: list[int] = []
    with _os_errors(), _parts(client, base, mode, "parquet") as put:
        for chunk, first in _part_frames(frames, max_size, file_end):
            # ponytail: a part is held in memory (≤ max_size_per_file) before the put; stream multipart uploads if that is too much
            body = io.BytesIO()
            chunk.write_parquet(body, **kwargs)  # pyright: ignore[reportArgumentType]  # ponytail: kwargs loses the compression Literal; validated by the config
            files.append(put(body.getvalue(), next(markers) if first and markers else None))
            sizes.append(body.tell())
    return AcceptedWrite.of(files, sizes, max(1, max_size // 2))


def write_rejected(df: pl.DataFrame, client: StorageClient, base: str, key: str) -> str:
    """Add the rejected frame from `split_rows` as one CSV part under `base`; returns its URI.

    The part is named from the `key` (the run's input hash and the file), so a retry rewrites the same part.
    """
    uri = f"{base.rstrip('/')}/part-{uuid.uuid5(uuid.NAMESPACE_URL, key)}.csv"
    with _os_errors():
        client.write(uri, df.write_csv().encode())
    return uri


def write_rejected_parquet(frames: Iterable[pl.DataFrame], client: StorageClient, base: str, key: str) -> list[str]:
    """Add the rejected `frames` (at least one) as bounded `part-*.parquet` files; returns the first `MAX_REPORTED_PARTS` URIs.

    Staged and published like the accepted parts; the `key` names the parts so a retry rewrites it.
    """
    base = base.rstrip("/")
    names: list[str] = []
    with _os_errors(), _parts(client, base, "append", "parquet", key) as put:
        for chunk, _ in _part_frames(frames, DEFAULT_MAX_SIZE_PER_FILE):
            body = io.BytesIO()
            chunk.write_parquet(body)
            names.append(put(body.getvalue(), None))
    return [f"{base}/{n}" for n in names[:MAX_REPORTED_PARTS]]
