"""`floe maintain`: Iceberg table maintenance for the entities' accepted sinks (Python only)."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# ^ pyarrow ships no type stubs

import time
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from floe.config.project import RootConfig
from floe.config.storage import StorageDefinition
from floe.config.validate import validate_config
from floe.errors import FloeConfigError, FloeRunError
from floe.extras import require
from floe.run import select_entities
from floe.storage.paths import normalize_local_path, parse_s3_uri, split_uri
from floe.storage.resolve import storage_client
from floe.storage.s3 import S3Client

if TYPE_CHECKING:
    from pyiceberg.table import Table

# the retention floor (the retry guard's window): the retry guard reads snapshot summaries this recent
FLOOR_DAYS, FLOOR_SNAPSHOTS = 7, 10
# an orphan younger than the delay may be a file an in-flight `floe run` has not committed yet
ORPHAN_DELAY_DAYS, ORPHAN_FLOOR_DAYS = 3, 1
DAY = 86_400


def expire_snapshots(table: "Table", older_than_days: int, retain_last: int, dry_run: bool) -> tuple[int, int]:
    """Expire snapshots older than the window and outside the newest `retain_last`; returns (expired, kept).

    Metadata only: no file is deleted. Branch and tag heads are never expired.
    """
    from floe.iceberg.catalog import run_error

    cutoff = (time.time() - older_than_days * DAY) * 1000
    newest = sorted(table.metadata.snapshots, key=lambda s: s.timestamp_ms, reverse=True)
    protected = {ref.snapshot_id for ref in table.metadata.refs.values()}
    expired = [
        s.snapshot_id for s in newest[retain_last:] if s.timestamp_ms < cutoff and s.snapshot_id not in protected
    ]
    if expired and not dry_run:
        with run_error("iceberg snapshot expiry failed"):
            table.maintenance.expire_snapshots().by_ids(expired).commit()
    return len(expired), len(newest) - len(expired)


def _key(uri: str) -> str:
    """`s3://b/k` -> `b/k`; `file:///p` and `/p` -> `/p`: metadata and listings spell paths differently."""
    parts = urlsplit(uri)
    return parts.netloc + parts.path


def _list(location: str, storage: StorageDefinition | None) -> list[tuple[str, float | None, int]]:
    """(uri, mtime, size) of every object under the table location."""
    scheme, _, _ = location.partition("://")
    if scheme in ("s3", "gs", "abfss"):
        kind = {"s3": "s3", "gs": "gcs", "abfss": "adls"}[scheme]
        if scheme != "s3" and not (storage and storage.type == kind):  # the local fallback would list nothing
            raise FloeRunError(f"table location {location} needs a storage of type {kind}", code="run_invalid_setup")
        if scheme == "s3":
            bucket, key = parse_s3_uri(location)
            s3 = storage if storage and storage.type == "s3" else None
            client = S3Client(bucket, s3 and s3.region, s3 and s3.endpoint, s3 and s3.path_style_access)
        else:
            root, key = split_uri(location)
            assert storage is not None  # checked above
            own = storage.bucket if kind == "gcs" else f"{storage.container}@{storage.account}.dfs.core.windows.net"
            if root != own:  # listing another bucket or container would report every file there as an orphan
                raise FloeRunError(
                    f"table location {location} is outside storage {storage.name} ({own})", code="run_invalid_setup"
                )
            client = storage_client(storage)
        return [
            (r.uri, datetime.fromisoformat(r.last_modified).timestamp() if r.last_modified else None, r.size or 0)
            for r in client.list(f"{key.strip('/')}/" if key.strip("/") else "")  # a bucket root lists every key
        ]
    # ponytail: LocalClient.list is flat and has no mtime, so a local warehouse is walked here
    files = (p for p in Path(_key(location)).rglob("*") if p.is_file())
    return [(f"file://{p}", (st := p.stat()).st_mtime, st.st_size) for p in files]


def _reachable(table: "Table") -> set[str]:
    """Every file the table's retained metadata references."""
    from floe.iceberg.catalog import run_error

    m, inspect = table.metadata, table.inspect
    paths = [
        table.metadata_location,
        *(e.metadata_file for e in m.metadata_log),
        *(s.manifest_list for s in m.snapshots),
    ]
    paths += [s.statistics_path for s in m.statistics] + [s.statistics_path for s in m.partition_statistics]
    with run_error("iceberg metadata scan failed"):
        paths += inspect.all_manifests()["path"].to_pylist() + inspect.all_files()["file_path"].to_pylist()
    return {_key(p) for p in paths}


def remove_orphans(
    table: "Table", storage: StorageDefinition | None, delay_days: int, dry_run: bool
) -> list[tuple[str, int]]:
    """Delete the objects under the table location that no retained metadata references and older than the delay."""
    from floe.iceberg.catalog import run_error

    listed = _list(table.location(), storage)
    if _key(table.metadata_location) not in {_key(uri) for uri, _, _ in listed}:
        # a listing that misses the current metadata would make every file look orphaned
        raise FloeRunError(
            f"orphan scan of {table.location()} did not list the current metadata {table.metadata_location}; nothing was deleted",
            code="run_aborted",
        )
    keep, cutoff = _reachable(table), time.time() - delay_days * DAY
    orphans = [
        (uri, size) for uri, mtime, size in listed if _key(uri) not in keep and mtime is not None and mtime < cutoff
    ]
    if not dry_run:
        with run_error("iceberg orphan file delete failed"):
            for uri, _ in orphans:
                table.io.delete(uri)
    return orphans


def check_floors(older_than_days: int, retain_last: int, orphan_delay_days: int) -> None:
    """Fail closed on a retention or orphan delay request below the floor."""
    if older_than_days < FLOOR_DAYS or retain_last < FLOOR_SNAPSHOTS:
        raise FloeConfigError(
            f"snapshot expiry below the retention floor: --older-than-days must be at least {FLOOR_DAYS} "
            f"and --retain-last at least {FLOOR_SNAPSHOTS} (got {older_than_days} and {retain_last})",
            code="config_invalid_value",
        )
    if orphan_delay_days < ORPHAN_FLOOR_DAYS:
        raise FloeConfigError(
            f"orphan delay below the floor: --orphan-delay-days must be at least {ORPHAN_FLOOR_DAYS} (got {orphan_delay_days})",
            code="config_invalid_value",
        )


def maintain_table(
    table: "Table",
    *,
    storage: StorageDefinition | None = None,
    older_than_days: int = FLOOR_DAYS,
    retain_last: int = FLOOR_SNAPSHOTS,
    orphan_delay_days: int = ORPHAN_DELAY_DAYS,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Expire snapshots, then remove orphan files, of one opened Iceberg table; below the floors it fails closed.

    `storage` describes the store of a table located on S3, GCS or ADLS (a local table needs none).

    The table location must hold only this table's files: the orphan sweep deletes every object under it that
    the table's retained metadata does not reference.
    """
    check_floors(older_than_days, retain_last, orphan_delay_days)
    from floe.iceberg.catalog import run_error

    # the caller may hold a stale handle: files a newer commit added would look orphaned (committed data)
    with run_error("iceberg table refresh failed"):
        table.refresh()
    expired, kept = expire_snapshots(table, older_than_days, retain_last, dry_run)
    with run_error("iceberg table refresh failed"):
        table.refresh()  # a writer may have committed since the expiry
    orphans = remove_orphans(table, storage, orphan_delay_days, dry_run)
    return {
        "table": ".".join(table.name()),
        "expired_snapshots": expired,
        "kept_snapshots": kept,
        "orphan_files": [uri for uri, _ in orphans],
        "orphan_bytes": sum(size for _, size in orphans),
    }


def maintain(
    path: Path,
    root: RootConfig,
    entities: Sequence[str],
    older_than_days: int,
    retain_last: int,
    orphan_delay_days: int,
    dry_run: bool,
    compact_tables: bool,
    experimental: bool,
) -> list[dict[str, Any]]:
    """Compact (experimental, opt-in), expire snapshots, then remove orphan files, of every selected entity's Iceberg table.

    A request below the retention floor or the orphan delay floor fails closed.
    """
    if compact_tables and not experimental:
        raise FloeConfigError(
            "--compact is experimental: pass --experimental to run it",
            code="config_invalid_value",
        )
    if compact_tables and dry_run:
        raise FloeConfigError(
            "--compact has no dry run: drop --dry-run or --compact",
            code="config_conflict",
        )
    check_floors(older_than_days, retain_last, orphan_delay_days)
    if compact_tables:
        require("merge", "duckdb", "--compact")
    validate_config(root)
    config_dir = normalize_local_path(path.resolve().parent)
    results: list[dict[str, Any]] = []
    for entity in select_entities(root, entities):
        if entity.sink.accepted.format != "iceberg":
            continue
        require(
            "iceberg",
            "pyiceberg",
            f"entity.name={entity.name} sink.accepted.format=iceberg",
        )
        from floe.iceberg.catalog import open_duckdb
        from floe.iceberg.sink import existing_table, resolve_target

        target = resolve_target(root.storages, root.catalogs, config_dir, entity)
        table = existing_table(target)
        compacted = None
        if table and compact_tables:
            from floe.iceberg.compact import (
                compact,  # lazy: DuckDB is the optional merge extra
            )

            with open_duckdb(target.catalog, target.storage) as con:
                compacted = compact(table, con)
        done = (
            maintain_table(
                table,
                storage=target.storage,
                older_than_days=older_than_days,
                retain_last=retain_last,
                orphan_delay_days=orphan_delay_days,
                dry_run=dry_run,
            )
            if table
            else {"expired_snapshots": 0, "kept_snapshots": 0, "orphan_files": [], "orphan_bytes": 0}
        )
        results.append(
            {
                "entity": entity.name,
                "table": f"{target.namespace}.{target.table}",
                "compaction": compacted,
                **{k: v for k, v in done.items() if k != "table"},
            }
        )
    return results
