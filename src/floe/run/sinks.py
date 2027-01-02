"""The accepted sinks of an entity run, one class per format; each imports its format's library only when it needs it."""

import io
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import cached_property, partial
from itertools import count
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

import polars as pl
import polars.selectors as cs

from floe.checks.cast import cast_column
from floe.config.storage import CatalogsConfig, StorageDefinition, StoragesConfig
from floe.config.types import EntityConfig, max_level
from floe.errors import FloeRunError, FloeStorageError
from floe.extras import require
from floe.run.events import Emitter
from floe.run.file import Plan, Progress, output
from floe.run.incremental import Incremental
from floe.storage.inputs import InputFile, input_hash
from floe.storage.local import LocalClient
from floe.storage.s3 import S3Client
from floe.storage.types import StorageClient
from floe.write.outputs import AcceptedWrite, keyed_part, part_uris, write_accepted

if TYPE_CHECKING:
    from floe.iceberg.sink import IcebergTarget

KEY_WORKERS = 8  # existing parts read at once for the unique keys, as for the downloads (`PREFETCH_WINDOW`)


@dataclass(frozen=True)
class Prepared:
    plan: Plan
    progress: Progress
    configured: EntityConfig  # the write mode as configured: the sink still checks a refreshed merge's key
    source_uri: str
    client: StorageClient  # the source's
    target: "IcebergTarget | None"  # an Iceberg `sink.accepted`
    base: str  # `sink.accepted.path` resolved
    accepted: StorageDefinition | None
    accepted_client: StorageClient
    catalogs: CatalogsConfig | None
    unique_keys: list[list[str]]  # as configured
    runtime: dict[str, str]  # schema column -> source name


@dataclass(frozen=True)
class Written:
    """What one write put in the accepted sink."""

    files: AcceptedWrite
    table: dict[str, Any] | None = None  # the report's table fields
    root: str | None = None  # the location of that table, when it is not `sink.accepted.path`
    merge: dict[str, Any] | None = None  # the report's merge fields
    added: list[str] = field(default_factory=list[str])  # the columns `add_columns` added
    # another run already committed these inputs, so this write added nothing; in the report's order
    settled: list[InputFile] = field(default_factory=list[InputFile])
    archive: list[InputFile] = field(default_factory=list[InputFile])  # those of them to archive, read or not


class AcceptedSink(Protocol):
    run: Prepared

    @staticmethod
    def refuse(entity: EntityConfig) -> None:
        """Refuse, before anything is resolved, what the writer would otherwise skip silently."""

    @staticmethod
    def resolve(
        entity: EntityConfig, config_dir: Path, storages: StoragesConfig | None, catalogs: CatalogsConfig | None
    ) -> "IcebergTarget | None":
        """The accepted Iceberg table; None for a sink that owns the directory `sink.accepted.path`."""
        return None

    @property
    def name(self) -> str:
        """What the incremental state is bound to; stable across runs of one config, as it is resolved and normalised."""
        return self.run.base.rstrip("/")

    @cached_property
    def file_end(self) -> pl.DataFrame | None:
        """Ends each input file's frames, when a part holds one file's rows."""
        return None

    def register(self) -> dict[str, str]:
        """After the commit, on every run: the report fields of the table's registration in a catalog."""
        return {}

    def skip_committed(self, pending: list[InputFile], emit: Emitter) -> list[dict[str, Any]]:
        """Retry guard (append): the reports of the inputs a dead run already committed, before any is read."""
        ...

    def save_keys(self, directory: Path) -> None:
        """Append: write the unique-key columns of the existing rows to `directory` as Parquet; no file when it holds none."""
        ...

    def holds_rows(self) -> bool:
        """Overwrite: whether the output it would replace holds a row."""
        ...

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        """Write and commit `frames` (at least one), the rows of `pending`; `complete`, the inputs read in full, fills up as they are pulled."""
        ...


def empty_rows(plan: Plan) -> pl.DataFrame:
    """No rows, in the typed columns of a checked chunk."""
    return pl.DataFrame(schema=dict.fromkeys(plan.names, pl.String)).select(
        cast_column(n, c.column_type)[0] for n, c in zip(plan.names, plan.entity.schema_.columns, strict=True)
    )


def _refuse_aborting_append(entity: EntityConfig, sink: str) -> None:
    """An abort commits only the files before it, while the retry guard names or rebuilds the whole batch."""
    if entity.sink.write_mode == "append" and max_level(entity) == "abort":
        cause = "policy.severity=abort" if entity.policy.severity == "abort" else "a rule_severity of abort"
        raise FloeRunError(
            f"entity.name={entity.name} {cause} on {sink} append is not supported yet: the retry guard cannot cover it",
            code="run_not_supported",
        )


def _outputs(run: Prepared) -> list[str]:
    """The output column names."""
    return [run.plan.out_map.get(n, n) for n in run.plan.names]


def _marker(entity: EntityConfig, file: InputFile, acquired_at: str) -> str:
    """The name of the first accepted part of `file` under a claim taken at `acquired_at`, its commit marker.

    A takeover keeps the claim's `acquired_at`, so a retry derives the dead run's name; a fresh claim gives a new one.
    """
    return keyed_part(f"{input_hash(entity, [file])}:{acquired_at}", 0, "parquet")


@dataclass(frozen=True)
class ParquetSink(AcceptedSink):
    run: Prepared
    inc: Incremental

    @cached_property
    def file_end(self) -> pl.DataFrame | None:
        """A unique-key file-mode append part holds one file's rows."""
        plan, entity = self.run.plan, self.run.plan.entity
        keyed = (
            entity.sink.write_mode == "append" and entity.incremental_mode == "file" and self.run.progress.tracker.keys
        )
        return output(plan, empty_rows(plan)) if keyed else None

    @cached_property
    def _parts(self) -> list[str]:
        """The parts before this run writes, listed once for the guard and the unique keys."""
        return part_uris(self.run.accepted_client, self.run.base.rstrip("/"), "parquet")

    def skip_committed(self, pending: list[InputFile], emit: Emitter) -> list[dict[str, Any]]:
        """Unique keys in `file` mode only: a file's marker is published after its other parts, so a listed one means the whole file is there."""
        expired = self.inc.expired
        if self.file_end is None or not pending or not expired or self.inc.full_refresh:
            return []
        names = {u.rpartition("/")[2] for u in self._parts}
        done = [
            f
            for f in pending
            if (c := expired.get(f.source_uri))
            and (c.size, c.mtime) == (f.source_size, f.source_mtime)
            and _marker(self.run.plan.entity, f, c.acquired_at) in names
        ]
        return self.inc.settle(done, emit)

    def _scan(self, uri: str) -> pl.LazyFrame:
        """One existing part."""
        client = self.run.accepted_client
        # ponytail: GCS and ADLS download the whole part: the Polars reader would need their credentials passed on
        if isinstance(client, (LocalClient, S3Client)):  # `glob=False`: a path may hold a `*` or a `[`
            options = client.scan_options() if isinstance(client, S3Client) else None
            return pl.scan_parquet(uri.removeprefix("local://"), storage_options=options, glob=False)
        body = client.read(uri)
        return pl.scan_parquet(io.BytesIO(body.body if body else b""))

    def holds_rows(self) -> bool:
        try:
            return any(self._scan(uri).select(pl.len()).collect().item() for uri in self._parts)
        except (pl.exceptions.PolarsError, OSError) as err:
            raise FloeRunError(
                f"entity.name={self.run.plan.entity.name} cannot count the rows of the accepted output at {self.run.base}: {err}",
                code="run_invalid_input",
            ) from err

    def save_keys(self, directory: Path) -> None:
        plan = self.run.plan
        # the sink holds output names
        columns = sorted({plan.out_map.get(n, n) for k in self.run.progress.tracker.keys for n in k})

        def save(i: int, uri: str) -> None:
            try:
                # by_name: a column named like a pattern (`*`, `^...$`) is selected literally
                self._scan(uri).select(cs.by_name(columns)).sink_parquet(directory / f"{i}.parquet")
            except (pl.exceptions.PolarsError, OSError) as err:
                raise FloeRunError(
                    f"entity.name={plan.entity.name} cannot seed unique keys from {uri.removeprefix('local://')}: {err}",
                    code="run_invalid_input",
                ) from err

        with ThreadPoolExecutor(KEY_WORKERS, thread_name_prefix="floe-keys") as pool:
            # the first failure, in part order, cancels the reads that have not started
            list(pool.map(save, count(), self._parts))

    def _refuse_drift(self) -> None:
        """A column of another type would leave parts that cannot be read together."""
        plan = self.run.plan
        try:
            if not self._parts:
                return
            # ponytail: one part stands for all, and GCS and ADLS download it whole; compare each if mixed folders must be caught
            part = self._parts[0]
            have = self._scan(part).collect_schema()
        except (FloeStorageError, pl.exceptions.PolarsError, OSError):
            return  # a writer that may not list or read the output, or a part that a crash truncated, still appends
        for name, kind in output(plan, empty_rows(plan)).schema.items():
            if name in have and have[name] != kind:
                raise FloeRunError(
                    f"entity.name={plan.entity.name} parquet schema evolution failed: column {name} is {have[name]} in {part.removeprefix('local://')}, {kind} in the batch; run with --full-refresh to rebuild the output from the inputs",
                    code="run_schema_evolution",
                )

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        sink = self.run.plan.entity.sink
        if sink.write_mode == "append":
            self._refuse_drift()
        markers = None
        if self.file_end is not None:
            claimed = zip(pending, self.inc.acquired_at(pending), strict=True)
            markers = (_marker(self.run.plan.entity, f, at) for f, at in claimed)
        return Written(
            write_accepted(
                frames,
                self.run.accepted_client,
                self.run.base,
                sink.write_mode,
                sink.accepted.options,
                self.file_end,
                markers,
            )
        )


@dataclass(frozen=True)
class DeltaSink(AcceptedSink):
    run: Prepared
    inc: Incremental

    @staticmethod
    def refuse(entity: EntityConfig) -> None:
        who = f"entity.name={entity.name}"
        # a manifest run skips validation: name the missing extra before the import fails
        require("delta", "deltalake", f"{who} sink.accepted.format=delta")
        if entity.sink.write_mode not in ("overwrite", "append"):
            raise FloeRunError(
                f"{who} sink.write_mode={entity.sink.write_mode} is not supported with sink.accepted.format=delta yet",
                code="run_not_supported",
            )
        _refuse_aborting_append(entity, "a delta")

    @cached_property
    def _table(self) -> Any:
        """The table before this run writes (append), loaded once; None before the first write."""
        if self.run.plan.entity.sink.write_mode != "append":
            return None
        from floe.delta.sink import existing_table

        return existing_table(self.run.plan.entity, self.run.base, self.run.accepted)

    def skip_committed(self, pending: list[InputFile], emit: Emitter) -> list[dict[str, Any]]:
        if self._table is None:
            return []
        from floe.delta.guard import committed

        return self.inc.skip_committed(partial(committed, self._table), pending, emit)

    def save_keys(self, directory: Path) -> None:
        if self._table is not None:
            from floe.delta.unique import cache_table_keys

            keys = self.run.progress.tracker.keys
            cache_table_keys(self._table, keys, self.run.plan.out_map, directory / "table.parquet")

    def holds_rows(self) -> bool:
        from floe.delta.sink import holds_rows

        return holds_rows(self.run.plan.entity, self.run.base, self.run.accepted)

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        from floe.delta.sink import write_delta

        entity = self.run.plan.entity
        mode = entity.sink.write_mode
        files, table, raced = write_delta(
            entity,
            self.run.base,
            self.run.accepted,
            frames,
            _outputs(self.run),
            mode,
            self.run.plan.run_id,
            input_hash(entity, pending) if mode == "append" else None,
            self._table,
            self.inc.claimed_ms(pending),  # the version of the commit's `txn`
        )
        if not raced:
            return Written(files, table)
        # a rival committed this batch after the guard looked; settle every input, the unread too
        return Written(files, table, settled=sorted(pending, key=lambda f: f.source_uri), archive=pending)

    def register(self) -> dict[str, str]:
        from floe.delta.sink import register_unity

        return register_unity(self.run.plan.entity, self.run.catalogs, self.run.base, self.run.accepted)


@dataclass(frozen=True)
class IcebergSink(AcceptedSink):
    run: Prepared
    inc: Incremental

    @staticmethod
    def refuse(entity: EntityConfig) -> None:
        _refuse_aborting_append(entity, "an iceberg")

    @staticmethod
    def resolve(
        entity: EntityConfig, config_dir: Path, storages: StoragesConfig | None, catalogs: CatalogsConfig | None
    ) -> "IcebergTarget":
        # a manifest run skips validation: name the missing extra before the import fails
        require("iceberg", "pyiceberg", f"entity.name={entity.name} sink.accepted.format=iceberg")
        from floe.iceberg.sink import resolve_target

        return resolve_target(storages, catalogs, config_dir, entity)

    @property
    def _target(self) -> "IcebergTarget":
        assert self.run.target is not None  # `resolve` gave it
        return self.run.target

    @property
    def name(self) -> str:
        t = self._target
        return f"{t.catalog.name}:{t.namespace}.{t.table}"

    def skip_committed(self, pending: list[InputFile], emit: Emitter) -> list[dict[str, Any]]:
        table = self.run.plan.table
        if table is None:
            return []
        from floe.iceberg.write import find_committed

        return self.inc.skip_committed(partial(find_committed, table), pending, emit)

    def save_keys(self, directory: Path) -> None:
        plan = self.run.plan
        if plan.table is not None:
            from floe.iceberg.unique import cache_table_keys

            cache_table_keys(plan.table, self.run.progress.tracker.keys, plan.out_map, directory / "table.parquet")

    def holds_rows(self) -> bool:
        from floe.iceberg.sink import holds_rows

        return holds_rows(self._target)

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        from floe.iceberg.sink import write_iceberg

        plan, target = self.run.plan, self._target
        result, table, merge, added = write_iceberg(
            self.run.configured,
            target,
            frames,
            _outputs(self.run),
            plan.entity.sink.write_mode,
            plan.run_id,
            lambda: input_hash(plan.entity, complete),
            plan.table,
        )
        # conflict: the guard found this batch
        settled = complete if result.already_committed else []
        return Written(result.files, table, target.location if table else None, merge, added, settled)
