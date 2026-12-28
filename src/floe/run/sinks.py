"""The accepted sinks of an entity run, one class per format; each imports its format's library only when it needs it."""

import io
from collections.abc import Iterator
from dataclasses import dataclass, field
from functools import cached_property, partial
from pathlib import Path
from typing import Any, Protocol

import polars as pl

from floe.config.types import EntityConfig
from floe.errors import FloeRunError
from floe.run.events import Emitter
from floe.run.incremental import Incremental
from floe.run.prepare import Prepared
from floe.storage.inputs import InputFile, input_hash
from floe.write.outputs import AcceptedWrite, keyed_part, part_uris, write_accepted


@dataclass(frozen=True)
class Written:
    """What one write put in the accepted sink."""

    files: AcceptedWrite
    table: dict[str, Any] | None = None  # the report's table fields
    merge: dict[str, Any] | None = None  # the report's merge fields
    added: list[str] = field(default_factory=list[str])  # the columns `add_columns` added
    # another run already committed these inputs, so this write added nothing; in the report's order
    settled: list[InputFile] = field(default_factory=list[InputFile])
    archive: list[InputFile] = field(default_factory=list[InputFile])  # those of them to archive, read or not


class AcceptedSink(Protocol):
    def skip_committed(self, pending: list[InputFile], emit: Emitter) -> list[dict[str, Any]]:
        """Retry guard (append): the reports of the inputs a dead run already committed, before any is read."""
        ...

    def save_keys(self, directory: Path) -> None:
        """Append: write the unique-key columns of the existing rows to `directory` as Parquet; no file when it holds none."""
        ...

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        """Write and commit `frames` (at least one), the rows of `pending`; `complete`, the inputs read in full, fills up as they are pulled."""
        ...


def _outputs(run: Prepared) -> list[str]:
    """The output column names."""
    return [run.plan.out_map.get(n, n) for n in run.plan.names]


def _marker(entity: EntityConfig, file: InputFile, acquired_at: str) -> str:
    """The name of the first accepted part of `file` under a claim taken at `acquired_at`, its commit marker.

    A takeover keeps the claim's `acquired_at`, so a retry derives the dead run's name; a fresh claim gives a new one.
    """
    return keyed_part(f"{input_hash(entity, [file])}:{acquired_at}", 0, "parquet")


@dataclass(frozen=True)
class ParquetSink:
    run: Prepared
    inc: Incremental
    file_end: pl.DataFrame | None  # ends each input file's frames, when a part holds one file's rows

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

    def save_keys(self, directory: Path) -> None:
        plan = self.run.plan
        # the sink holds output names
        columns = sorted({plan.out_map.get(n, n) for k in self.run.progress.tracker.keys for n in k})
        for i, uri in enumerate(self._parts):
            part = uri.removeprefix("local://")
            try:  # only the key columns are read
                body = self.run.accepted_client.read(uri)
                keys = pl.read_parquet(io.BytesIO(body.body if body else b""), columns=columns)
            except pl.exceptions.PolarsError as err:
                raise FloeRunError(
                    f"entity.name={plan.entity.name} cannot seed unique keys from {part}: {err}",
                    code="run_invalid_input",
                ) from err
            keys.write_parquet(directory / f"{i}.parquet")

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        sink = self.run.plan.entity.sink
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
class DeltaSink:
    run: Prepared
    inc: Incremental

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


@dataclass(frozen=True)
class IcebergSink:
    run: Prepared
    inc: Incremental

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

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        from floe.iceberg.sink import write_iceberg

        plan, target = self.run.plan, self.run.target
        assert target is not None  # an Iceberg `sink.accepted`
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
        return Written(result.files, table, merge, added, complete if result.already_committed else [])
