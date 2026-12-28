"""The accepted sinks of an entity run, one class per format; each imports its format's library only when it writes."""

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any, Protocol

import polars as pl

from floe.run.incremental import Incremental
from floe.run.prepare import Prepared
from floe.storage.inputs import InputFile, input_hash
from floe.write.outputs import AcceptedWrite, write_accepted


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
    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        """Write and commit `frames` (at least one), the rows of `pending`; `complete`, the inputs read in full, fills up as they are pulled."""
        ...


def _outputs(run: Prepared) -> list[str]:
    """The output column names."""
    return [run.plan.out_map.get(n, n) for n in run.plan.names]


@dataclass(frozen=True)
class ParquetSink:
    run: Prepared
    inc: Incremental
    file_end: pl.DataFrame | None  # ends each input file's frames, when a part holds one file's rows

    def write(self, frames: Iterator[pl.DataFrame], pending: list[InputFile], complete: list[InputFile]) -> Written:
        sink = self.run.plan.entity.sink
        markers = None if self.file_end is None else iter(self.inc.markers(pending))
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
    guarded: Any  # the table the retry guard read (append), None before the first write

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
            self.guarded,
            self.inc.claimed_ms(pending),
        )
        if not raced:
            return Written(files, table)
        # a rival committed this batch after the guard looked; settle every input, the unread too
        return Written(files, table, settled=sorted(pending, key=lambda f: f.source_uri), archive=pending)


@dataclass(frozen=True)
class IcebergSink:
    run: Prepared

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
