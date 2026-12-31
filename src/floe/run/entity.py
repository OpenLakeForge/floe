"""One entity run: inputs, per-file checks, split, outputs, `run.json`."""

import hashlib
import tempfile
import time
from collections.abc import Generator, Iterator
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from contextlib import closing, nullcontext
from dataclasses import dataclass, field, replace
from functools import partial
from itertools import chain
from pathlib import Path
from typing import Any

import polars as pl

from floe.checks.rows import (
    ERRORS,
    ROW_INDEX,
    Formatter,
)
from floe.checks.unique import (
    UniqueResult,
)
from floe.config.storage import CatalogsConfig, StoragesConfig
from floe.config.types import (
    EntityConfig,
    max_level,
)
from floe.errors import FloeRunError
from floe.report.entity import build_report
from floe.report.summary import entity_outcome
from floe.run.events import NO_EVENTS, Emitter
from floe.run.file import (
    Plan,
    output,
    run_file,
    sink_write,
    source_columns,
    timed,
    unspill,
)
from floe.run.incremental import Incremental, skipped_report
from floe.run.prepare import prepare, refuse_overlaps
from floe.run.sinks import AcceptedSink, Prepared, Written, empty_rows
from floe.run.sources import list_source
from floe.storage.archive import (
    archive_input_file,
    archive_relative,
    write_source_mtime_index,
)
from floe.storage.inputs import (
    InputFile,
    ResolvedInputs,
    input_hash,
)
from floe.storage.local import LocalClient
from floe.storage.partitioning import (
    advance,
    partition_date,
    partition_of,
    source_root,
)
from floe.storage.prefetch import localized_inputs
from floe.storage.types import Downloader
from floe.write.outputs import AcceptedWrite

ARCHIVE_WORKERS = 8  # files moved at once, one pool per entity, as for the downloads (`PREFETCH_WINDOW`)
# the entity's cumulative wall-clock phases (`timings_ms` in run.json); a phase that did not run is null.
# ponytail: no commit_ms: `write_iceberg` commits inside PyIceberg's append, so `accepted_write_ms` includes the commit.
PHASES = ("list_ms", "download_wait_ms", "read_validate_ms", "rejected_write_ms", "accepted_write_ms", "archive_ms")


def _pulled(frames: Iterator[pl.DataFrame], spent: dict[str, float]) -> Iterator[pl.DataFrame]:
    """`frames`, counting the time the sink waits for each chunk (reading and validating the next file) under `pulled`."""
    while True:
        with timed(spent, "pulled"):
            frame = next(frames, None)
        if frame is None:
            return
        yield frame


def _rejected_hash(spills: list[tuple[Path, str]], digest: str) -> str:
    """The input hash plus which rows were rejected and why: a retry of the same files can reject more rows (another
    writer committed a key in between), and that write must not be skipped. One spill in memory at a time."""
    hashed = hashlib.sha256(digest.encode())
    for path, uri in spills:
        rows = pl.read_ipc(path, columns=[ROW_INDEX, ERRORS])
        hashed.update(rows.with_columns(pl.lit(uri).alias("uri")).write_csv().encode())
    return hashed.hexdigest()


def _drain(frames: list[pl.DataFrame]) -> Iterator[pl.DataFrame]:
    """`frames`, each dropped once yielded: the sink holds the chunk it is on, not the first."""
    while frames:
        yield frames.pop(0)


@dataclass(frozen=True)
class EntityRun:
    report: dict[str, Any]
    aborted: bool


def _subdir(plan: Plan, file: InputFile) -> str:
    return file.source_uri.removeprefix(f"{plan.root}/").rpartition("/")[0] if plan.root else ""


def _write_mtime_index(plan: Plan, files: list[InputFile]) -> None:
    """A full refresh of a partitioned archive orders a day's batches by these (see `write_source_mtime_index`)."""
    if plan.archive is None or plan.entity.source.partitioning is None:
        return
    base, client = plan.archive
    name = plan.entity.name
    mtimes = {
        archive_relative(name, _subdir(plan, f), f, plan.run_id).removeprefix(f"{name}/"): f.source_mtime
        for f in files
        if f.source_mtime and not f.source_uri.startswith(f"{base}/")
    }
    write_source_mtime_index(client, base, name, plan.run_id, mtimes)


def _archive(plan: Plan, file: InputFile) -> str | None:
    """Move the source file to `<archive>/<entity>/<stem>__run-…__src-….<ext>`.

    With `source.partitioning`, its partition sub-path is kept: `<archive>/<entity>/yyyy/MM/dd/<batch>/<stem>__run-…`.
    """
    if plan.archive is None:
        return None
    base, client = plan.archive
    if file.source_uri.startswith(f"{base}/"):
        return None  # an archived input stays put
    # copy, then delete the source; the report shows a local target as a path
    uri = archive_input_file(
        client, plan.run_id, plan.entity.name, lambda rel: f"{base}/{rel}", file, _subdir(plan, file)
    )
    return uri.removeprefix("local://")


def _archive_all(plan: Plan, files: list[InputFile], ordered: bool) -> list[str | None]:
    """`_archive` for each file. `ordered` moves one at a time, so a failure leaves every later file in place."""
    assert plan.archive is not None
    # a full refresh of a local archive orders the files by the modification time of their copies
    if ordered or isinstance(plan.archive[1], LocalClient):
        return [_archive(plan, f) for f in files]
    with ThreadPoolExecutor(ARCHIVE_WORKERS, thread_name_prefix="floe-archive") as pool:
        moves = [pool.submit(_archive, plan, f) for f in files]
        try:
            wait(moves, return_when=FIRST_EXCEPTION)
        finally:
            pool.shutdown(cancel_futures=True)  # after a failure or an interrupt, no new move starts
    return [m.result() for m in moves]  # raises the first failure in file order; a cancelled move comes after it


def _report_names(r: UniqueResult, key: list[str], runtime: dict[str, str]) -> UniqueResult:
    """The report names the schema columns, in `columns` and in the sample values."""
    back = {runtime.get(c, c): c for c in key}
    samples = [replace(x, values={back.get(k, k): v for k, v in x.values.items()}) for x in r.samples]
    return replace(r, columns=key, samples=samples)


def _derived(
    entity: EntityConfig, source_uri: str, archive: str | None, files: list[InputFile]
) -> dict[str, list[pl.Expr]]:
    """Each input's date (and batch) column values, from its path."""
    p = entity.source.partitioning
    if p is None:
        return {}
    root, out = source_root(source_uri), dict[str, list[pl.Expr]]()
    for f in files:
        archived = archive and f.source_uri.startswith(f"{archive}/")  # a full refresh
        part = partition_of(p, entity.name, f"{archive}/{entity.name}" if archived else root, f.source_uri)
        out[f.source_uri] = [pl.lit(part.when).alias(p.date_column)]
        if p.batch_column:
            out[f.source_uri].append(pl.lit(part.batch, pl.String).alias(p.batch_column))
    return out


@dataclass
class _Batch:
    """The claimed inputs of a run, and what reading them fills in."""

    run: Prepared
    out: AcceptedSink
    pending: list[InputFile]
    files: list[dict[str, Any]]  # the reports, the skipped inputs' first
    skipped: int
    # a merge keeps a key's latest version, so the newest file is checked first; the first row of a file still wins.
    # Not under abort: a duplicate aborts there anyway, and newer files committed ahead of a pending older one would let it merge stale rows later
    latest_first: bool
    # the snapshot's fingerprint names only the files it holds in full, never an aborted batch
    complete: list[InputFile] = field(default_factory=list[InputFile])
    failure: Exception | None = None  # the error raised while a file was read
    aborted_empty: bool = False  # aborted with no accepted row: nothing is written


def _accepted_frames(batch: _Batch, inc: Incremental, emit: Emitter) -> Generator[pl.DataFrame]:
    """Files are read as the sink pulls; `files` and `complete` are final once it is exhausted."""
    plan, progress, out = batch.run.plan, batch.run.progress, batch.out
    entity, pending, files = plan.entity, batch.pending, batch.files
    client = batch.run.client
    downloader = client if isinstance(client, Downloader) else None  # a local client downloads nothing
    try:
        queue = pending[::-1] if batch.latest_first else pending
        # a remote input is read from a local copy: downloaded ahead, and closed before the temp dir goes
        with (
            tempfile.TemporaryDirectory(prefix="floe-") as temp_dir,
            closing(localized_inputs(queue, downloader, Path(temp_dir))) as inputs,
        ):
            if pending and entity.sink.write_mode == "append" and progress.tracker.keys:
                # each chunk joins its keys against this copy, so the target is read once per entity and memory
                # follows the chunk, not the history
                history = Path(temp_dir) / "unique-keys"
                history.mkdir()
                out.save_keys(history)
                if any(history.iterdir()):
                    progress.history = pl.scan_parquet(history / "*.parquet")
            for f in queue:
                emit("file_started", entity=entity.name, input=f.source_uri)
                timer = time.monotonic()
                with timed(progress.spent, "download_wait_ms"):
                    local = next(inputs)
                rejecting = progress.spent.get("rejected_write_ms", 0.0)
                parsing = time.monotonic()
                report, kept = run_file(plan, progress, f, local.local_path, Path(temp_dir))
                progress.spent["read_validate_ms"] = (
                    progress.spent.get("read_validate_ms", 0.0)
                    + time.monotonic()
                    - parsing
                    - (progress.spent.get("rejected_write_ms", 0.0) - rejecting)
                )
                if local.is_ephemeral:
                    local.local_path.unlink()
                emit(
                    "file_finished",
                    entity=entity.name,
                    input=f.source_uri,
                    status=report["status"],
                    rows=report["row_count"],
                    accepted=report["accepted_count"],
                    rejected=report["rejected_count"],
                    elapsed_ms=int((time.monotonic() - timer) * 1000),
                )
                files.append(report)
                yield from kept
                if report["status"] == "aborted":
                    break
                if out.file_end is not None:
                    yield out.file_end
                batch.complete.append(f)
            # a refresh that forced rows out and kept none would replace the table with an empty snapshot
            if (
                inc.full_refresh
                and batch.run.configured.sink.write_mode == "merge_scd1"
                and progress.forced
                and not any(r["accepted_count"] or r["status"] == "aborted" for r in files[batch.skipped :])
            ):
                raise FloeRunError(
                    f"entity.name={entity.name} full refresh forced out all {progress.forced} rows (merge key duplicates or nulls): the accepted table was not changed",
                    code="run_invalid_input",
                )
            inc.fence(pending)  # every input is read and nothing is committed yet
            # before the accepted commit; a retry that rejects the same rows of the same files skips it
            if progress.rejected_spills:
                assert plan.rejected_table is not None
                frames = (
                    output(plan, unspill(p)).with_columns(source_columns(plan, uri))
                    for p, uri in progress.rejected_spills
                )
                from floe.iceberg.sink import write_rejected_iceberg

                with sink_write(progress, "rejected", "rejected_write_ms"):
                    write_rejected_iceberg(
                        entity,
                        plan.rejected_table,
                        frames,
                        [plan.out_map.get(n, n) for n in plan.names],
                        emit.run_id,
                        _rejected_hash(progress.rejected_spills, input_hash(entity, batch.complete)),
                    )
    except Exception as err:
        # the sinks wrap what they read; this error reaches the caller as it is
        batch.failure = err
        raise


def _keep_output(batch: _Batch, emit: Emitter) -> bool:
    """Whether an overwrite with no accepted row leaves the output as it is: a row or file was rejected, and the output
    holds rows. The inputs then stay unarchived and unclaimed for a retry; the report and a `log` event say why."""
    rejected = [r for r in batch.files if r["status"] == "rejected"]
    if not rejected or not batch.out.holds_rows():
        return False
    name = batch.run.plan.entity.name
    why = f"entity.name={name} no row was accepted and the accepted output holds rows: it was not overwritten, and the inputs are left for a retry"
    for r in rejected:
        r["mismatch"]["warning"] = "; ".join(filter(None, [r["mismatch"].get("warning"), why]))
        r["validation"]["warnings"] += 1
    emit("log", log_level="warn", code="run_aborted", message=why, entity=name, input=None)
    batch.run.progress.to_archive.clear()
    return True


def _commit(batch: _Batch, inc: Incremental, emit: Emitter) -> Written:
    """Write and commit the accepted rows of the files, read as the sink pulls them."""
    plan, progress, entity = batch.run.plan, batch.run.progress, batch.run.plan.entity
    pending, files = batch.pending, batch.files
    empty = empty_rows(plan)
    stream = _accepted_frames(batch, inc, emit)
    try:
        # up to the first frame with rows; the empty ones before it (a file's end marker, or a file with every row rejected) go on to the sink
        peeked: list[pl.DataFrame] = []
        for frame in stream:
            peeked.append(frame)
            if frame.height:
                break
        # an aborted run that accepted no rows leaves the existing output as it is
        empty_run = not (peeked and peeked[-1].height)
        batch.aborted_empty = empty_run and any(r["status"] == "aborted" for r in files)
        if empty_run and not batch.aborted_empty and entity.sink.write_mode == "overwrite":
            batch.aborted_empty = _keep_output(batch, emit)
        inc.kept = batch.aborted_empty and entity.sink.write_mode == "overwrite"
        if pending and (peeked or entity.sink.write_mode == "overwrite") and not batch.aborted_empty:
            frames = chain(
                _drain(peeked) if peeked else [output(plan, empty)],  # nothing is written when every input was skipped
                _pulled(stream, progress.spent),
            )
            sink_started = time.monotonic()
            progress.sinks["accepted"] = "unknown"
            inc.writing = True
            written = batch.out.write(frames, pending, batch.complete)
            if written.added:
                emit("schema_evolution_applied", entity=entity.name, mode="add_columns", added_columns=written.added)
            if written.settled:
                done = {f.source_uri for f in written.settled}
                files[batch.skipped :] = [
                    skipped_report(f.source_uri, "already_committed") for f in written.settled
                ] + [r for r in files[batch.skipped :] if r["input_file"] not in done]
                queued = {f.source_uri for f in progress.to_archive}
                progress.to_archive += [f for f in written.archive if f.source_uri not in queued]
            # the sink's time between pulls: the writes, and the Iceberg commit after the last one
            progress.spent["accepted_write_ms"] = time.monotonic() - sink_started - progress.spent.pop("pulled", 0.0)
            progress.sinks["accepted"] = "committed"
            return written
        return Written(AcceptedWrite(0, [], 0, 0.0, 0))
    except Exception:
        if batch.failure is None:
            raise
        raise batch.failure from batch.failure.__cause__
    finally:
        stream.close()


def _finish(
    batch: _Batch,
    inc: Incremental,
    inputs: ResolvedInputs,
    written: Written,
    spec_version: str,
) -> EntityRun:
    """After the commit: register the table, archive the inputs and build the report."""
    run, files = batch.run, batch.files
    plan, progress, entity = run.plan, run.progress, run.plan.entity
    # not in `table`: its presence reports byte metrics as 0, not null, for a run that wrote nothing
    # after the commit and before the state is promoted: a failure here is retried, and the guard then finds the commit
    registered = batch.out.register()
    if batch.latest_first:  # the report lists the files in file order
        files[batch.skipped :] = files[batch.skipped :][::-1]
    files[batch.skipped :] = sorted(files[batch.skipped :], key=lambda r: r["input_file"] not in progress.prechecked)
    if not batch.aborted_empty:  # nothing was written, so a full refresh's release restores the claims it replaced
        inc.committed = files  # from here on a failure promotes the written files
    # archive only once the sink committed, so a failed commit leaves the inputs in the source
    meta = {m.source_uri: m for m in inputs.files}
    for r in files:  # the listed size and mtime, the values `input_hash` uses; null for an entry not listed
        m = meta.get(r["input_file"])
        r["input_size"], r["input_mtime"] = (m.source_size, m.source_mtime) if m else (None, None)
        if old := inc.reprocessed.get(r["input_file"]):  # the record this run replaces
            r["reprocessed"] = {"size": old.size, "mtime": old.mtime, "processed_at": old.processed_at}
    by_uri = {r["input_file"]: r for r in files}
    order = {f.source_uri: i for i, f in enumerate(inputs.files)}
    if aborted := {r["input_file"] for r in files if r["status"] == "aborted"}:
        # what a retry must read stays: the aborted file, and under `overwrite` every file, as the retry rebuilds the
        # output from them; a retried full refresh reads the archive too
        rebuilt = entity.sink.write_mode == "overwrite" and not inc.full_refresh
        progress.to_archive = [f for f in progress.to_archive if not rebuilt and f.source_uri not in aborted]
    _write_mtime_index(plan, progress.to_archive)
    # oldest first, so a partial archive leaves the newest batch pending, never only an older one
    to_archive = (
        sorted(progress.to_archive, key=lambda f: order[f.source_uri]) if batch.latest_first else progress.to_archive
    )
    if plan.archive and to_archive:
        # the next run loads what is left: an old file alone would be merged over newer rows, or replace a newer partition
        mode = run.configured.sink.write_mode  # as configured: a full refresh runs as an overwrite
        ordered = mode.startswith("merge") or (mode == "overwrite" and entity.source.partitioning is not None)
        with timed(progress.spent, "archive_ms"):
            for f, path in zip(to_archive, _archive_all(plan, to_archive, ordered), strict=True):
                by_uri[f.source_uri]["output"]["archived_path"] = path
    unique = [
        _report_names(r, key, run.runtime) for r, key in zip(progress.tracker.results(), run.unique_keys, strict=True)
    ]
    report = build_report(
        entity,
        spec_version,
        inputs,
        files,
        written.files,
        source_uri=run.source_uri,
        accepted_uri=run.base,
        rejected_uri=plan.rejected[0] if plan.rejected else None,
        unique=unique,
        table_root_uri=written.root,
        table=written.table,
        merge=written.merge,
        added_columns=written.added,
    )
    report["accepted_output"] |= registered
    report["timings_ms"] = {k: int(progress.spent[k] * 1000) if k in progress.spent else None for k in PHASES}
    return EntityRun(report, entity_outcome(report)[0] == "aborted")


def run_entity(
    entity: EntityConfig,
    config_dir: Path,
    spec_version: str,
    formatter: Formatter = "json",
    storages: StoragesConfig | None = None,
    emit: Emitter = NO_EVENTS,
    full_refresh: bool = False,
    catalogs: CatalogsConfig | None = None,
    listed: ResolvedInputs | None = None,
    sinks: dict[str, str] | None = None,
) -> EntityRun:
    """Run one entity on local or S3 storage, with Parquet or Iceberg sinks; `config_dir` is absolute and normalised."""
    inc = Incremental(entity, config_dir, emit.run_id, full_refresh, storages)
    try:
        run = _run_entity(
            entity,
            config_dir,
            spec_version,
            formatter,
            storages,
            emit,
            inc,
            catalogs,
            listed,
            sinks,
        )
    except BaseException:
        if inc.committed is None:
            inc.release()  # a failed entity leaves no claims behind
        else:  # the sink holds the rows, so a release would let a rerun write them again
            inc.finish(inc.committed)
        raise
    inc.finish(run.report["files"])
    return run


def _run_entity(
    entity: EntityConfig,
    config_dir: Path,
    spec_version: str,
    formatter: Formatter,
    storages: StoragesConfig | None,
    emit: Emitter,
    inc: Incremental,
    catalogs: CatalogsConfig | None,
    listed: ResolvedInputs | None,
    sinks: dict[str, str] | None,
) -> EntityRun:
    prepared, out = prepare(entity, config_dir, formatter, storages, catalogs, emit.run_id, inc, sinks)
    plan, progress = prepared.plan, prepared.progress
    entity = plan.entity
    source_uri, client = prepared.source_uri, prepared.client
    merging = prepared.configured.sink.write_mode in ("merge_scd1", "merge_scd2")

    def source() -> ResolvedInputs:
        # `listed`: the run's pre-check already listed the source
        return (
            listed
            if listed is not None
            else list_source(entity, config_dir, storages, source_uri, client, inc.full_refresh)
        )

    with timed(progress.spent, "list_ms") if listed is None else nullcontext():
        inputs = source()
    if inputs.warning:
        emit("log", log_level="warn", code=None, message=inputs.warning, entity=entity.name, input=None)
    if entity.source.partitioning and entity.incremental_mode == "file":
        dated = entity.source.partitioning, entity.name, source_root(source_uri)
        inc.advance = partial(advance, *dated)
        inc.dated = partial(partition_date, *dated)
    archive = plan.archive  # a full refresh lists it too
    plan = replace(plan, derived=_derived(entity, source_uri, archive and archive[0], inputs.files))
    prepared = replace(prepared, plan=plan)
    refuse_overlaps(prepared, inputs.files)  # before the claim, so a refusal leaves nothing to release
    if entity.incremental_mode == "file":
        inc.bind(out.name)
    pending, files = inc.claim(inputs.files, emit)
    if done := out.skip_committed(pending, emit):
        files += done
        skip = {r["input_file"] for r in done}
        # `archive` mode: the archive is the marker
        progress.to_archive += [f for f in pending if f.source_uri in skip]
        pending = [f for f in pending if f.source_uri not in skip]
    if pending:
        progress.sinks["input_hash"] = input_hash(entity, pending)  # `run.failure.json` names the claim
    batch = _Batch(prepared, out, pending, files, len(files), merging and max_level(entity) != "abort")
    written = _commit(batch, inc, emit)
    return _finish(batch, inc, inputs, written, spec_version)
