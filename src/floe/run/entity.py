"""One entity run: inputs, per-file checks, split, outputs, `run.json`."""

import hashlib
import io
import tempfile
import time
from collections.abc import Generator, Iterator
from contextlib import closing, nullcontext
from dataclasses import dataclass, replace
from functools import partial
from itertools import chain
from pathlib import Path
from typing import Any

import polars as pl

from floe.checks.cast import cast_column
from floe.checks.normalize import (
    normalize_name,
    output_column_mapping,
    resolve_strategy,
    source_names,
)
from floe.checks.rows import (
    ERRORS,
    ROW_INDEX,
    Formatter,
)
from floe.checks.unique import (
    UniqueResult,
    UniqueTracker,
    resolve_unique_keys,
)
from floe.config.storage import CatalogsConfig, StoragesConfig
from floe.config.types import (
    EntityConfig,
    max_level,
    rule_level,
    with_partition_columns,
)
from floe.errors import FloeConfigError, FloeRunError
from floe.extras import require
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
from floe.run.sources import archive_location, list_source, resolve_source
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
from floe.storage.partitioning import (
    advance,
    partition_date,
    partition_of,
    source_root,
)
from floe.storage.prefetch import localized_inputs
from floe.storage.resolve import resolve_path, storage_client
from floe.storage.types import Downloader, StorageClient
from floe.write.outputs import (
    AcceptedWrite,
    part_uris,
    write_accepted,
)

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


def _real(uri: str) -> str:
    """A local path through a symlink is judged by where it lands."""
    return Path(uri.removeprefix("local://")).resolve().as_posix() if uri.startswith("local://") else uri


def _refuse_overlap(who: str, sink: str, inputs: list[InputFile], what: str = "sink.accepted.path") -> None:
    """An input under a Parquet sink (accepted, or a Parquet rejected sink) would be deleted or re-read as one of its parts."""
    root = _real(sink).rstrip("/") + "/"
    for f in inputs:
        if _real(f.source_uri).startswith(root):
            raise FloeConfigError(
                f"{who} source file {f.source_uri} lies under {what} {sink}; the sink would overwrite or re-read it",
                code="config_conflict",
            )


def _subdir(plan: Plan, file: InputFile) -> str:
    return file.source_uri.removeprefix(f"{plan.root}/").rpartition("/")[0] if plan.root else ""


def _write_mtime_index(plan: Plan) -> None:
    """A full refresh of a partitioned archive orders a day's batches by these (see `write_source_mtime_index`)."""
    if plan.archive is None or plan.entity.source.partitioning is None:
        return
    base, client = plan.archive
    name = plan.entity.name
    mtimes = {
        archive_relative(name, _subdir(plan, f), f, plan.run_id).removeprefix(f"{name}/"): f.source_mtime
        for f in plan.to_archive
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


def _key_cache(
    plan: Plan, client: StorageClient, base: str, temp: Path, parts: list[str] | None, delta: Any = False
) -> pl.LazyFrame | None:
    """Append mode: the key columns of the target's existing data, written once to local disk.

    Each chunk then joins its keys against this cache, so the target is read once per entity and
    memory follows the chunk, not the history. `parts`: the Parquet parts the retry guard listed, else they are listed here.
    """
    cache = temp / "unique-keys"
    cache.mkdir()
    if delta is not False:  # the Delta table the retry guard loaded, None before the first write
        if delta is not None:
            from floe.delta.unique import cache_table_keys as cache_delta_keys

            cache_delta_keys(delta, plan.tracker.keys, plan.out_map, cache / "table.parquet")
    elif plan.table is not None:
        from floe.iceberg.unique import cache_table_keys

        cache_table_keys(plan.table, plan.tracker.keys, plan.out_map, cache / "table.parquet")
    else:
        columns = sorted({plan.out_map.get(n, n) for k in plan.tracker.keys for n in k})  # the sink holds output names
        parts = part_uris(client, base.rstrip("/"), "parquet") if parts is None else parts
        for i, uri in enumerate(parts):
            part = uri.removeprefix("local://")
            try:  # only the key columns are read
                body = client.read(uri)
                keys = pl.read_parquet(io.BytesIO(body.body if body else b""), columns=columns)
            except pl.exceptions.PolarsError as err:
                raise FloeRunError(
                    f"entity.name={plan.entity.name} cannot seed unique keys from {part}: {err}",
                    code="run_invalid_input",
                ) from err
            keys.write_parquet(cache / f"{i}.parquet")
    return pl.scan_parquet(cache / "*.parquet") if any(cache.iterdir()) else None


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


def _run_entity(  # noqa: C901, PLR0915 -- older than the limit, see #1679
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
    entity = with_partition_columns(entity)  # derived columns are schema columns
    merging = entity.sink.write_mode in ("merge_scd1", "merge_scd2")
    configured = entity  # the sink still checks a merge's key against the table
    # a full refresh rebuilds a merge_scd1 table from every input in one commit
    if inc.full_refresh and entity.sink.write_mode == "merge_scd1":
        entity = entity.model_copy(update={"sink": entity.sink.model_copy(update={"write_mode": "overwrite"})})
    sink = entity.sink
    if sink.accepted.format not in ("parquet", "iceberg", "delta"):
        raise FloeRunError(
            f"entity.name={entity.name} unsupported sink format: {sink.accepted.format}", code="run_not_supported"
        )
    iceberg = sink.accepted.format == "iceberg"
    who = f"entity.name={entity.name}"
    delta = sink.accepted.format == "delta"
    if delta:
        # a manifest run skips validation: name the missing extra before the import fails
        require("delta", "deltalake", f"{who} sink.accepted.format=delta")
        from floe.delta.sink import (
            check_supported,  # lazy: deltalake is the optional delta extra
        )

        check_supported(entity)
    # as on Delta: an abort commits only the files before it, while the retry guard rebuilds a dead run's batch from all its claims
    if iceberg and sink.write_mode == "append" and max_level(entity) == "abort":
        cause = "policy.severity=abort" if entity.policy.severity == "abort" else "a rule_severity of abort"
        raise FloeRunError(
            f"{who} {cause} on an iceberg append is not supported yet: the retry guard cannot cover it",
            code="run_not_supported",
        )
    source_uri, client = resolve_source(entity, config_dir, storages)
    rejected_iceberg = bool(sink.rejected and sink.rejected.format == "iceberg")
    target = rejected_table = None
    if iceberg or rejected_iceberg:
        # a manifest run skips validation: name the missing extra before the import fails
        require(
            "iceberg",
            "pyiceberg",
            f"{who} sink.{'accepted' if iceberg else 'rejected'}.format=iceberg",
        )
        # lazy: PyIceberg is the optional iceberg extra
        from floe.iceberg.sink import (
            resolve_target,
        )

        target = resolve_target(storages, catalogs, config_dir, entity) if iceberg else None
        rejected_table = (
            resolve_target(storages, catalogs, config_dir, entity, "rejected") if rejected_iceberg else None
        )
    if (
        target
        and rejected_table
        and (target.catalog, target.namespace, target.table)
        == (rejected_table.catalog, rejected_table.namespace, rejected_table.table)
    ):
        raise FloeConfigError(
            f"{who} sink.rejected.iceberg must not write to the accepted table",
            code="config_conflict",
        )
    # PyIceberg writes an Iceberg table's files, not Floe's storage clients
    base, accepted = resolve_path(
        storages, config_dir, sink.accepted.storage, sink.accepted.path, f"{who} sink.accepted.storage"
    )
    rejected = sink.rejected and resolve_path(
        storages, config_dir, sink.rejected.storage, sink.rejected.path, f"{who} sink.rejected.storage"
    )
    strategy = resolve_strategy(entity.schema_)
    columns = entity.schema_.columns
    names = source_names(columns, strategy)
    runtime = {c.name: n for c, n in zip(columns, names, strict=True)}
    keys = resolve_unique_keys(
        entity.schema_.unique_keys,
        entity.schema_.primary_key,
    )
    primary = {runtime.get(k.strip(), k.strip()) for k in entity.schema_.primary_key or []}
    plan = Plan(
        entity,
        config_dir,
        formatter,
        strategy,
        names,
        output_column_mapping(columns, strategy),
        {n: c.source for n, c in zip(names, columns, strict=True) if c.source},
        [n for n, c in zip(names, columns, strict=True) if c.nullable is False or n in primary],
        UniqueTracker([[runtime.get(k, k) for k in key] for key in keys], rule_level(entity, "unique")),
        {c.name: n for c in columns if (n := c.name if c.source else normalize_name(c.name, strategy)) != c.name},
        run_id=emit.run_id,
        rejected=rejected and (rejected[0], storage_client(rejected[1])),
        rejected_table=rejected_table,
    )
    if sinks is not None:
        plan.sinks = sinks
    location = archive_location(entity, config_dir, storages)
    if location and entity.incremental_mode in ("none", "archive"):
        plan.archive = location[0], storage_client(location[1])
        plan.root = source_root(source_uri) if entity.source.partitioning else None
    if merging and entity.schema_.primary_key:
        pk = [runtime.get(k.strip(), k.strip()) for k in entity.schema_.primary_key]
        plan.merge_key = pk[0] if len(pk) == 1 else f"[{','.join(pk)}]"  # the tracker's check name
        # a `nullable: false` key column keeps the Iceberg writer's refusal of its null, rather than dropping the row
        plan.merge_columns = [n for n, c in zip(names, columns, strict=True) if n in pk and c.nullable is not False]
        plan.required_columns = [n for n, c in zip(names, columns, strict=True) if c.nullable is False]
    accepted_client = storage_client(accepted)
    if sink.write_mode == "append" and target is not None:
        from floe.iceberg.sink import existing_table

        plan.table = existing_table(target)  # seeds the unique tracker, and the retry guard

    def source() -> ResolvedInputs:
        # `listed`: the run's pre-check already listed the source
        return (
            listed
            if listed is not None
            else list_source(entity, config_dir, storages, source_uri, client, inc.full_refresh)
        )

    with timed(plan.spent, "list_ms") if listed is None else nullcontext():
        inputs = source()
    if inputs.warning:
        emit("log", log_level="warn", code=None, message=inputs.warning, entity=entity.name, input=None)
    if entity.source.partitioning and entity.incremental_mode == "file":
        dated = entity.source.partitioning, entity.name, source_root(source_uri)
        inc.advance = partial(advance, *dated)
        inc.dated = partial(partition_date, *dated)
    archive = plan.archive  # a full refresh lists it too
    plan.derived = _derived(entity, source_uri, archive and archive[0], inputs.files)
    # same store only (a bucket name repeats across endpoints); before the claim, so a refusal leaves nothing to release
    if target is None and client.endpoint == accepted_client.endpoint:
        _refuse_overlap(who, base, inputs.files)
    if plan.rejected and sink.rejected:
        parquet = sink.rejected.format == "parquet"
        rows = f"{plan.rejected[0].rstrip('/')}/rows"
        if parquet and client.endpoint == plan.rejected[1].endpoint:
            _refuse_overlap(who, rows, inputs.files, "sink.rejected.path")
        # accepted parts are `part-*.parquet`: in the rejected directory they would overwrite its raw file copies (any rejected format), in `rows/` its row parts
        shared = {_real(d).rstrip("/") for d in (plan.rejected[0], *([rows] if parquet else []))}
        if (
            target is None
            and accepted_client.endpoint == plan.rejected[1].endpoint
            and _real(base).rstrip("/") in shared
        ):
            raise FloeConfigError(
                f"{who} sink.accepted.path must differ from sink.rejected.path"
                + (f" and its rows directory {rows}" if parquet else ""),
                code="config_conflict",
            )
    # stable across runs of one config: both are resolved and normalised
    if entity.incremental_mode == "file":
        inc.bind(f"{target.catalog.name}:{target.namespace}.{target.table}" if target else base.rstrip("/"))
    pending, files = inc.claim(inputs.files, emit)
    guarded: Any = plan.table  # the Iceberg or Delta table the retry guard reads
    if delta and sink.write_mode == "append":
        from floe.delta.sink import existing_table as delta_table

        guarded = delta_table(entity, base, accepted)
    keyed_parquet = (
        target is None
        and not delta
        and sink.write_mode == "append"
        and plan.tracker.keys
        and entity.incremental_mode == "file"
    )
    # listed once, for the guard and the unique-key seed
    published = (
        part_uris(accepted_client, base.rstrip("/"), "parquet")
        if keyed_parquet and pending and inc.expired and not inc.full_refresh
        else None
    )
    if (
        done := inc.skip_committed(guarded, pending, emit)
        if published is None
        else inc.skip_published(pending, published, emit)
    ):
        files += done
        skip = {r["input_file"] for r in done}
        # `archive` mode: the archive is the marker
        plan.to_archive += [f for f in pending if f.source_uri in skip]
        pending = [f for f in pending if f.source_uri not in skip]
    if pending:
        plan.sinks["input_hash"] = input_hash(entity, pending)  # `run.failure.json` names the claim
    # the snapshot's fingerprint names only the files it holds in full, never an aborted batch
    complete: list[InputFile] = []
    skipped = len(files)
    downloader = client if isinstance(client, Downloader) else None  # a local client downloads nothing
    failure: list[Exception] = []
    # a merge keeps a key's latest version, so the newest file is checked first; the first row of a file still wins.
    # Not under abort: a duplicate aborts there anyway, and newer files committed ahead of a pending older one would let it merge stale rows later
    latest_first = merging and max_level(entity) != "abort"
    empty = pl.DataFrame(schema=dict.fromkeys(names, pl.String)).select(
        cast_column(n, c.column_type)[0] for n, c in zip(names, columns, strict=True)
    )
    # ends each input file's accepted frames, so a unique-key file-mode Parquet append part holds one file's rows
    file_end = output(plan, empty) if keyed_parquet else None

    def accepted_frames() -> Generator[pl.DataFrame]:
        """Files are read as the sink pulls; `files` and `complete` are final once it is exhausted."""
        try:
            queue = pending[::-1] if latest_first else pending
            # a remote input is read from a local copy: downloaded ahead, and closed before the temp dir goes
            with (
                tempfile.TemporaryDirectory(prefix="floe-") as temp_dir,
                closing(localized_inputs(queue, downloader, Path(temp_dir))) as inputs,
            ):
                if (
                    pending
                    and sink.write_mode == "append"
                    and plan.tracker.keys
                    and (target is None or plan.table is not None)
                ):
                    plan.history = _key_cache(
                        plan, accepted_client, base, Path(temp_dir), published, guarded if delta else False
                    )
                for f in queue:
                    emit("file_started", entity=entity.name, input=f.source_uri)
                    timer = time.monotonic()
                    with timed(plan.spent, "download_wait_ms"):
                        local = next(inputs)
                    rejecting = plan.spent.get("rejected_write_ms", 0.0)
                    parsing = time.monotonic()
                    report, kept = run_file(plan, f, local.local_path, Path(temp_dir))
                    plan.spent["read_validate_ms"] = (
                        plan.spent.get("read_validate_ms", 0.0)
                        + time.monotonic()
                        - parsing
                        - (plan.spent.get("rejected_write_ms", 0.0) - rejecting)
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
                    if file_end is not None:
                        yield file_end
                    complete.append(f)
                # a refresh that forced rows out and kept none would replace the table with an empty snapshot
                if (
                    inc.full_refresh
                    and configured.sink.write_mode == "merge_scd1"
                    and plan.forced
                    and not any(r["accepted_count"] or r["status"] == "aborted" for r in files[skipped:])
                ):
                    raise FloeRunError(
                        f"{who} full refresh forced out all {plan.forced} rows (merge key duplicates or nulls): the accepted table was not changed",
                        code="run_invalid_input",
                    )
                inc.fence(pending)  # every input is read and nothing is committed yet
                # before the accepted commit; a retry that rejects the same rows of the same files skips it
                if plan.rejected_spills:
                    assert plan.rejected_table is not None
                    frames = (
                        output(plan, unspill(p)).with_columns(source_columns(plan, uri))
                        for p, uri in plan.rejected_spills
                    )
                    from floe.iceberg.sink import write_rejected_iceberg

                    with sink_write(plan, "rejected", "rejected_write_ms"):
                        write_rejected_iceberg(
                            entity,
                            plan.rejected_table,
                            frames,
                            [plan.out_map.get(n, n) for n in names],
                            emit.run_id,
                            _rejected_hash(plan.rejected_spills, input_hash(entity, complete)),
                        )
        except Exception as err:
            # the sinks wrap what they read; this error reaches the caller as it is
            failure.append(err)
            raise

    table: dict[str, Any] | None = None
    merge: dict[str, Any] | None = None
    added: list[str] = []
    stream = accepted_frames()
    aborted_empty = False
    try:
        # up to the first frame with rows; the empty ones before it (a file's end marker, or a file with every row rejected) go on to the sink
        peeked: list[pl.DataFrame] = []
        for frame in stream:
            peeked.append(frame)
            if frame.height:
                break
        # an aborted run that accepted no rows leaves the existing output as it is
        aborted_empty = not (peeked and peeked[-1].height) and any(r["status"] == "aborted" for r in files)
        if pending and (peeked or sink.write_mode == "overwrite") and not aborted_empty:
            frames = chain(
                _drain(peeked) if peeked else [output(plan, empty)],  # nothing is written when every input was skipped
                _pulled(stream, plan.spent),
            )
            sink_started = time.monotonic()
            plan.sinks["accepted"] = "unknown"
            inc.writing = True
            if delta:
                from floe.delta.sink import write_delta

                stamp = input_hash(entity, pending) if sink.write_mode == "append" else None
                write, table, raced = write_delta(
                    entity,
                    base,
                    accepted,
                    frames,
                    [plan.out_map.get(n, n) for n in names],
                    sink.write_mode,
                    emit.run_id,
                    stamp,
                    guarded,
                    inc.claimed_ms(pending),
                )
                if raced:  # a rival committed this batch after the guard looked; settle every input, the unread too
                    done = {f.source_uri for f in pending}
                    files[:] = [r for r in files if r["input_file"] not in done] + [
                        skipped_report(u, "already_committed") for u in sorted(done)
                    ]
                    queued = {f.source_uri for f in plan.to_archive}
                    plan.to_archive += [f for f in pending if f.source_uri not in queued]
            elif target is None:
                write = write_accepted(
                    frames,
                    accepted_client,
                    base,
                    sink.write_mode,
                    sink.accepted.options,
                    file_end,
                    iter(inc.markers(pending)) if keyed_parquet else None,
                )
            else:
                from floe.iceberg.sink import write_iceberg

                outputs = [plan.out_map.get(n, n) for n in names]
                result, table, merge, added = write_iceberg(
                    configured,
                    target,
                    frames,
                    outputs,
                    sink.write_mode,
                    emit.run_id,
                    lambda: input_hash(entity, complete),
                    plan.table,
                )
                write = AcceptedWrite(
                    result.files_written,
                    result.file_paths,
                    result.total_bytes_written,
                    result.avg_file_size_mb,
                    result.small_files_count,
                )
                if added:
                    emit("schema_evolution_applied", entity=entity.name, mode="add_columns", added_columns=added)
                if result.already_committed:  # conflict: the guard found this batch
                    done = {f.source_uri for f in complete}
                    files[:] = [
                        skipped_report(r["input_file"], "already_committed") if r["input_file"] in done else r
                        for r in files
                    ]
            # the sink's time between pulls: the writes, and the Iceberg commit after the last one
            plan.spent["accepted_write_ms"] = time.monotonic() - sink_started - plan.spent.pop("pulled", 0.0)
            plan.sinks["accepted"] = "committed"
        else:
            write = AcceptedWrite(0, [], 0, 0.0, 0)
    except Exception:
        if not failure:
            raise
        raise failure[0] from failure[0].__cause__
    finally:
        stream.close()
    # not in `table`: its presence reports byte metrics as 0, not null, for a run that wrote nothing
    registered: dict[str, str] = {}
    # after the commit and before the state is promoted: a failure here is retried, and the guard then finds the commit
    if delta:
        from floe.delta.sink import register_unity

        registered = register_unity(entity, catalogs, base, accepted)
    if latest_first:  # the report lists the files in file order
        files[skipped:] = files[skipped:][::-1]
    files[skipped:] = sorted(files[skipped:], key=lambda r: r["input_file"] not in plan.prechecked)
    if not aborted_empty:  # nothing was written, so a full refresh's release restores the claims it replaced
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
    _write_mtime_index(plan)
    # oldest first, so a partial archive leaves the newest batch pending, never only an older one
    for f in sorted(plan.to_archive, key=lambda f: order[f.source_uri]) if latest_first else plan.to_archive:
        with timed(plan.spent, "archive_ms") if plan.archive else nullcontext():
            by_uri[f.source_uri]["output"]["archived_path"] = _archive(plan, f)
    unique = [_report_names(r, key, runtime) for r, key in zip(plan.tracker.results(), keys, strict=True)]
    report = build_report(
        entity,
        spec_version,
        inputs,
        files,
        write,
        source_uri=source_uri,
        accepted_uri=target.accepted_uri if target else base,
        rejected_uri=rejected[0] if rejected else None,
        unique=unique,
        table_root_uri=target.location if target and table else None,
        table=table,
        merge=merge,
        added_columns=added,
    )
    report["accepted_output"] |= registered
    report["timings_ms"] = {k: int(plan.spent[k] * 1000) if k in plan.spent else None for k in PHASES}
    return EntityRun(report, entity_outcome(report)[0] == "aborted")
