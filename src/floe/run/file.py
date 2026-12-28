"""Per-file pipeline of an entity run: read, check, split and write each input file."""

import time
from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import reduce
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl

from floe.checks.cast import CAST_ERROR_MESSAGE, cast_column
from floe.checks.mismatch import (
    MismatchOutcome,
    declared_names,
    json_probe,
    plan_mismatch,
)
from floe.checks.normalize import (
    normalize_columns,
)
from floe.checks.predicates import predicate_checks
from floe.checks.rows import (
    ERRORS,
    ROW_INDEX,
    Formatter,
    RowCheck,
    error_column,
    not_null_check,
    reject_mask,
    split_rows,
)
from floe.checks.unique import (
    UniqueTracker,
    seed_from_history,
)
from floe.checks.values import value_checks
from floe.config.types import EntityConfig, PolicySeverity, max_level, rule_level
from floe.errors import FloeConfigError, FloeIoError, FloeRunError
from floe.pii import apply_pii_masking
from floe.read.avro import read_avro
from floe.read.chunk import Chunk
from floe.read.csv import RAGGED_MESSAGE, read_csv
from floe.read.json import JSON_CHUNK_ROWS, JSON_SINGLE_PASS_BYTES, read_json
from floe.read.orc import read_orc
from floe.read.parquet import read_parquet
from floe.read.xml import read_xml, xml_columns
from floe.report.entity import file_report
from floe.storage.inputs import (
    InputFile,
    input_hash,
)
from floe.storage.types import StorageClient
from floe.write.outputs import (
    write_rejected,
    write_rejected_parquet,
)

if TYPE_CHECKING:
    from pyiceberg.table import Table

    from floe.iceberg.sink import IcebergTarget


@contextmanager
def timed(spent: dict[str, float], phase: str) -> Generator[None]:
    started = time.monotonic()
    try:
        yield
    finally:
        spent[phase] = spent.get(phase, 0.0) + time.monotonic() - started


@contextmanager
def sink_write(progress: "Progress", sink: str, phase: str) -> Generator[None]:
    """`timed`, and the sink's commit state for `run.failure.json`: unknown once the write starts, committed only once it returned."""
    progress.sinks[sink] = "unknown"
    with timed(progress.spent, phase):
        yield
    progress.sinks[sink] = "committed"


def read_chunks(
    entity: EntityConfig, path: Path, names: list[str], head: list[tuple[str, Any]] | None = None
) -> Iterator[Chunk]:
    src = entity.source
    match src.format:
        case "csv" | "tsv":
            yield from read_csv(path, src.options, names)
        case "parquet":
            yield from read_parquet(path)
        case "avro":
            yield from read_avro(path)
        case "orc":
            yield from read_orc(path)
        case "xlsx":
            from floe.read.xlsx import read_xlsx  # the xlsx extra

            yield Chunk(0, read_xlsx(path, src.options))
        case "xml":
            yield from read_xml(path, src.options, entity.schema_.columns[: len(names)])
        case "json":
            yield from read_json(
                path, src.options, entity.schema_.columns[: len(names)], src.cast_mode, JSON_CHUNK_ROWS, head
            )
        case other:
            raise FloeRunError(
                f"entity.name={entity.name} unsupported source format: {other}",
                code="run_not_supported",
            )


def _read_rule(fmt: str, error: FloeIoError) -> str:
    """The reader's own, else its format's parse-error rule."""
    return error.rule or {"xml": "xml_parse_error", "json": "json_parse_error"}.get(fmt, f"{fmt}_read_error")


def _failed_file(
    entity: EntityConfig,
    uri: str,
    declared: int,
    plan: MismatchOutcome | None,
    error: FloeIoError,
    rejected_path: str | None,
) -> dict[str, Any]:
    """A file that could not be read: `rejected` (`aborted` under abort), no rows."""
    fmt = entity.source.format
    action = "aborted" if rule_level(entity, "unreadable_file") == "abort" else "rejected_file"
    base = plan.report if plan else {}
    report: dict[str, Any] = {
        "declared_columns_count": declared,
        "input_columns_count": base.get("input_columns_count", 0),
        "missing_columns": base.get("missing_columns", []),
        "extra_columns": base.get("extra_columns", []),
        "mismatch_action": action,
        "error": {
            "rule": (rule := _read_rule(fmt, error)),
            "message": f"entity.name={entity.name} {str(error).removeprefix(f'{rule}: ')}",
        },
    }
    if "warning" in base:
        report["warning"] = base["warning"]
    outcome = MismatchOutcome(
        report,
        False,
        False,
        plan.warnings if plan else 0,
        1 + (plan.errors if plan else 0),
        [],
        [],
    )
    out = file_report(entity, uri, 0, 0, [], outcome, rejected_path)
    out["status"] = "aborted" if action == "aborted" else "rejected"
    return out


def _rejected(plan: "Plan", severity: str) -> tuple[str, StorageClient]:
    """The rejected sink's URI and client."""
    if plan.rejected is None:
        raise FloeConfigError(
            f"sink.rejected is required for {severity} severity",
            code="config_missing_key",
        )
    return plan.rejected


def _put(plan: "Plan", progress: "Progress", severity: str, name: str, body: bytes) -> str:
    """Write `<rejected>/<name>`; the report shows a local target as a path."""
    base, client = _rejected(plan, severity)
    uri = f"{base.rstrip('/')}/{name}"
    with sink_write(progress, "rejected", "rejected_write_ms"):
        client.write(uri, body)
    return uri.removeprefix("local://")


def _copy_raw(plan: "Plan", progress: "Progress", source: Path, severity: str, name: str) -> str:
    # ponytail: the raw file is read into memory for the put; stream it (upload_file) if rejected files get large
    return _put(plan, progress, severity, name, source.read_bytes())


def _error_report(plan: "Plan", progress: "Progress", stem: str, rows: list[pl.DataFrame], severity: str) -> str:
    """`<stem>_reject_errors.json`, from each frame's row index and errors."""
    ordered = pl.concat(rows).sort(ROW_INDEX).iter_rows()
    items = ",".join(f'{{"row_index":{i},"errors":{e}}}' for i, e in ordered)
    return _put(plan, progress, severity, f"{stem}_reject_errors.json", f"[{items}]".encode())


@dataclass
class Progress:
    """What the run changes as it goes; `Plan` holds what stays fixed."""

    tracker: UniqueTracker
    sinks: dict[str, str]  # `run()` passes its own, to report a failure
    spent: dict[str, float] = field(default_factory=dict[str, float])  # seconds per phase, see PHASES
    forced: int = 0  # rows forced out of `good` by a merge key, over the run's files
    # files the precheck settles (unreadable header, rejected or aborted mismatch);
    # they are settled before any file is read
    prechecked: set[str] = field(default_factory=set[str])
    to_archive: list[InputFile] = field(default_factory=list[InputFile])  # moved after the sink commit
    history: pl.LazyFrame | None = None  # the target's key columns, cached on local disk (append)
    # the spilled chunks of `Plan.rejected_table` with their source file; one commit writes them all
    rejected_spills: list[tuple[Path, str]] = field(default_factory=list[tuple[Path, str]])


@dataclass(frozen=True)
class Plan:
    """Per-entity values every file needs."""

    entity: EntityConfig
    config_dir: Path
    formatter: Formatter
    strategy: str | None
    names: list[str]
    out_map: dict[str, str]
    sources: dict[str, str]
    required: list[str]
    pii_map: dict[str, str]
    archive: tuple[str, StorageClient] | None = None
    run_id: str = ""
    rejected: tuple[str, StorageClient] | None = None  # `sink.rejected` URI and client
    table: "Table | None" = None  # the Iceberg target whose keys seed the tracker (append)
    merge_key: str | None = None  # the merge key's unique check; its duplicates are rejected even under warn
    merge_columns: list[str] = field(default_factory=list[str])  # its columns; a NULL there is rejected even under warn
    # every `nullable: false` column, key or not; a NULL there is the writer's to refuse
    required_columns: list[str] = field(default_factory=list[str])
    derived: dict[str, list[pl.Expr]] = field(default_factory=dict[str, list[pl.Expr]])  # by input URI
    root: str | None = None  # the source root, when `source.partitioning` is set
    rejected_table: "IcebergTarget | None" = None  # an Iceberg `sink.rejected`


def output(plan: Plan, df: pl.DataFrame) -> pl.DataFrame:
    """Output column names, then PII masking."""
    df = df.rename(plan.out_map)
    pii = plan.entity.pii
    return apply_pii_masking(df, pii.columns, plan.pii_map) if pii else df


_CSV_TYPES = {
    pl.String,
    pl.Boolean,
    pl.Null,
    pl.Date,
    pl.Datetime,
    pl.Time,
    pl.Categorical,
    pl.Enum,
}


def _parquet_rejected(plan: Plan) -> bool:
    return plan.entity.sink.rejected is not None and plan.entity.sink.rejected.format == "parquet"


def _raw_rejected(plan: Plan) -> bool:
    """Parquet and Iceberg rejects hold the raw parsed values and spill every chunk."""
    return plan.entity.sink.rejected is not None and plan.entity.sink.rejected.format in ("parquet", "iceberg")


def _typed(
    plan: Plan,
    progress: Progress,
    raw: pl.DataFrame,
    derived: list[pl.Expr],
    read: list[RowCheck],
) -> tuple[pl.DataFrame, pl.DataFrame, list[RowCheck]]:
    """The typed frame, the same rows before the casts (what the rejected sink holds) and the row checks, the reader's `read` first."""
    entity, src = plan.entity, plan.entity.source
    # the derived columns join after the file's own columns are normalised and matched
    df = normalize_columns(raw, plan.strategy)
    if derived:
        df = df.with_columns(derived)
    if df.columns != plan.names:
        # the nulls join the frame first: a select of literals alone would give one row
        df = df.with_columns(pl.lit(None, pl.String).alias(n) for n in plan.names if n not in df.columns).select(
            plan.names
        )
    types = df.schema  # built on each access, so not once per column
    columns = entity.schema_.columns
    config = dict(zip(plan.names, columns, strict=True))
    tag = "_e_cast_"  # the mask columns' prefix: no declared column may start with it
    while any(n.startswith(tag) for n in plan.names):
        tag = f"_{tag}"
    try:
        casts = [
            cast_column(n, c.column_type, src.cast_mode, types[n]) for n, c in zip(plan.names, columns, strict=True)
        ]
        # one plan for both; unlike select, with_columns broadcasts the constant masks
        masks = [m.alias(f"{tag}{n}") for n, (_, m) in zip(plan.names, casts, strict=True)]
        both = df.with_columns([t for t, _ in casts] + masks)
        typed = both[plan.names]
    except pl.exceptions.InvalidOperationError as err:
        raise FloeRunError(f"entity.name={entity.name} cast failed: {err}", code="run_invalid_input") from err
    cast_checks = [
        RowCheck("cast_error", n, CAST_ERROR_MESSAGE, both[f"{tag}{n}"], rule_level(entity, "cast_error", c))
        for n, c in zip(plan.names, columns, strict=True)
        if c.column_type != "string"
    ]
    # the rejected CSV holds only these types; any other source column (binary, duration, nested ...) keeps its typed value there. A rejected Parquet keeps the native value as it is; an Iceberg one casts it to string
    if (
        unwritable := []
        if _parquet_rejected(plan)
        else [n for n in plan.names if not (types[n].is_numeric() or types[n].base_type() in _CSV_TYPES)]
    ):
        df = df.with_columns(typed[n] for n in unwritable)
    if any(c.severity == "abort" and c.mask.any() for c in cast_checks):
        return typed, df, [*read, *cast_checks]  # abort-mode cast errors skip not_null and unique
    required = [not_null_check(typed, n, rule_level(entity, "not_null", config[n])) for n in plan.required]
    if progress.history is not None:
        seed_from_history(progress.tracker, progress.history, typed, plan.out_map)
    values = value_checks(typed, config, entity)
    predicates = predicate_checks(typed, entity, {c.name: n for n, c in config.items()})
    checks = [*read, *required, *cast_checks, *values, *predicates]
    # a row these reject is not its key's first occurrence: the next valid one is (Series ops: no query plan per chunk)
    rejecting = [c.mask.fill_null(False) for c in checks if c.severity != "warn" and c.mask.any()]
    skip = reduce(lambda a, b: a | b, rejecting) if rejecting else None
    return typed, df, [*checks, *progress.tracker.check(typed, skip)]


def source_columns(plan: Plan, uri: str) -> list[pl.Expr]:
    return [pl.lit(plan.run_id).alias("__floe_run_id"), pl.lit(uri).alias("__floe_source_uri")]


def unspill(path: Path) -> pl.DataFrame:
    df = pl.read_ipc(path)
    path.unlink()
    return df


def _replay(plan: Plan, held: list[pl.DataFrame | Path]) -> Iterator[pl.DataFrame]:
    while held:
        item = held.pop(0)
        yield output(plan, item if isinstance(item, pl.DataFrame) else unspill(item))


def _probe(
    plan: Plan, file: InputFile, path: Path, names: list[str], declared: list[str]
) -> tuple[Iterator[Chunk], MismatchOutcome]:
    """The file's chunks, and its columns compared with the `declared` ones, before any row is checked."""
    entity = plan.entity
    if entity.source.format == "json":
        # every record's top-level keys; only a file without records has nothing to compare
        # a file listed as small is parsed once: the read reuses the probe's records (limit 0 keeps none)
        keys, head = json_probe(
            path,
            entity.source.options.json_mode or "array",
            JSON_CHUNK_ROWS if file.source_size is not None and file.source_size <= JSON_SINGLE_PASS_BYTES else 0,
        )
        return read_chunks(entity, path, names, head), plan_mismatch(
            entity, declared, declared if keys is None else keys
        )
    chunks = read_chunks(entity, path, names)
    if entity.source.format == "xml":
        return chunks, plan_mismatch(entity, declared, xml_columns(path, entity.source.options))
    first = next(chunks)  # its columns are the input columns
    return chain([first], chunks), plan_mismatch(entity, declared, list(first.df.columns))


def _force_out(
    plan: Plan,
    typed: pl.DataFrame,
    pre_cast: pl.DataFrame,
    checks: list[RowCheck],
    offset: int,
    good: pl.DataFrame,
    bad: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame, int]:
    """`good` without the rows a merge cannot take even under warn (duplicate or null keys), `bad` with them, and their count."""
    # NULL never matches in the MERGE's ON, so a null key would be inserted again on every run
    ambiguous = [
        c.mask
        for c in checks
        if (c.rule == "unique" and c.column == plan.merge_key and c.severity == "warn")
        or (c.rule == "not_null" and c.column in plan.merge_columns)
    ]
    if not ambiguous:
        return good, bad, 0
    forced = pl.select(pl.any_horizontal(ambiguous)).to_series().fill_null(False)
    if plan.required_columns:  # a null in one of these must reach the writer, whatever else the row holds
        forced &= ~pl.select(pl.any_horizontal(typed[c].is_null() for c in plan.required_columns)).to_series()
    rejects = reject_mask(checks, typed.height)
    # the forced rows go to the rejected sink with their errors, as a reject-level row does
    sunk = pre_cast.with_columns(
        pl.int_range(pl.len(), dtype=pl.UInt64).alias(ROW_INDEX),
        error_column(typed.height, checks, plan.formatter, plan.sources, plan.out_map),
    ).filter(forced & ~rejects)
    if plan.entity.sink.rejected is not None:  # warn alone does not require one
        bad = pl.concat([bad, sunk.with_columns(pl.col(ROW_INDEX) + offset)])
    forced = forced.filter(~rejects)  # aligned with `good`: the rows no reject-level check removed
    return good.filter(~forced), bad, int(forced.sum())


def _write_rejects(
    plan: Plan, progress: Progress, file: InputFile, held: list[pl.DataFrame], spilled: list[Path]
) -> str:
    """Write the file's rejected rows, `held` in memory or `spilled`; an Iceberg sink only queues them. The report's path."""
    target, client = _rejected(plan, "reject")
    uri = file.source_uri
    if plan.rejected_table is not None:
        progress.rejected_spills += [(p, uri) for p in spilled]  # one commit for the run
        return target.rstrip("/")
    # per file, so a retry that claims a larger set overwrites the dead run's parts
    key = input_hash(plan.entity, [file])
    with sink_write(progress, "rejected", "rejected_write_ms"):
        if _parquet_rejected(plan):
            frames = (output(plan, unspill(p)).with_columns(source_columns(plan, uri)) for p in spilled)
            # apart from the raw copies in the rejected directory; a file can have many parts
            written = f"{target.rstrip('/')}/rows"
            write_rejected_parquet(frames, client, written, key)  # always append, whatever the write_mode
        else:
            written = write_rejected(
                output(plan, pl.concat(held)).with_columns(source_columns(plan, uri)),
                client,
                target,
                key,
            )
    return written.removeprefix("local://")


@dataclass
class _Rows:
    """What a file's chunks add up to."""

    count: int = 0
    bad: int = 0
    forced: int = 0
    aborted: bool = False
    masks: dict[tuple[str, str, str, PolicySeverity, tuple[str, ...]], list[pl.Series]] = field(
        default_factory=dict[tuple[str, str, str, PolicySeverity, tuple[str, ...]], list[pl.Series]]
    )
    accepted: list[pl.DataFrame | Path] = field(default_factory=list["pl.DataFrame | Path"])
    rejected: list[pl.DataFrame] = field(default_factory=list[pl.DataFrame])
    spilled_rejected: list[Path] = field(default_factory=list[Path])  # a Parquet rejected sink spills every chunk
    # row index and errors for the error report: the rejected rows' only when the file aborts
    failed_rows: list[pl.DataFrame] = field(default_factory=list[pl.DataFrame])
    warned_rows: list[pl.DataFrame] = field(default_factory=list[pl.DataFrame])


def _read_rows(plan: Plan, progress: Progress, chunks: Iterator[Chunk], derived: list[pl.Expr], spill: Path) -> _Rows:
    """Check and split every chunk; the accepted ones after the first wait in `spill`."""
    entity, got = plan.entity, _Rows()
    can_abort = max_level(entity) == "abort"
    for offset, raw_df, ragged in chunks:
        read = (
            [RowCheck("csv_read_error", "", RAGGED_MESSAGE, ragged, rule_level(entity, "csv_read_error"))]
            if ragged is not None and ragged.any()
            else []
        )
        typed, pre_cast, checks = _typed(plan, progress, raw_df, derived, read)
        good, bad, warned = split_rows(typed, checks, plan.formatter, plan.sources, pre_cast, plan.out_map)
        bad = bad.with_columns(pl.col(ROW_INDEX) + offset)
        got.aborted = got.aborted or any(c.severity == "abort" and c.mask.any() for c in checks)
        got.count += typed.height
        got.bad += bad.height
        for c in checks:
            got.masks.setdefault((c.rule, c.column, c.message, c.severity, c.key), []).append(c.mask)
        if can_abort and bad.height:
            got.failed_rows.append(bad.select(ROW_INDEX, ERRORS))
        if entity.sink.rejected is not None and warned.height:
            got.warned_rows.append(warned.with_columns(pl.col(ROW_INDEX) + offset))
        good, bad, forced = _force_out(plan, typed, pre_cast, checks, offset, good, bad)
        got.forced += forced
        if got.accepted:
            good.write_ipc(spilled := spill / f"{len(got.accepted)}.ipc")
            got.accepted.append(spilled)
        else:
            got.accepted.append(good)
        if not got.aborted and bad.height:
            if _raw_rejected(plan):
                bad.write_ipc(
                    spilled := spill / f"rejected-{len(progress.rejected_spills) + len(got.spilled_rejected)}.ipc"
                )
                got.spilled_rejected.append(spilled)
            else:
                got.rejected.append(bad)
    return got


def run_file(
    plan: Plan, progress: Progress, file: InputFile, path: Path, spill: Path
) -> tuple[dict[str, Any], Iterable[pl.DataFrame]]:
    """The file's report and its accepted frames, one by one (none when it aborted the run); `path` is the local copy.

    A file's rows are accepted only once it is read to the end (a late read error or an abort drops them all), so
    every chunk after the first waits in `spill`, not in memory.
    """
    entity, uri = plan.entity, file.source_uri
    derived = plan.derived.get(uri, [])
    # the derived columns come last in the schema and are not in the file
    file_names = plan.names[: len(plan.names) - len(derived)]
    derived = [e.alias(n) for e, n in zip(derived, plan.names[len(file_names) :], strict=True)]
    declared = [n for n in declared_names(entity) if n not in plan.names[len(file_names) :]]
    keys = progress.tracker.snapshot()

    def failed(err: FloeIoError, mismatch: MismatchOutcome | None) -> tuple[dict[str, Any], Iterable[pl.DataFrame]]:
        # the raw copy is skipped under PII: the file cannot be masked
        progress.tracker.restore(keys)  # the unreadable file leaves no keys behind
        # a file removed after listing has nothing to copy: the read error alone is reported
        keep = entity.pii is None and entity.sink.rejected is not None and path.exists()
        raw = _copy_raw(plan, progress, path, rule_level(entity, "unreadable_file"), file.source_name) if keep else None
        return _failed_file(entity, uri, len(declared) + len(derived), mismatch, err, raw), []

    try:
        chunks, mismatch = _probe(plan, file, path, file_names, declared)
    except FloeIoError as err:
        progress.prechecked.add(uri)  # an unreadable header is settled too
        return failed(err, None)
    # the derived columns are declared (through partitioning), not input columns
    mismatch.report["declared_columns_count"] += len(derived)
    if mismatch.rejected or mismatch.aborted:
        progress.prechecked.add(uri)
        raw = _copy_raw(plan, progress, path, "abort" if mismatch.aborted else "reject", file.source_name)
        progress.to_archive.append(file)
        return file_report(entity, uri, 0, 0, [], mismatch, raw), []

    try:
        got = _read_rows(plan, progress, chunks, derived, spill)
    except FloeIoError as err:
        return failed(err, mismatch)

    merged = [RowCheck(r, c, m, pl.concat(s), v, k) for (r, c, m, v, k), s in got.masks.items()]
    least = entity.policy.min_rows_per_file
    if least is not None and got.count < least:
        level = rule_level(entity, "min_rows_per_file")
        merged.append(RowCheck("min_rows_per_file", "", "", pl.Series([True]), level))
        got.aborted = got.aborted or level == "abort"
        if level == "reject" and not got.aborted:
            progress.tracker.restore(keys)  # rejected whole: no keys stay behind
            progress.to_archive.append(file)
            raw = _copy_raw(plan, progress, path, "reject", file.source_name)
            return file_report(entity, uri, got.count, got.bad, merged, mismatch, raw), []
    rejected_path = errors_path = None
    if got.aborted:
        rejected_path = _copy_raw(plan, progress, path, "abort", file.source_name)
    elif got.bad or (got.forced and entity.sink.rejected):
        rejected_path = _write_rejects(plan, progress, file, got.rejected, got.spilled_rejected)
    # the rows accepted with warnings; an aborted file accepts none, so it lists every failing row
    errors = [*got.failed_rows, *got.warned_rows] if got.aborted else got.warned_rows
    if errors and entity.sink.rejected:
        errors_path = _error_report(plan, progress, file.source_stem, errors, "abort" if got.aborted else "warn")
    progress.to_archive.append(file)
    out = file_report(entity, uri, got.count, got.bad, merged, mismatch, rejected_path, None, errors_path, got.forced)
    progress.forced += got.forced
    return out, [] if out["status"] == "aborted" else _replay(plan, got.accepted)
