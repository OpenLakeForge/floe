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
    apply_mismatch,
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
from floe.config.types import EntityConfig, PolicySeverity, rule_level
from floe.errors import FloeConfigError, FloeIoError, FloeRunError
from floe.pii import apply_pii_masking
from floe.read.avro import read_avro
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

Chunks = Iterator[tuple[int, pl.DataFrame, pl.Series | None]]  # fmt: skip  # offset, frame, ragged rows


@contextmanager
def timed(spent: dict[str, float], phase: str) -> Generator[None]:
    started = time.monotonic()
    try:
        yield
    finally:
        spent[phase] = spent.get(phase, 0.0) + time.monotonic() - started


@contextmanager
def sink_write(plan: "Plan", sink: str, phase: str) -> Generator[None]:
    """`timed`, and the sink's commit state for `run.failure.json`: unknown once the write starts, committed only once it returned."""
    plan.sinks[sink] = "unknown"
    with timed(plan.spent, phase):
        yield
    plan.sinks[sink] = "committed"


def read_chunks(entity: EntityConfig, path: Path, names: list[str], head: list[tuple[str, Any]] | None = None) -> Chunks:  # fmt: skip
    src = entity.source
    match src.format:
        case "csv" | "tsv":
            for c in read_csv(path, src.options, names):
                yield c.offset, c.df, c.ragged
        case "parquet":
            for p in read_parquet(path):
                yield p.offset, p.df, None
        case "avro":
            for a in read_avro(path):
                yield a.offset, a.df, None
        case "orc":
            for o in read_orc(path):
                yield o.offset, o.df, None
        case "xlsx":
            from floe.read.xlsx import read_xlsx  # the xlsx extra

            yield 0, read_xlsx(path, src.options), None
        case "xml":
            for x in read_xml(path, src.options, entity.schema_.columns[: len(names)]):
                yield x.offset, x.df, None
        case "json":
            for j in read_json(path, src.options, entity.schema_.columns[: len(names)], src.cast_mode, JSON_CHUNK_ROWS, head):  # fmt: skip
                yield j.offset, j.df, None
        case other:
            raise FloeRunError(
                f"entity.name={entity.name} unsupported source format: {other}",
                code="run_not_supported",
            )


def _read_rule(fmt: str, error: FloeIoError) -> str:
    """The reader's own, else its format's parse-error rule."""
    return error.rule or {"xml": "xml_parse_error", "json": "json_parse_error"}.get(fmt, f"{fmt}_read_error")  # fmt: skip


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
    action = (
        "aborted"
        if rule_level(entity, "unreadable_file") == "abort"
        else "rejected_file"
    )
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
        report, False, False, plan.warnings if plan else 0, 1 + (plan.errors if plan else 0),
        [], [], False, False,
    )  # fmt: skip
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


def _put(plan: "Plan", severity: str, name: str, body: bytes) -> str:
    """Write `<rejected>/<name>`; the report shows a local target as a path."""
    base, client = _rejected(plan, severity)
    uri = f"{base.rstrip('/')}/{name}"
    with sink_write(plan, "rejected", "rejected_write_ms"):
        client.write(uri, body)
    return uri.removeprefix("local://")


def _copy_raw(plan: "Plan", source: Path, severity: str, name: str) -> str:
    # ponytail: the raw file is read into memory for the put; stream it (upload_file) if rejected files get large
    return _put(plan, severity, name, source.read_bytes())


def _error_report(plan: "Plan", stem: str, rows: list[tuple[int, str]], severity: str) -> str:  # fmt: skip
    """`<stem>_reject_errors.json`."""
    items = ",".join(f'{{"row_index":{i},"errors":{e}}}' for i, e in rows)
    return _put(plan, severity, f"{stem}_reject_errors.json", f"[{items}]".encode())  # fmt: skip


@dataclass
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
    tracker: UniqueTracker
    pii_map: dict[str, str]
    sinks: dict[str, str] = field(default_factory=lambda: {"rejected": "not_started", "accepted": "not_started"})  # fmt: skip  # `run()` passes its own, to report a failure
    spent: dict[str, float] = field(
        default_factory=dict[str, float]
    )  # seconds per phase, see PHASES
    forced: int = 0  # rows forced out of `good` by a merge key, over the run's files
    prechecked: set[str] = field(
        default_factory=set[str]
    )  # files the precheck settles (unreadable header, rejected or aborted mismatch); they are settled before any file is read
    archive: tuple[str, StorageClient] | None = None
    to_archive: list[InputFile] = field(default_factory=list[InputFile])  # fmt: skip  # moved after the sink commit
    run_id: str = ""
    rejected: tuple[str, StorageClient] | None = None  # `sink.rejected` URI and client
    table: "Table | None" = (
        None  # the Iceberg target whose keys seed the tracker (append)
    )
    history: pl.LazyFrame | None = (
        None  # the target's key columns, cached on local disk (append)
    )
    merge_key: str | None = (
        None  # the merge key's unique check; its duplicates are rejected even under warn
    )
    merge_columns: list[str] = field(default_factory=list[str])  # its columns; a NULL there is rejected even under warn  # fmt: skip
    required_columns: list[str] = field(default_factory=list[str])  # every `nullable: false` column, key or not; a NULL there is the writer's to refuse  # fmt: skip
    derived: dict[str, list[pl.Expr]] = field(default_factory=dict[str, list[pl.Expr]])  # by input URI  # fmt: skip
    root: str | None = None  # the source root, when `source.partitioning` is set
    rejected_table: "IcebergTarget | None" = None  # an Iceberg `sink.rejected`
    rejected_spills: list[tuple[Path, str]] = field(default_factory=list[tuple[Path, str]])  # fmt: skip  # its spilled chunks with their source file; one commit writes them all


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
    return plan.entity.sink.rejected is not None and plan.entity.sink.rejected.format == "parquet"  # fmt: skip


def _raw_rejected(plan: Plan) -> bool:
    """Parquet and Iceberg rejects hold the raw parsed values and spill every chunk."""
    return plan.entity.sink.rejected is not None and plan.entity.sink.rejected.format in ("parquet", "iceberg")  # fmt: skip


def _typed(
    plan: Plan,
    raw: pl.DataFrame,
    mismatch: MismatchOutcome,
    derived: list[pl.Expr],
    read: list[RowCheck],
) -> tuple[pl.DataFrame, pl.DataFrame, list[RowCheck]]:
    """The typed frame, the same rows before the casts (what the rejected sink holds) and the row checks, the reader's `read` first."""
    entity, src = plan.entity, plan.entity.source
    # the derived columns join after the file's own columns are normalised and matched
    df = apply_mismatch(normalize_columns(raw, plan.strategy), mismatch)
    if derived:
        df = df.with_columns(derived)
    if df.columns != plan.names:
        df = df.select(
            pl.col(n) if n in df.columns else pl.lit(None, pl.String).alias(n)
            for n in plan.names
        )
    columns = entity.schema_.columns
    config = dict(zip(plan.names, columns, strict=True))
    tag = "_e_cast_"  # the mask columns' prefix: no declared column may start with it
    while any(n.startswith(tag) for n in plan.names):
        tag = f"_{tag}"
    try:
        casts = [
            cast_column(n, c.column_type, src.cast_mode, df.schema[n])
            for n, c in zip(plan.names, columns, strict=True)
        ]
        # one plan for both; unlike select, with_columns broadcasts the constant masks
        masks = [m.alias(f"{tag}{n}") for n, (_, m) in zip(plan.names, casts, strict=True)]  # fmt: skip
        both = df.with_columns([t for t, _ in casts] + masks)
        typed = both[plan.names]
    except pl.exceptions.InvalidOperationError as err:
        raise FloeRunError(
            f"entity.name={entity.name} cast failed: {err}", code="run_invalid_input"
        ) from err
    cast_checks = [
        RowCheck("cast_error", n, CAST_ERROR_MESSAGE, both[f"{tag}{n}"], rule_level(entity, "cast_error", c))
        for n, c in zip(plan.names, columns, strict=True)
        if c.column_type != "string"
    ]  # fmt: skip
    # the rejected CSV holds only these types; any other source column (binary, duration, nested ...) keeps its typed value there. A rejected Parquet keeps the native value as it is; an Iceberg one casts it to string
    if unwritable := [] if _parquet_rejected(plan) else [n for n in plan.names if not (df.schema[n].is_numeric() or df.schema[n].base_type() in _CSV_TYPES)]:  # fmt: skip
        df = df.with_columns(typed[n] for n in unwritable)
    if any(c.severity == "abort" and c.mask.any() for c in cast_checks):
        return typed, df, [*read, *cast_checks]  # fmt: skip  # abort-mode cast errors skip not_null and unique
    required = [
        not_null_check(typed, n, rule_level(entity, "not_null", config[n]))
        for n in plan.required
    ]
    if plan.history is not None:
        seed_from_history(plan.tracker, plan.history, typed, plan.out_map)
    values = value_checks(typed, config, entity)
    predicates = predicate_checks(typed, entity, {c.name: n for n, c in config.items()})
    checks = [*read, *required, *cast_checks, *values, *predicates]
    # a row these reject is not its key's first occurrence: the next valid one is (Series ops: no query plan per chunk)
    rejecting = [c.mask.fill_null(False) for c in checks if c.severity != "warn" and c.mask.any()]  # fmt: skip
    skip = reduce(lambda a, b: a | b, rejecting) if rejecting else None
    return typed, df, [*checks, *plan.tracker.check(typed, skip)]


def source_columns(plan: Plan, uri: str) -> list[pl.Expr]:
    return [pl.lit(plan.run_id).alias("__floe_run_id"), pl.lit(uri).alias("__floe_source_uri")]  # fmt: skip


def unspill(path: Path) -> pl.DataFrame:
    df = pl.read_ipc(path)
    path.unlink()
    return df


def _replay(plan: Plan, held: list[pl.DataFrame | Path]) -> Iterator[pl.DataFrame]:
    while held:
        item = held.pop(0)
        yield output(plan, item if isinstance(item, pl.DataFrame) else unspill(item))


def run_file(plan: Plan, file: InputFile, path: Path, spill: Path) -> tuple[dict[str, Any], Iterable[pl.DataFrame]]:  # fmt: skip
    """The file's report and its accepted frames, one by one (none when it aborted the run); `path` is the local copy.

    A file's rows are accepted only once it is read to the end (a late read error or an abort drops them all), so
    every chunk after the first waits in `spill`, not in memory.
    """
    entity, uri = plan.entity, file.source_uri
    derived = plan.derived.get(uri, [])
    # the derived columns come last in the schema and are not in the file
    file_names = plan.names[: len(plan.names) - len(derived)]
    derived = [e.alias(n) for e, n in zip(derived, plan.names[len(file_names) :], strict=True)]  # fmt: skip
    declared = [n for n in declared_names(entity) if n not in plan.names[len(file_names) :]]  # fmt: skip
    chunks = read_chunks(entity, path, file_names)
    keys = plan.tracker.snapshot()

    def failed(err: FloeIoError, mismatch: MismatchOutcome | None) -> tuple[dict[str, Any], Iterable[pl.DataFrame]]:  # fmt: skip
        # the raw copy is skipped under PII: the file cannot be masked
        plan.tracker.restore(keys)  # the unreadable file leaves no keys behind
        # a file removed after listing has nothing to copy: the read error alone is reported
        keep = entity.pii is None and entity.sink.rejected is not None and path.exists()
        raw = (
            _copy_raw(
                plan, path, rule_level(entity, "unreadable_file"), file.source_name
            )
            if keep
            else None
        )
        return _failed_file(entity, uri, len(declared) + len(derived), mismatch, err, raw), []  # fmt: skip

    try:
        if entity.source.format == "xml":
            first, probe = [], xml_columns(path, entity.source.options)
        elif entity.source.format == "json":
            # every record's top-level keys; only a file without records has nothing to compare
            # a file listed as small is parsed once: the read reuses the probe's records (limit 0 keeps none)
            json_keys, head = json_probe(path, entity.source.options.json_mode or "array", JSON_CHUNK_ROWS if file.source_size is not None and file.source_size <= JSON_SINGLE_PASS_BYTES else 0)  # fmt: skip
            chunks = read_chunks(entity, path, file_names, head)
            first, probe = [], declared if json_keys is None else json_keys
        else:  # the first chunk's columns are the input columns the plan compares
            first = [next(chunks)]
            probe = list(first[0][1].columns)
    except FloeIoError as err:
        plan.prechecked.add(uri)  # an unreadable header is settled too
        return failed(err, None)
    mismatch = plan_mismatch(entity, declared, probe)
    # the derived columns are declared (through partitioning), not input columns
    mismatch.report["declared_columns_count"] += len(derived)
    if mismatch.rejected or mismatch.aborted:
        plan.prechecked.add(uri)
        raw = _copy_raw(plan, path, "abort" if mismatch.aborted else "reject", file.source_name)  # fmt: skip
        plan.to_archive.append(file)
        return file_report(entity, uri, 0, 0, [], mismatch, raw), []

    rows, bad_total, forced_total = 0, 0, 0
    masks: dict[tuple[str, str, str, PolicySeverity, tuple[str, ...]], list[pl.Series]] = {}  # fmt: skip
    accepted: list[pl.DataFrame | Path] = []
    rejected: list[pl.DataFrame] = []
    spilled_rejected: list[Path] = []  # a Parquet rejected sink spills every chunk
    # the rejected rows' errors, reported only when the file aborts
    failed_rows: list[tuple[int, str]] = []
    warned_rows: list[tuple[int, str]] = []
    aborted = False
    try:
        for offset, raw_df, ragged in chain(first, chunks):
            read = [RowCheck("csv_read_error", "", RAGGED_MESSAGE, ragged, rule_level(entity, "csv_read_error"))] if ragged is not None and ragged.any() else []  # fmt: skip
            typed, pre_cast, checks = _typed(plan, raw_df, mismatch, derived, read)
            good, bad, warned = split_rows(
                typed, checks, plan.formatter, plan.sources, pre_cast, plan.out_map
            )
            bad = bad.with_columns(pl.col(ROW_INDEX) + offset)
            aborted = aborted or any(c.severity == "abort" and c.mask.any() for c in checks)  # fmt: skip
            rows += typed.height
            bad_total += bad.height
            for c in checks:
                masks.setdefault((c.rule, c.column, c.message, c.severity, c.key), []).append(c.mask)  # fmt: skip
            failed_rows += zip(bad[ROW_INDEX].to_list(), bad[ERRORS].to_list(), strict=True)  # fmt: skip
            warned_rows += zip((i + offset for i in warned[ROW_INDEX].to_list()), warned[ERRORS].to_list(), strict=True)  # fmt: skip
            # NULL never matches in the MERGE's ON, so a null key would be inserted again on every run
            ambiguous = [c.mask for c in checks if (c.rule == "unique" and c.column == plan.merge_key and c.severity == "warn") or (c.rule == "not_null" and c.column in plan.merge_columns)]  # fmt: skip
            forced = pl.select(pl.any_horizontal(ambiguous)).to_series() if ambiguous else None  # fmt: skip
            if forced is not None:
                # aligned with `good`: the rows no reject-level check removed
                forced = forced.fill_null(False)
                if plan.required_columns:  # a null in one of these must reach the writer, whatever else the row holds
                    forced &= ~pl.select(pl.any_horizontal(typed[c].is_null() for c in plan.required_columns)).to_series()  # fmt: skip
                rejects = reject_mask(checks, typed.height)
                # the forced rows go to the rejected sink with their errors, as a reject-level row does
                sunk = pre_cast.with_columns(pl.int_range(pl.len(), dtype=pl.UInt64).alias(ROW_INDEX), error_column(typed.height, checks, plan.formatter, plan.sources, plan.out_map)).filter(forced & ~rejects)  # fmt: skip
                if entity.sink.rejected is not None:  # warn alone does not require one
                    bad = pl.concat(
                        [bad, sunk.with_columns(pl.col(ROW_INDEX) + offset)]
                    )
                forced = forced.filter(~rejects)
                forced_total += int(forced.sum())
                good = good.filter(~forced)
            if accepted:
                good.write_ipc(spilled := spill / f"{len(accepted)}.ipc")
                accepted.append(spilled)
            else:
                accepted.append(good)
            if not aborted and bad.height:
                if _raw_rejected(plan):
                    bad.write_ipc(spilled := spill / f"rejected-{len(plan.rejected_spills) + len(spilled_rejected)}.ipc")  # fmt: skip
                    spilled_rejected.append(spilled)
                else:
                    rejected.append(bad)
    except FloeIoError as err:
        return failed(err, mismatch)

    merged = [RowCheck(r, c, m, pl.concat(s), v, k) for (r, c, m, v, k), s in masks.items()]  # fmt: skip
    least = entity.policy.min_rows_per_file
    if least is not None and rows < least:
        level = rule_level(entity, "min_rows_per_file")
        merged.append(RowCheck("min_rows_per_file", "", "", pl.Series([True]), level))
        aborted = aborted or level == "abort"
        if level == "reject" and not aborted:
            plan.tracker.restore(keys)  # rejected whole: no keys stay behind
            plan.to_archive.append(file)
            raw = _copy_raw(plan, path, "reject", file.source_name)
            return file_report(entity, uri, rows, bad_total, merged, mismatch, raw), []
    rejected_path = errors_path = None
    if (
        (bad_total or (forced_total and entity.sink.rejected))
        and not aborted
        and plan.rejected_table is not None
    ):
        plan.rejected_spills += [
            (p, uri) for p in spilled_rejected
        ]  # one commit for the run
        rejected_path = _rejected(plan, "reject")[0].rstrip("/")
    elif (bad_total or (forced_total and entity.sink.rejected)) and not aborted:
        target, client = _rejected(plan, "reject")
        key = input_hash(
            entity, [file]
        )  # per file, so a retry that claims a larger set overwrites the dead run's parts
        with sink_write(plan, "rejected", "rejected_write_ms"):
            if _parquet_rejected(plan):
                frames = (output(plan, unspill(p)).with_columns(source_columns(plan, uri)) for p in spilled_rejected)  # fmt: skip
                written = f"{target.rstrip('/')}/rows"  # apart from the raw copies in the rejected directory; a file can have many parts  # fmt: skip
                write_rejected_parquet(
                    frames, client, written, "append", key
                )  # always append, whatever the write_mode
            else:
                written = write_rejected(output(plan, pl.concat(rejected)).with_columns(source_columns(plan, uri)), client, target, "append", key)  # fmt: skip
        rejected_path = written.removeprefix("local://")
    elif aborted:
        rejected_path = _copy_raw(plan, path, "abort", file.source_name)
    # the rows accepted with warnings; an aborted file accepts none, so it lists every failing row
    errors = sorted(failed_rows + warned_rows) if aborted else warned_rows
    if errors and entity.sink.rejected:
        errors_path = _error_report(plan, file.source_stem, errors, "abort" if aborted else "warn")  # fmt: skip
    plan.to_archive.append(file)
    out = file_report(entity, uri, rows, bad_total, merged, mismatch, rejected_path, None, errors_path, forced_total)  # fmt: skip
    plan.forced += forced_total
    return out, [] if out["status"] == "aborted" else _replay(plan, accepted)
