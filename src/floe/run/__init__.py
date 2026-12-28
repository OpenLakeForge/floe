"""A run: entity selection, run context, entities in config order or in parallel threads (`workers` > 1), dry run, full refresh, events."""

import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.util import find_spec
from pathlib import Path
from typing import Any, cast

from floe.checks.rows import Formatter
from floe.config.project import RootConfig
from floe.config.types import EntityConfig
from floe.errors import FloeConfigError, FloeError
from floe.report.entity import serialize
from floe.report.summary import (
    build_failure,
    build_summary,
    dagster_parent,
    entity_outcome,
    id_path,
    run_dir,
    run_domain,
    write_entity_report,
    write_summary,
)
from floe.run.entity import EntityRun, run_entity
from floe.run.events import Emitter, Observer
from floe.run.parallel import exclusive_keys, run_parallel
from floe.run.sources import list_source, resolve_source
from floe.storage.inputs import ResolvedInputs
from floe.storage.paths import normalize_local_path
from floe.storage.resolve import clear_storage_clients, resolve_path, storage_client
from floe.storage.types import StorageClient


@dataclass(frozen=True)
class RunOutcome:
    run_id: str
    summary: dict[str, Any]
    dry_run: dict[str, list[str]] | None  # entity id -> scanned files
    report_base_path: str
    run_dir: str  # `<report>/<domain>/run_<id>` for a single-domain run
    entity_reports: list[dict[str, Any]]


def select_entities(root: RootConfig, selectors: Sequence[str]) -> list[EntityConfig]:
    """Config order; a selector is an entity id, else a name."""
    if not selectors:
        return list(root.entities)
    picked: set[int] = set()
    missing: list[str] = []
    for sel in selectors:
        hits = [i for i, e in enumerate(root.entities) if e.id == sel] or [
            i for i, e in enumerate(root.entities) if e.name == sel
        ]
        if len(hits) > 1:
            ids = ", ".join(root.entities[i].id for i in hits)
            raise FloeConfigError(
                f"entity {sel} is ambiguous; use one of: {ids}",
                code="config_invalid_value",
            )
        if hits:
            picked.add(hits[0])
        else:
            missing.append(sel)
    if missing:
        raise FloeConfigError(f"entities not found: {', '.join(missing)}", code="config_unknown_reference")
    return [e for i, e in enumerate(root.entities) if i in picked]


def domain_entities(root: RootConfig, domains: Sequence[str]) -> list[str]:
    """Ids of the entities of these domains, as `select_entities` selectors."""
    missing = [d for d in dict.fromkeys(domains) if all(e.domain != d for e in root.entities)]
    if missing:
        raise FloeConfigError(f"domains not found: {', '.join(missing)}", code="config_unknown_reference")
    return [e.id for e in root.entities if e.domain in domains]


def _rfc3339() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _refresh(entity: EntityConfig) -> EntityConfig:
    """Full refresh: an append sink overwrites; `merge_scd1` overwrites in `run_entity`, which keeps its merge checks."""
    mode = entity.sink.write_mode
    if mode == "merge_scd2":
        raise FloeConfigError(
            f"entity '{entity.name}': --full-refresh is not supported with write_mode '{mode}': its version history cannot be rebuilt from the inputs",
            code="config_conflict",
        )
    if mode != "append":
        return entity
    return entity.model_copy(update={"sink": entity.sink.model_copy(update={"write_mode": "overwrite"})})


def _error_code(err: BaseException | None) -> dict[str, str]:
    """`error_code` for an event, only when the error carries a typed `code`."""
    code = getattr(err, "code", None)
    return {"error_code": code} if code else {}


def _finished(
    emit: Emitter,
    name: str,
    report: dict[str, Any] | None,
    err: FloeError | None = None,
    report_uri: str | None = None,
) -> None:
    """`entity_finished`; a failed entity (no report) counts zeros and carries the error's `error_code` when known, and has no `report_uri`."""
    keys = ("files", "files_skipped", "rows", "accepted", "rejected", "warnings", "errors")
    results: dict[str, int] = report["results"] if report else {}
    totals = {k: results.get(k if k == "files_skipped" else f"{k}_total", 0) for k in keys}
    status = "failed"
    if report:
        status = entity_outcome(report)[0]
    emit(
        "entity_finished",
        name=name,
        status=status,
        **totals,
        timings_ms=report["timings_ms"] if report else None,
        **_error_code(err),
        **({"report_uri": report_uri} if report_uri else {}),
    )


def _clear_clients() -> None:
    clear_storage_clients()
    if find_spec("pyiceberg"):  # no iceberg extra: no catalog was opened
        from floe.iceberg.catalog import clear_catalogs

        clear_catalogs()


def _list_inputs(
    entities: list[EntityConfig], config_dir: Path, root: RootConfig, full_refresh: bool, workers: int = 1
) -> tuple[dict[str, ResolvedInputs], dict[str, int]]:
    """Each entity's inputs and the milliseconds their listing took (for `timings_ms`), by entity id."""

    def one(e: EntityConfig) -> tuple[ResolvedInputs, int]:
        started = time.monotonic()
        found = list_source(e, config_dir, root.storages, *resolve_source(e, config_dir, root.storages), full_refresh)
        return found, int((time.monotonic() - started) * 1000)

    # `map` yields in config order, so the first failure in config order is raised
    if workers > 1 and len(entities) > 1:
        with ThreadPoolExecutor(workers, thread_name_prefix="floe-list") as pool:
            done = list(pool.map(one, entities))
    else:
        done = [one(e) for e in entities]
    ids = [e.id for e in entities]
    return dict(zip(ids, (d[0] for d in done), strict=True)), dict(zip(ids, (d[1] for d in done), strict=True))


def _write_failure(client: StorageClient, emit: Emitter, uri: str, err: BaseException, failure: dict[str, Any]) -> None:
    client.write(uri, serialize(failure).encode())
    emit(
        "log",
        log_level="info",
        code="run_failure_report",
        message=f"run failure report: {uri}",
        entity=None,
        input=None,
        **_error_code(err),
    )


def run(
    path: Path,
    root: RootConfig,
    *,
    run_id: str | None = None,
    entities: Sequence[str] = (),
    dry_run: bool = False,
    full_refresh: bool = False,
    observer: Observer | None = None,
    config_uri: str | None = None,
    workers: int = 1,
) -> RunOutcome:
    """Run the selected entities, writing each entity's report as it finishes. A failing entity raises: no summary, but a best-effort `run.failure.json` is written first.

    One worker runs them in config order. More run them in parallel threads (observers are called from those threads), never two on the same target; reports and summary stay in config order.
    """
    started, timer = _rfc3339(), time.monotonic()
    _clear_clients()
    selected = select_entities(root, entities)
    if full_refresh:
        selected = [_refresh(e) for e in selected]
    # a symlinked manifest or config: paths are relative to its target
    config_dir = normalize_local_path(path.resolve().parent)
    # a remote manifest is reported as typed
    config = config_uri or str(normalize_local_path(path))
    report_uri, report_storage = resolve_path(
        root.storages, config_dir, root.report.storage, root.report.path, "report.storage"
    )
    report_path = report_uri.removeprefix("local://")
    run_id = run_id or started.replace(":", "-")
    domain = run_domain(selected)
    run_path = run_dir(report_path, run_id, domain)

    def summarize(reports: list[tuple[str, dict[str, Any]]], duration_ms: int) -> dict[str, Any]:
        return build_summary(
            root.version,
            reports,
            run_id=run_id,
            started_at=started,
            finished_at=_rfc3339(),
            duration_ms=duration_ms,
            config_path=config,
            report_path=report_path,
            metadata=root.metadata,
            domain=domain,
            local=root.local,
        )

    if dry_run:  # no events, no reports; the inputs are only listed
        listed, _ = _list_inputs(selected, config_dir, root, full_refresh)
        scanned = {i: [f.source_uri for f in found.files] for i, found in listed.items()}
        summary = summarize([], 0)
        summary["report"]["report_file"] = "disabled (dry-run)"
        return RunOutcome(run_id, summary, scanned, report_path, run_path, [])
    emit = Emitter(observer, run_id)
    formatter = cast(Formatter, root.report.formatter or "json")  # validated with the config

    # entity id -> state for `run.failure.json`; "unknown" until its outcome is proven
    states = dict.fromkeys((e.id for e in selected), "not_started")
    sinks = {e.id: {"rejected": "not_started", "accepted": "not_started"} for e in selected}

    def one(entity: EntityConfig) -> EntityRun:
        emit("entity_started", name=entity.id)
        try:
            return run_entity(
                entity,
                config_dir,
                root.version,
                formatter,
                root.storages,
                emit,
                full_refresh,
                root.catalogs,
                listed.get(entity.id),
                sinks[entity.id],
            )
        except FloeError as err:
            states[entity.id] = "failed"
            _finished(emit, entity.id, None, err)
            raise

    client = storage_client(report_storage)

    def finish(e: EntityConfig) -> dict[str, Any]:
        states[e.id] = "unknown"
        report = one(e).report
        if e.id in listing_ms:  # listed ahead of the entity; else `run_entity` timed its own listing
            report["timings_ms"]["list_ms"] = listing_ms[e.id]
        write_entity_report(run_path, id_path(e), report, client)
        states[e.id] = "completed"
        _finished(emit, e.id, report, report_uri=f"{run_path}/{id_path(e)}/run.json")
        return report

    emit("run_started", config=config, report_base=report_path, **dagster_parent())
    # a policy abort fails only its entity; a FloeError still stops the run
    try:
        # every entity's inputs are resolved before the first entity_started; run_entity reuses them
        # a full refresh may rebuild from the archive alone, so run_entity decides
        to_list = [
            e for e in selected if not (full_refresh and e.sink.archive and e.incremental_mode in ("none", "archive"))
        ]
        listed, listing_ms = _list_inputs(to_list, config_dir, root, full_refresh, workers)

        if workers > 1 and len(selected) > 1:
            keys = [exclusive_keys(e, config_dir, root.storages, root.catalogs) for e in selected]
            done = run_parallel(selected, keys, workers, finish)
        else:
            done = [finish(e) for e in selected]
        reports = [(id_path(e), r) for e, r in zip(selected, done, strict=True)]
        summary = summarize(reports, int((time.monotonic() - timer) * 1000))
        writing = time.monotonic()
        write_summary(summary, client)
        report_write_ms = int((time.monotonic() - writing) * 1000)
    # an interrupt too (BaseException): its running entities are left "unknown"
    except BaseException as err:
        # best effort: the original error wins, so a failing write is dropped
        with suppress(Exception):
            failure = build_failure(
                root.version,
                err,
                [(e, states[e.id]) for e in selected],
                run_id=run_id,
                started_at=started,
                failed_at=_rfc3339(),
                duration_ms=int((time.monotonic() - timer) * 1000),
                report_path=report_path,
                domain=domain,
                sinks=sinks,
            )
            _write_failure(client, emit, f"{run_path}/run.failure.json", err, failure)
        raise
    r, t = summary["run"], summary["results"]
    emit(
        "run_finished",
        status=r["status"],
        exit_code=r["exit_code"],
        files=t["files_total"],
        files_skipped=t["files_skipped"],
        rows=t["rows_total"],
        accepted=t["accepted_total"],
        rejected=t["rejected_total"],
        warnings=t["warnings_total"],
        errors=t["errors_total"],
        summary_uri=summary["report"]["report_file"],
        report_base=report_path,
        report_write_ms=report_write_ms,
        entity_report_uris={e["name"]: e["report_file"] for e in summary["entities"]},
    )
    return RunOutcome(run_id, summary, None, report_path, run_path, [r for _, r in reports])
