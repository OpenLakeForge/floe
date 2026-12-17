"""Run `run.summary.json`, run status and exit code, report layout."""

import os
from collections.abc import Mapping, Sequence
from typing import Any

from floe import __version__
from floe.config.project import ProjectMetadata
from floe.config.types import EntityConfig, min_rows_level
from floe.report.entity import serialize
from floe.storage.types import StorageClient

_TOTALS = ("files_total", "files_skipped", "rows_total", "accepted_total",
           "rejected_total", "warnings_total", "errors_total")  # fmt: skip


def dagster_parent() -> dict[str, str]:
    """The Dagster parent run and job from the variables dagster-floe's runners set; an unset one is left out."""
    names = {"DAGSTER_RUN_ID": "dagster_run_id", "DAGSTER_JOB_NAME": "dagster_job_name"}  # fmt: skip
    return {key: v for var, key in names.items() if (v := os.environ.get(var))}


def id_path(entity: EntityConfig) -> str:
    """Report sub-directory of an entity: `<domain>/<name>` when the id is qualified."""
    if entity.domain and entity.id != entity.name:
        return f"{entity.domain}/{entity.name}"
    return entity.id


def run_domain(entities: Sequence[EntityConfig]) -> str | None:
    """The domain every entity of the run belongs to, else None; a pre-0.3 domain that is no safe directory name (`..`, `a/b`) is None too."""
    domains = {e.domain for e in entities}
    domain = domains.pop() if len(domains) == 1 else None
    return domain if domain and not any(c in domain for c in "./\\") else None


def run_dir(report_path: str, run_id: str, domain: str | None) -> str:
    """`<report>/<domain>/run_<id>` for a single-domain run, else `<report>/run_<id>`."""
    return "/".join([report_path.rstrip("/"), *([domain] if domain else []), f"run_{run_id}"])  # fmt: skip


def run_outcome(file_statuses: Sequence[str], warnings: int = 0) -> tuple[str, int]:
    """The run outcome, upgraded for warnings (or an entity `success_with_warnings`): (status, exit code)."""
    if "failed" in file_statuses:
        return "failed", 1
    if "aborted" in file_statuses:
        return "aborted", 2
    if "rejected" in file_statuses:
        return "rejected", 0
    warned = warnings or "success_with_warnings" in file_statuses
    return ("success_with_warnings" if warned else "success"), 0


def entity_outcome(report: dict[str, Any]) -> tuple[str, int]:
    """`run_outcome` of one entity report; a rejection rate over `policy.max_rejection_rate` aborts it, as does a
    `policy.min_rows` violation at abort (at warn it only warns)."""
    statuses = [f["status"] for f in report["files"]]
    policy = report["policy"]
    if policy.get("max_rejection_rate_exceeded"):
        statuses.append("aborted")
    if policy.get("min_rows_violated"):
        level = min_rows_level(policy["severity"], policy.get("rule_severity"))
        statuses.append("aborted" if level == "abort" else "success_with_warnings")
    return run_outcome(statuses, report["results"]["warnings_total"])


def build_summary(
    version: str,
    reports: Sequence[tuple[str, dict[str, Any]]],
    *,
    run_id: str,
    started_at: str,
    finished_at: str,
    duration_ms: int,
    config_path: str,
    report_path: str,
    metadata: ProjectMetadata | None = None,
    domain: str | None = None,
    local: list[str] | None = None,
) -> dict[str, Any]:
    """`reports` are the entity `run.json` dicts in run order, each with its `id_path`; `domain` is the run's one domain; `local` the settings `--local` dropped."""
    run_path = run_dir(report_path, run_id, domain)
    totals = {k: sum(r["results"][k] for _, r in reports) for k in _TOTALS}
    outcomes = [entity_outcome(r) for _, r in reports]
    status, exit_code = run_outcome([s for s, _ in outcomes], totals["warnings_total"])
    entities = [
        {
            "name": r["entity"]["name"],
            "status": outcome[0],
            "results": r["results"],
            "report_file": f"{run_path}/{path}/run.json",
        }
        for (path, r), outcome in zip(reports, outcomes, strict=True)
    ]
    return {
        "spec_version": version,
        "tool": {"name": "floe", "version": __version__},
        "run": {
            "run_id": run_id,
        }
        | ({"domain": domain} if domain else {})
        | {
            "started_at": started_at,
            "finished_at": finished_at,
            "duration_ms": duration_ms,
            "status": status,
            "exit_code": exit_code,
        },
        "config": {"path": config_path, "version": version}
        | ({"metadata": metadata.model_dump(exclude_none=True)} if metadata else {}),
        "report": {"path": report_path, "report_file": f"{run_path}/run.summary.json"},
        "results": totals,
        "entities": entities,
    } | ({"local": {"dropped": local}} if local is not None else {})


def _claim(claim: Mapping[str, str]) -> dict[str, Any]:
    """A failed entity's sink states, and the fingerprint of the inputs it claimed (the Iceberg snapshot's `floe.input_hash`) once it had any."""
    sinks = {k: v for k, v in claim.items() if k != "input_hash"}
    return {"sinks": sinks} | ({"input_hash": claim["input_hash"]} if "input_hash" in claim else {})  # fmt: skip


def build_failure(
    version: str,
    err: BaseException,
    states: Sequence[tuple[EntityConfig, str]],
    *,
    run_id: str,
    started_at: str,
    failed_at: str,
    duration_ms: int,
    report_path: str,
    domain: str | None = None,
    sinks: Mapping[str, Mapping[str, str]] | None = None,
) -> dict[str, Any]:
    """`run.failure.json`: why a run stopped and what each selected entity (config order, with its state) had reached. No row values."""
    run_path = run_dir(report_path, run_id, domain)
    return {
        "spec_version": version,
        "tool": {"name": "floe", "version": __version__},
        "run": {"run_id": run_id}
        | ({"domain": domain} if domain else {})
        | dagster_parent()
        | {
            "started_at": started_at,
            "failed_at": failed_at,
            "duration_ms": duration_ms,
            "status": "failed",
        },
        "error": {
            "type": type(err).__name__,
            "code": getattr(err, "code", None),
            "message": str(err),
        },
        "entities": [
            {"name": e.id, "state": state}
            | (
                {"report_file": f"{run_path}/{id_path(e)}/run.json"}
                if state == "completed"
                else {}
            )
            | (_claim(sinks[e.id]) if sinks and state in ("failed", "unknown") else {})
            for e, state in states
        ],
    }


def write_reports(
    summary: dict[str, Any],
    reports: Sequence[tuple[str, dict[str, Any]]],
    client: StorageClient,
) -> None:
    """Write `<run_dir>/<id_path>/run.json` per entity, then `run.summary.json` (overwriting)."""
    summary_file = summary["report"]["report_file"]
    run_dir = summary_file.removesuffix("/run.summary.json")
    for path, report in reports:
        write_entity_report(run_dir, path, report, client)
    client.write(summary_file, serialize(summary).encode())


def write_entity_report(
    run_dir: str, path: str, report: dict[str, Any], client: StorageClient
) -> None:
    """One entity's `run.json`, written as the entity finishes."""
    client.write(f"{run_dir}/{path}/run.json", serialize(report).encode())
