"""Databricks runner adapter for airflow-floe."""

from __future__ import annotations

import time
from collections.abc import Callable
from functools import partial
from typing import Any

from .databricks_client import (
    DatabricksJobsClient,
    DatabricksJobSpec,
    RequestsHttpClient,
    extract_oauth_ref,
    render_job_name,
    resolve_env_name,
    resolve_oauth_token,
)
from .manifest import ManifestRunnerDefinition


def run_databricks_job(
    *,
    cmd_args: list[str],
    runner: ManifestRunnerDefinition,
    entities: list[str] | None,
    on_started: Callable[[Callable[[], None]], None] | None = None,
) -> dict[str, Any]:
    """`on_started` receives a callback that cancels the run, for Airflow's `on_kill`."""
    workspace_url = runner.workspace_url
    existing_cluster_id = runner.existing_cluster_id
    config_uri = runner.config_uri
    python_file_uri = runner.python_file_uri
    if not workspace_url or not existing_cluster_id or not config_uri or not python_file_uri:
        raise ValueError(
            "databricks_job runner requires workspace_url, existing_cluster_id, config_uri and python_file_uri"
        )

    oauth_token = resolve_oauth_token(extract_oauth_ref(runner.auth))
    domain = _resolve_domain(entities)
    env_name = resolve_env_name(runner.env_parameters)
    job_name = render_job_name(runner.job_name or "floe-{domain}-{env}", domain=domain, env=env_name)

    client = DatabricksJobsClient(
        http_client=RequestsHttpClient(),
        workspace_url=workspace_url,
        oauth_bearer_token=oauth_token,
    )

    spec = DatabricksJobSpec(
        workspace_url=workspace_url,
        existing_cluster_id=existing_cluster_id,
        python_file_uri=python_file_uri,
        job_name=job_name,
        parameters=list(cmd_args),
        poll_interval_seconds=runner.poll_interval_seconds or 10,
        timeout_seconds=runner.timeout_seconds or 3600,
    )
    job_id: int | None = None
    run_id: int | None = None
    try:
        job_id = client.ensure_domain_job(spec)
        run_id = client.run_now(job_id=job_id, parameters=spec.parameters)
        if on_started is not None:
            on_started(partial(client.cancel_run, run_id))
        try:
            terminal = client.poll_run_to_terminal(
                run_id=run_id,
                poll_interval_seconds=spec.poll_interval_seconds,
                timeout_seconds=spec.timeout_seconds,
            )
        except BaseException:
            # an interrupt, an error or the poll timeout leaves a run nobody watches: it would keep writing
            client.cancel_run(run_id)
            raise
    except TimeoutError as exc:
        return _infra_failure_payload(
            status="timeout",
            failure_reason=str(exc),
            workspace_url=workspace_url,
            config_uri=config_uri,
            run_id=run_id,
            job_id=job_id,
            error_type="timeout",
            entities=entities,
        )
    except Exception as exc:  # noqa: BLE001
        return _infra_failure_payload(
            status="failed",
            failure_reason=str(exc) or exc.__class__.__name__,
            workspace_url=workspace_url,
            config_uri=config_uri,
            run_id=run_id,
            job_id=job_id,
            error_type=exc.__class__.__name__,
            entities=entities,
        )
    status = _map_databricks_status(
        life_cycle_state=terminal.state,
        result_state=terminal.result_state,
    )
    failure_reason = _resolve_failure_reason(
        status=status,
        result_state=terminal.result_state,
        state_message=terminal.state_message,
    )

    backend_metadata = _backend_metadata(
        workspace_url=workspace_url,
        run_id=run_id,
        job_id=job_id,
        life_cycle_state=terminal.state,
        result_state=terminal.result_state,
        state_message=terminal.state_message,
        run_page_url=terminal.run_page_url,
    )

    payload: dict[str, Any] = {
        "schema": "floe.airflow.run.v1",
        "run_id": str(run_id) if run_id is not None else "",
        "status": status,
        "exit_code": 0 if status == "success" else 1,
        # unknown here, not 0: the counts are in the Databricks run's own log
        "files": None,
        "rows": None,
        "accepted": None,
        "rejected": None,
        "warnings": None,
        "errors": None,
        "summary_uri": None,
        "config_uri": config_uri,
        "floe_log_schema": "floe.log.v1",
        "finished_at_ts_ms": int(time.time() * 1000),
        "backend_type": "databricks",
        "backend_run_id": run_id,
        "backend_status": terminal.result_state or terminal.state,
        "backend_metadata": backend_metadata,
    }
    if failure_reason:
        payload["failure_reason"] = failure_reason
    if entities and len(entities) == 1:
        payload["entity"] = entities[0]
    return payload


def _resolve_domain(entities: list[str] | None) -> str:
    if not entities:
        return "default"
    dotted = [entity for entity in entities if entity and "." in entity]
    if not dotted:
        return "default"
    domains = {entity.split(".", 1)[0] for entity in dotted}
    if len(domains) > 1:
        raise ValueError(
            f"databricks_job runner expects entities from one domain per run; got domains: {sorted(domains)}"
        )
    return next(iter(domains), "default")


def _backend_metadata(
    *,
    workspace_url: str,
    run_id: int | None,
    job_id: int | None,
    life_cycle_state: str | None,
    result_state: str | None,
    state_message: str | None,
    run_page_url: str | None,
    error_type: str | None = None,
) -> dict[str, Any]:
    return {
        "backend_type": "databricks",
        "backend_run_id": run_id,
        "workspace_url": workspace_url,
        "job_id": job_id,
        "life_cycle_state": life_cycle_state,
        "result_state": result_state,
        "state_message": state_message,
        "run_page_url": run_page_url,
        "error_type": error_type,
    }


def _infra_failure_payload(
    *,
    status: str,
    failure_reason: str,
    workspace_url: str,
    config_uri: str,
    run_id: int | None,
    job_id: int | None,
    error_type: str,
    entities: list[str] | None,
) -> dict[str, Any]:
    backend_metadata = _backend_metadata(
        workspace_url=workspace_url,
        run_id=run_id,
        job_id=job_id,
        life_cycle_state=None,
        result_state=None,
        state_message=failure_reason,
        run_page_url=None,
        error_type=error_type,
    )
    payload: dict[str, Any] = {
        "schema": "floe.airflow.run.v1",
        "run_id": str(run_id) if run_id is not None else "",
        "status": status,
        "exit_code": 1,
        "files": None,
        "rows": None,
        "accepted": None,
        "rejected": None,
        "warnings": None,
        "errors": None,
        "summary_uri": None,
        "config_uri": config_uri,
        "floe_log_schema": "floe.log.v1",
        "finished_at_ts_ms": int(time.time() * 1000),
        "backend_type": "databricks",
        "backend_run_id": run_id,
        "backend_status": None,
        "failure_reason": failure_reason,
        "backend_metadata": backend_metadata,
    }
    if entities and len(entities) == 1:
        payload["entity"] = entities[0]
    return payload


def _map_databricks_status(*, life_cycle_state: str | None, result_state: str | None) -> str:
    normalized_result = (result_state or "").strip().upper()
    normalized_lifecycle = (life_cycle_state or "").strip().upper()

    if normalized_result == "SUCCESS":
        return "success"
    if normalized_result == "TIMEDOUT":
        return "timeout"
    if normalized_result in {"CANCELED", "CANCELLED"}:
        return "canceled"
    if normalized_result:
        return "failed"

    if normalized_lifecycle == "SKIPPED":
        return "canceled"
    return "failed"


def _resolve_failure_reason(*, status: str, result_state: str | None, state_message: str | None) -> str | None:
    if status == "success":
        return None
    if state_message:
        return state_message
    if result_state:
        return str(result_state)
    return None
