"""Databricks runner adapter for dagster-floe."""

from __future__ import annotations

from .databricks_client import (
    DatabricksJobsClient,
    DatabricksJobSpec,
    RequestsHttpClient,
    extract_oauth_ref,
    render_job_name,
    resolve_env_name,
    resolve_oauth_token,
    run_failure_reason,
    run_metadata,
    run_status,
)
from .k8s_status import STATUS_FAILED, STATUS_SUCCEEDED, STATUS_TIMEOUT
from .manifest_model import ManifestRunnerDefinition
from .runner import RunResult


def run_databricks_job(
    cmd_args: list[str],
    *,
    entity: str,
    runner: ManifestRunnerDefinition,
    client: DatabricksJobsClient | None = None,
    dagster_run_id: str | None = None,
    dagster_job_name: str | None = None,
) -> RunResult:
    workspace_url = runner.workspace_url
    existing_cluster_id = runner.existing_cluster_id
    config_uri = runner.config_uri
    python_file_uri = runner.python_file_uri
    if not workspace_url or not existing_cluster_id or not config_uri or not python_file_uri:
        raise ValueError(
            "databricks_job runner requires workspace_url, existing_cluster_id, config_uri and python_file_uri"
        )

    oauth_token = resolve_oauth_token(extract_oauth_ref(runner.auth))
    domain = _resolve_domain(entity)
    env_name = resolve_env_name(runner.env_parameters)

    dbx_client = client or DatabricksJobsClient(
        http_client=RequestsHttpClient(),
        workspace_url=workspace_url,
        oauth_bearer_token=oauth_token,
    )
    spec = DatabricksJobSpec(
        workspace_url=workspace_url,
        existing_cluster_id=existing_cluster_id,
        python_file_uri=python_file_uri,
        job_name=render_job_name(runner.job_name or "floe-{domain}-{env}", domain=domain, env=env_name),
        parameters=[*cmd_args, *_parent_env_args(dagster_run_id, dagster_job_name)],
        poll_interval_seconds=runner.poll_interval_seconds or 10,
        timeout_seconds=runner.timeout_seconds or 3600,
    )

    job_id: int | None = None
    run_id: int | None = None
    try:
        job_id = dbx_client.ensure_domain_job(spec)
        run_id = dbx_client.run_now(job_id=job_id, parameters=spec.parameters)
        try:
            terminal = dbx_client.poll_run_to_terminal(
                run_id=run_id,
                poll_interval_seconds=spec.poll_interval_seconds,
                timeout_seconds=spec.timeout_seconds,
            )
        except BaseException:
            # an interrupt, an error or the poll timeout leaves a run nobody watches: it would keep writing
            dbx_client.cancel_run(run_id)
            raise
    except TimeoutError as exc:
        return _infra_failure_result(
            status=STATUS_TIMEOUT,
            failure_reason=str(exc),
            stderr=str(exc),
            workspace_url=workspace_url,
            job_id=job_id,
            run_id=run_id,
            error_type="timeout",
        )
    except Exception as exc:  # noqa: BLE001
        return _infra_failure_result(
            status=STATUS_FAILED,
            failure_reason=str(exc) or exc.__class__.__name__,
            stderr=str(exc),
            workspace_url=workspace_url,
            job_id=job_id,
            run_id=run_id,
            error_type=exc.__class__.__name__,
        )

    status = run_status(terminal)
    backend_metadata = run_metadata(workspace_url=workspace_url, job_id=job_id, run_id=run_id, run=terminal)

    if status != STATUS_SUCCEEDED:
        return RunResult(
            stdout="",
            stderr=terminal.state_message or "Databricks run failed",
            exit_code=1,
            status=status,
            failure_reason=run_failure_reason(terminal),
            backend_metadata=backend_metadata,
        )

    return RunResult(
        stdout="",
        stderr="",
        exit_code=0,
        status=status,
        failure_reason=None,
        backend_metadata=backend_metadata,
    )


def _parent_env_args(dagster_run_id: str | None, dagster_job_name: str | None) -> list[str]:
    """`floe run --env` flags for the lineage parent: the task gets no per-run environment on an existing cluster."""
    pairs = {"DAGSTER_RUN_ID": dagster_run_id, "DAGSTER_JOB_NAME": dagster_job_name}
    return [arg for key, value in pairs.items() if value for arg in ("--env", f"{key}={value}")]


def _resolve_domain(entity: str) -> str:
    if not entity or "." not in entity:
        return "default"
    return entity.split(".", 1)[0]


def _infra_failure_result(
    *,
    status: str,
    failure_reason: str,
    stderr: str,
    workspace_url: str,
    job_id: int | None,
    run_id: int | None,
    error_type: str,
) -> RunResult:
    backend_metadata = run_metadata(
        workspace_url=workspace_url, job_id=job_id, run_id=run_id, error=failure_reason, error_type=error_type
    )
    return RunResult(
        stdout="",
        stderr=stderr,
        exit_code=1,
        status=status,
        failure_reason=failure_reason,
        backend_metadata=backend_metadata,
    )
