"""Databricks Jobs API client abstraction for connector runtimes.

Primary auth model: service principal OAuth bearer token supplied by caller.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import urlencode

_log = logging.getLogger(__name__)

# Bumped whenever floe materially changes the job-settings shape it produces.
# Stored on the Databricks job as a tag so we can detect drift without comparing
# server-normalized payloads (which trigger spurious resets every run).
FLOE_SETTINGS_VERSION = "2"

_FIND_JOB_MAX_PAGES = 200
# Databricks rejects run-now `python_params` whose JSON is over this size or not ASCII.
_PYTHON_PARAMS_MAX_BYTES = 10_000


class HttpClient(Protocol):
    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout_seconds: int | None = None,
    ) -> dict[str, Any]: ...


@dataclass(frozen=True)
class DatabricksJobSpec:
    workspace_url: str
    existing_cluster_id: str
    python_file_uri: str
    job_name: str
    parameters: list[str]
    poll_interval_seconds: int = 10
    timeout_seconds: int = 3600


@dataclass(frozen=True)
class DatabricksRunResult:
    run_id: int
    state: str
    result_state: str | None
    state_message: str | None
    run_page_url: str | None


class DatabricksJobsClient:
    def __init__(
        self,
        *,
        http_client: HttpClient,
        workspace_url: str,
        oauth_bearer_token: str,
    ) -> None:
        self._http = http_client
        self._workspace_url = workspace_url.rstrip("/")
        self._headers = {
            "Authorization": f"Bearer {oauth_bearer_token}",
            "Content-Type": "application/json",
        }

    def ensure_domain_job(self, spec: DatabricksJobSpec) -> int:
        expected = self._build_job_settings(spec)
        expected_marker = expected["tags"]["floe_settings_version"]

        existing = self._find_job_by_name(spec.job_name)
        if existing is None:
            created = self._call(
                "POST",
                "/api/2.1/jobs/create",
                {"name": spec.job_name, **expected},
            )
            return int(created["job_id"])

        job_id = int(existing["job_id"])
        current_marker = (existing.get("settings") or {}).get("tags", {}).get("floe_settings_version")
        if current_marker != expected_marker:
            self._call(
                "POST",
                "/api/2.1/jobs/reset",
                {"job_id": job_id, "new_settings": {"name": spec.job_name, **expected}},
            )
        return job_id

    def run_now(self, *, job_id: int, parameters: list[str]) -> int:
        # NOTE: Per-run env vars are intentionally not sent here. Databricks
        # `job_parameters` are not surfaced as OS env or argv to a
        # `spark_python_task`. Per-run inputs (entity, run id, etc.) are the
        # task argv, sent as `python_params`: they override the argv stored on
        # the job, which belongs to the run that created it.
        # The stored argv is never a fallback: it would run another run's entities.
        non_ascii = [param for param in parameters if not param.isascii()]
        if non_ascii:
            raise ValueError(f"databricks_job run-now accepts only ASCII arguments; got non-ASCII {non_ascii[0]!r}")
        size = len(json.dumps(parameters))
        if size > _PYTHON_PARAMS_MAX_BYTES:
            raise ValueError(
                f"databricks_job run-now arguments are {size} bytes, over the {_PYTHON_PARAMS_MAX_BYTES} bytes "
                "Databricks allows; select fewer entities per run"
            )
        response = self._call(
            "POST",
            "/api/2.1/jobs/run-now",
            {"job_id": job_id, "python_params": list(parameters)},
        )
        return int(response["run_id"])

    def poll_run_to_terminal(
        self,
        *,
        run_id: int,
        poll_interval_seconds: int,
        timeout_seconds: int,
    ) -> DatabricksRunResult:
        deadline = time.monotonic() + timeout_seconds
        while True:
            try:
                run = self._call("GET", "/api/2.1/jobs/runs/get", {"run_id": run_id})
            except OSError as exc:  # any `requests` error; one with a response is an HTTP status
                # one failed read says nothing about the run: failing here would cancel a healthy one
                status = getattr(getattr(exc, "response", None), "status_code", None)
                refused = status is not None and status != 429 and status < 500
                if refused or time.monotonic() >= deadline:
                    raise
                _log.warning("retrying the status read of Databricks run %s: %s", run_id, exc)
                time.sleep(max(1, poll_interval_seconds))
                continue
            state = run.get("state") or {}
            life_cycle_state = str(state.get("life_cycle_state") or "")
            result_state = state.get("result_state")
            state_message = state.get("state_message")
            if life_cycle_state in {"TERMINATED", "INTERNAL_ERROR", "SKIPPED"}:
                return DatabricksRunResult(
                    run_id=run_id,
                    state=life_cycle_state,
                    result_state=result_state,
                    state_message=state_message,
                    run_page_url=run.get("run_page_url"),
                )
            if time.monotonic() >= deadline:
                raise TimeoutError(f"databricks run {run_id} did not reach terminal state within {timeout_seconds}s")
            time.sleep(max(1, poll_interval_seconds))

    def cancel_run(self, run_id: int) -> None:
        """Best effort: a failure is logged and must not mask the error being raised."""
        try:
            self._call("POST", "/api/2.1/jobs/runs/cancel", {"run_id": run_id})
        except Exception:  # noqa: BLE001 -- whatever refused the cancel, the caller's own error is the one to report
            _log.warning("could not cancel Databricks run %s", run_id, exc_info=True)

    def _find_job_by_name(self, job_name: str) -> dict[str, Any] | None:
        limit = 25
        offset = 0
        page_token: str | None = None
        for _ in range(_FIND_JOB_MAX_PAGES):
            params: dict[str, Any] = {"name": job_name, "limit": limit}
            if page_token:
                params["page_token"] = page_token
            else:
                params["offset"] = offset

            response = self._call("GET", "/api/2.1/jobs/list", params)
            for item in response.get("jobs", []):
                settings = item.get("settings") or {}
                if settings.get("name") == job_name:
                    return item

            next_token = response.get("next_page_token")
            has_more = bool(response.get("has_more"))
            if isinstance(next_token, str) and next_token:
                page_token = next_token
                continue
            if has_more:
                offset += limit
                continue
            return None
        raise RuntimeError(
            f"databricks jobs/list pagination exceeded {_FIND_JOB_MAX_PAGES} pages "
            f"while searching for job_name={job_name!r}"
        )

    def _build_job_settings(self, spec: DatabricksJobSpec) -> dict[str, Any]:
        spark_python_task = {
            "python_file": spec.python_file_uri,
            "parameters": list(spec.parameters),
        }
        task = {
            "task_key": "floe_main",
            "existing_cluster_id": spec.existing_cluster_id,
            "spark_python_task": spark_python_task,
        }
        return {
            "max_concurrent_runs": 1,
            # Queue a run triggered while one is active: without it, Jobs API 2.1 skips it.
            "queue": {"enabled": True},
            "tasks": [task],
            "tags": {
                "managed_by": "floe",
                "runner_type": "databricks_job",
                "floe_settings_version": FLOE_SETTINGS_VERSION,
            },
        }

    def _call(self, method: str, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        url = f"{self._workspace_url}{path}"
        if method == "GET":
            query = urlencode(payload, doseq=True)
            url = f"{url}?{query}" if query else url
            return self._http.request(method, url, headers=self._headers)
        return self._http.request(method, url, headers=self._headers, json_body=payload)
