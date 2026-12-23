"""Kubernetes Job runner for airflow-floe connector.

Supports runner_type=kubernetes_job from manifest runner definitions.
Builds a Kubernetes Job spec from manifest config, submits it, polls to
terminal state, and returns a normalized run payload with
backend_type=kubernetes.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import replace
from typing import Any

from .k8s_status import (
    STATUS_FAILED,
    STATUS_SUBMITTED,
    STATUS_SUCCEEDED,
    STATUS_TIMEOUT,
    extract_k8s_job_failure_reason,
    map_k8s_job_status,
)
from .manifest import ManifestRunnerDefinition

_log = logging.getLogger(__name__)

_DEFAULT_POLL_INTERVAL_S = 10
_DEFAULT_TIMEOUT_S = 3600
# each API call on the way to deleting a running Job (the reads, the delete) is bounded, so they
# stay inside Airflow's SIGTERM-to-SIGKILL delay (5 s at least) and a stalled API cannot block cleanup
_DIAGNOSTIC_TIMEOUT_S = 1
_DIAGNOSTIC_TAIL_LINES = 200
_TASK_LABEL = "floe-task"
# ponytail: covers the default 30 s pod grace period plus the runner's shutdown; an orphan with a
# longer terminationGracePeriodSeconds fails the try instead (the next try waits again). Make it a
# runner field if that ever bites.
_ORPHAN_WAIT_TIMEOUT_S = 120
_ORPHAN_POLL_INTERVAL_S = 2


def build_k8s_job_spec(  # noqa: C901 -- older than the limit, see #1679
    job_name: str,
    cmd_args: list[str],
    runner: ManifestRunnerDefinition,
    task_key: str | None = None,
) -> dict[str, Any]:
    """Build a Kubernetes Job manifest dict from manifest runner config.

    Args:
        job_name: Unique job name (used as metadata.name and pod label).
        cmd_args: Full command list built from execution contract rendering.
            Split as: cmd_args[0] = binary (container command),
            cmd_args[1:] = arguments (container args).
        runner: Runner definition supplying image, namespace, and optional
            service_account, resources, env, secrets, command/args overrides,
            timeout_seconds, and ttl_seconds_after_finished.
        task_key: Label value identifying the Airflow task instance, so a retry can find the
            Job an earlier try left behind.

    Returns:
        A dict representing the Kubernetes Job resource (batch/v1).

    Raises:
        ValueError: If required fields (image, namespace) are missing.
    """
    if not runner.image:
        raise ValueError("kubernetes_job runner requires a non-empty 'image' field")
    if not runner.namespace:
        raise ValueError("kubernetes_job runner requires a non-empty 'namespace' field")

    # Derive container command / args from execution contract, allowing
    # per-runner overrides from the manifest definition.
    container_cmd: list[str] = [cmd_args[0]] if cmd_args else []
    container_args: list[str] = list(cmd_args[1:]) if len(cmd_args) > 1 else []

    if runner.command is not None:
        container_cmd = runner.command
    if runner.args is not None:  # a prefix: replacing the list would drop the entity selection
        container_args = runner.args + container_args

    # Env vars: regular key/value first, then secret refs.
    env_vars: list[dict[str, Any]] = []
    if runner.env:
        for k, v in runner.env.items():
            env_vars.append({"name": k, "value": v})
    if runner.secrets:
        for secret_ref in runner.secrets:
            env_vars.append(
                {
                    "name": secret_ref["name"],
                    "valueFrom": {
                        "secretKeyRef": {
                            "name": secret_ref["secret_name"],
                            "key": secret_ref["key"],
                        }
                    },
                }
            )

    container: dict[str, Any] = {
        "name": "floe-runner",
        "image": runner.image,
    }
    if container_cmd:
        container["command"] = container_cmd
    if container_args:
        container["args"] = container_args
    if env_vars:
        container["env"] = env_vars

    # Requests come from cpu/memory_mb, limits only from cpu_limit/memory_limit_mb.
    res = runner.resources
    if res is not None:
        requests = {
            **({"cpu": res.cpu} if res.cpu is not None else {}),
            **({"memory": f"{res.memory_mb}Mi"} if res.memory_mb is not None else {}),
        }
        limits = {
            **({"cpu": res.cpu_limit} if res.cpu_limit is not None else {}),
            **({"memory": f"{res.memory_limit_mb}Mi"} if res.memory_limit_mb is not None else {}),
        }
        if requests or limits:
            container["resources"] = {
                **({"requests": requests} if requests else {}),
                **({"limits": limits} if limits else {}),
            }

    pod_spec: dict[str, Any] = {
        "containers": [container],
        "restartPolicy": "Never",
    }
    if runner.service_account:
        pod_spec["serviceAccountName"] = runner.service_account

    job_spec: dict[str, Any] = {
        "template": {
            "metadata": {"labels": {"app": "floe-runner", "floe-job": job_name}},
            "spec": pod_spec,
        },
        "backoffLimit": 0,
    }
    if runner.ttl_seconds_after_finished is not None:
        job_spec["ttlSecondsAfterFinished"] = runner.ttl_seconds_after_finished
    if runner.timeout_seconds is not None:
        job_spec["activeDeadlineSeconds"] = runner.timeout_seconds

    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": job_name,
            "namespace": runner.namespace,
            "labels": {"app": "floe-runner", **({_TASK_LABEL: task_key} if task_key else {})},
        },
        "spec": job_spec,
    }


def sized_for(runner: ManifestRunnerDefinition, job_name: str | None, domain: str | None) -> ManifestRunnerDefinition:
    """`job_resources[job_name]`, else `domain_resources[domain]`, replaces `resources` wholesale."""
    sized = (runner.job_resources or {}).get(job_name) if job_name else None
    if sized is None and domain:  # no domain applies to an entity Job, not even a "" entry
        sized = (runner.domain_resources or {}).get(domain)
    return replace(runner, resources=sized) if sized is not None else runner


def run_kubernetes_job(  # noqa: C901, PLR0915 -- older than the limit, see #1679
    cmd_args: list[str],
    config_path: str,
    entities: list[str] | None,
    *,
    runner: ManifestRunnerDefinition,
    jobs_api: Any = None,
    core_api: Any = None,
    on_created: Callable[[Callable[[], None]], None] | None = None,
    task_key: str | None = None,
) -> dict[str, Any]:
    """Submit a Kubernetes Job, poll until terminal, return normalized payload.

    Args:
        cmd_args: Pre-built command list from execution contract rendering
            (via FloeRunHook.build_args).
        config_path: Path to Floe config file (recorded in payload).
        entities: Entity names being run (recorded in payload when singular).
        runner: Kubernetes runner definition from manifest.
        jobs_api: Injectable BatchV1Api client for tests; auto-created if None.
        core_api: Injectable CoreV1Api client for log collection; derived from
            jobs_api if None.
        on_created: Receives a callable that deletes the Job; called before and after the create.
        task_key: Identifies the Airflow task instance; Jobs an earlier try left under it are
            deleted before the create.

    Returns:
        Normalized run payload dict with schema=floe.airflow.run.v1 and
        backend_type=kubernetes.
    """
    namespace = runner.namespace
    if not namespace:
        raise ValueError("kubernetes_job runner requires a non-empty 'namespace' field")

    job_name = _make_job_name(entities)
    job_spec = build_k8s_job_spec(job_name, cmd_args, runner, task_key)

    poll_interval = runner.poll_interval_seconds or _DEFAULT_POLL_INTERVAL_S
    timeout = runner.timeout_seconds or _DEFAULT_TIMEOUT_S

    if jobs_api is None:
        jobs_api = _make_batch_client()
    if core_api is None:
        core_api = _make_core_client(jobs_api)

    reached_final_state = False
    logs: str | None = None
    pod_ctx: dict[str, Any] = {}

    if task_key:
        _delete_earlier_tries(jobs_api, namespace, task_key)

    def delete_unless_final() -> None:  # a kill after the Job finished keeps it, as the poll does
        # delete first, no diagnostics: stalled reads (the client retries each) could outlast
        # Airflow's SIGTERM-to-SIGKILL delay and the delete would never be sent
        if not reached_final_state:
            _delete_job(jobs_api, job_name, namespace)

    # registered before the create (the name is known) so a kill while the request is in flight
    # deletes whatever the server accepts, and again after it for a kill that landed in between
    if on_created is not None:
        on_created(delete_unless_final)
    jobs_api.create_namespaced_job(namespace=namespace, body=job_spec)
    if on_created is not None:
        on_created(delete_unless_final)

    deadline = time.monotonic() + timeout
    current_status = STATUS_SUBMITTED
    last_job: Any = None

    try:
        while True:
            try:
                last_job = jobs_api.read_namespaced_job(name=job_name, namespace=namespace)
            except Exception as exc:
                # one failed read says nothing about the Job: deleting it would kill a healthy run
                if not _is_transient(exc) or time.monotonic() >= deadline:
                    raise
                _log.warning("retrying the status read of %s/%s: %s", namespace, job_name, exc)
                time.sleep(poll_interval)
                continue
            current_status = map_k8s_job_status(last_job)

            if current_status in (STATUS_SUCCEEDED, STATUS_FAILED, STATUS_TIMEOUT):
                reached_final_state = True
                break

            if time.monotonic() >= deadline:
                current_status = STATUS_TIMEOUT
                break

            time.sleep(poll_interval)

        # before any deletion: with background propagation the pod would be gone. A Job still
        # running (poll timeout) is about to be deleted, so its reads are bounded too.
        read_timeout = None if reached_final_state else _DIAGNOSTIC_TIMEOUT_S
        tail_lines = None if reached_final_state else _DIAGNOSTIC_TAIL_LINES
        logs = _collect_job_logs(core_api, job_name, namespace, read_timeout, tail_lines)
        pod_ctx = _collect_pod_context(core_api, job_name, namespace, read_timeout)
    finally:
        # a poll timeout or an error leaves a Job nobody watches: it would keep writing, and an
        # Airflow retry would start a second one on the same tables
        if not reached_final_state:
            if logs is None:  # an error left the poll: keep what the pod said before it goes
                _delete_job_keeping_its_log(core_api, jobs_api, job_name, namespace)
            else:  # the diagnostics were read before the delete: log them, the pod goes with it
                _log_stopped_job(namespace, job_name, pod_ctx, logs)
                _delete_job(jobs_api, job_name, namespace)

    # Parse Floe run_finished event from container stdout logs.
    # For failure/timeout cases the event may be absent — fall back gracefully.
    run_finished: dict[str, Any] = {}
    if logs:
        try:
            from .runtime import parse_run_finished

            run_finished = parse_run_finished(logs)
        except ValueError:  # no run_finished event: warned about below
            pass
    if reached_final_state and not run_finished:
        _log.warning(
            "no run_finished event in the log of Kubernetes Job %s/%s: its counts and summary are unknown",
            namespace,
            job_name,
        )

    run_id = run_finished.get("run_id") or job_name
    floe_status = run_finished.get("status") or current_status

    payload: dict[str, Any] = {
        "schema": "floe.airflow.run.v1",
        "run_id": run_id,
        "status": floe_status,
        "exit_code": run_finished.get("exit_code"),
        # without the event the counts are unknown, not 0
        "files": run_finished.get("files"),
        "rows": run_finished.get("rows"),
        "accepted": run_finished.get("accepted"),
        "rejected": run_finished.get("rejected"),
        "warnings": run_finished.get("warnings"),
        "errors": run_finished.get("errors"),
        "summary_uri": run_finished.get("summary_uri"),
        "config_uri": config_path,
        "floe_log_schema": "floe.log.v1",
        "finished_at_ts_ms": run_finished.get("ts_ms"),
        "backend_type": "kubernetes",
        "backend_run_id": job_name,
        "backend_status": current_status,
        "backend_metadata": {
            "namespace": namespace,
            "job_failure_reason": extract_k8s_job_failure_reason(last_job),
            "pod_name": pod_ctx.get("pod_name"),
            "container_state": pod_ctx.get("container_state"),
            "container_reason": pod_ctx.get("container_reason"),
            "container_exit_code": pod_ctx.get("container_exit_code"),
        },
    }

    payload["failure_reason"] = _resolve_failure_reason(
        status=current_status,
        job=last_job,
        pod_ctx=pod_ctx,
    )
    if "report_base" in run_finished:
        payload["report_base"] = run_finished["report_base"]
    if "entity_report_uris" in run_finished:
        payload["entity_report_uris"] = run_finished["entity_report_uris"]
    if entities and len(entities) == 1:
        payload["entity"] = entities[0]
    return payload


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _make_job_name(entities: list[str] | None) -> str:
    suffix = uuid.uuid4().hex[:8]
    if entities and len(entities) == 1:
        safe = entities[0].replace("_", "-").lower()[:20]
        return f"floe-{safe}-{suffix}"
    return f"floe-run-{suffix}"


def _is_transient(exc: Exception) -> bool:
    """A 429 or 5xx answer (`ApiException.status`), or a dropped connection (urllib3, under the client)."""
    status = getattr(exc, "status", None)
    # 0: the client wraps an SSL or request-body error, not an answer
    if isinstance(status, int) and status:
        return status == 429 or status >= 500
    try:
        from urllib3.exceptions import HTTPError
    except ImportError:  # no kubernetes client installed, so no urllib3 error either
        return isinstance(exc, ConnectionError)
    return isinstance(exc, (ConnectionError, HTTPError))


def _delete_job(jobs_api: Any, job_name: str, namespace: str) -> None:
    """Best effort, with its pods: a failure is logged and must not mask the error being raised."""
    try:
        jobs_api.delete_namespaced_job(
            job_name,
            namespace,
            propagation_policy="Background",
            _request_timeout=_DIAGNOSTIC_TIMEOUT_S,
        )
    except Exception as exc:
        if getattr(exc, "status", None) == 404:  # never created, or already gone
            return
        _log.warning("could not delete Kubernetes Job %s/%s", namespace, job_name, exc_info=True)


def _delete_earlier_tries(jobs_api: Any, namespace: str, task_key: str) -> None:
    """A SIGKILL can land after the server accepted a create but before the kill hook knew of the
    Job: nothing deletes it, and this try would run beside it on the same tables. Foreground
    deletion keeps a Job listed until its pods are gone, so this waits for an empty list; any
    failure raises, since this try must not start beside a live orphan."""
    selector = f"{_TASK_LABEL}={task_key}"
    names = _job_names(jobs_api, namespace, selector)
    for name in names:
        _log.warning("deleting Kubernetes Job %s/%s left by an earlier try", namespace, name)
        try:
            jobs_api.delete_namespaced_job(
                name,
                namespace,
                propagation_policy="Foreground",
                _request_timeout=_DIAGNOSTIC_TIMEOUT_S,
            )
        except Exception as exc:
            if getattr(exc, "status", None) != 404:  # 404: already gone
                raise
    if not names:
        return
    deadline = time.monotonic() + _ORPHAN_WAIT_TIMEOUT_S
    while names := _job_names(jobs_api, namespace, selector):
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"Kubernetes Jobs {names} left by an earlier try are still in {namespace} "
                f"after {_ORPHAN_WAIT_TIMEOUT_S} s; not starting a second Job beside them"
            )
        time.sleep(_ORPHAN_POLL_INTERVAL_S)


def _job_names(jobs_api: Any, namespace: str, selector: str) -> list[str]:
    jobs = jobs_api.list_namespaced_job(
        namespace=namespace, label_selector=selector, _request_timeout=_DIAGNOSTIC_TIMEOUT_S
    )
    items: list[Any] = jobs.items or []
    return [name for job in items if (name := _read(_read(job, "metadata", {}), "name", None))]


def _delete_job_keeping_its_log(core_api: Any, jobs_api: Any, job_name: str, namespace: str) -> None:
    """Log the pod's state and log tail (best effort, short timeouts), then delete the Job anyway."""
    try:
        _log_stopped_job(
            namespace,
            job_name,
            _collect_pod_context(core_api, job_name, namespace, timeout=_DIAGNOSTIC_TIMEOUT_S),
            _collect_job_logs(
                core_api,
                job_name,
                namespace,
                timeout=_DIAGNOSTIC_TIMEOUT_S,
                tail_lines=_DIAGNOSTIC_TAIL_LINES,
            ),
        )
    finally:
        _delete_job(jobs_api, job_name, namespace)


def _log_stopped_job(namespace: str, job_name: str, pod_ctx: dict[str, Any], logs: str) -> None:
    _log.warning(
        "Kubernetes Job %s/%s stopped without a final state; pod %s; log tail:\n%s",
        namespace,
        job_name,
        pod_ctx,
        logs,
    )


def _make_batch_client() -> Any:
    try:
        from kubernetes import client as k8s_client  # type: ignore[import]
        from kubernetes import config as k8s_config  # type: ignore[import]
    except ImportError as exc:
        raise ImportError(
            "kubernetes Python package is required for kubernetes_job runner: pip install kubernetes"
        ) from exc
    try:
        k8s_config.load_incluster_config()
    except k8s_config.ConfigException:
        k8s_config.load_kube_config()
    return k8s_client.BatchV1Api()


def _make_core_client(batch_client: Any) -> Any:
    try:
        from kubernetes import client as k8s_client  # type: ignore[import]
    except ImportError as exc:
        raise ImportError(
            "kubernetes Python package is required for kubernetes_job runner: pip install kubernetes"
        ) from exc
    api_client = getattr(batch_client, "api_client", None)
    if api_client is not None:
        return k8s_client.CoreV1Api(api_client)
    return k8s_client.CoreV1Api()


def _collect_job_logs(
    core_api: Any,
    job_name: str,
    namespace: str,
    timeout: float | None = None,
    tail_lines: int | None = None,
) -> str:
    """Collect stdout logs from the first pod of the completed job."""
    try:
        pods = core_api.list_namespaced_pod(
            namespace=namespace,
            label_selector=f"floe-job={job_name}",
            _request_timeout=timeout,
        )
        items = getattr(pods, "items", None) or pods.get("items", [])
        if not items:
            return ""
        pod = items[0]
        pod_name = pod.metadata.name if hasattr(pod, "metadata") else pod.get("metadata", {}).get("name", "")
        if not pod_name:
            return ""
        logs = core_api.read_namespaced_pod_log(
            name=pod_name, namespace=namespace, tail_lines=tail_lines, _request_timeout=timeout
        )
        return logs or ""
    except Exception:
        return ""


def _collect_pod_context(core_api: Any, job_name: str, namespace: str, timeout: float | None = None) -> dict[str, Any]:
    try:
        pods = core_api.list_namespaced_pod(
            namespace=namespace, label_selector=f"floe-job={job_name}", _request_timeout=timeout
        )
        items = getattr(pods, "items", None) or pods.get("items", [])
        if not items:
            return {}
        pod = items[0]
        pod_name = _read(_read(pod, "metadata", {}), "name", None)
        statuses = _read(_read(pod, "status", {}), "container_statuses", []) or []
        if not statuses:
            return {"pod_name": pod_name}

        state = _read(statuses[0], "state", {})
        terminated = _read(state, "terminated", None)
        waiting = _read(state, "waiting", None)

        if terminated:
            return {
                "pod_name": pod_name,
                "container_state": "terminated",
                "container_reason": _read(terminated, "reason", None),
                "container_exit_code": _read(terminated, "exit_code", None),
            }
        if waiting:
            return {
                "pod_name": pod_name,
                "container_state": "waiting",
                "container_reason": _read(waiting, "reason", None),
                "container_exit_code": None,
            }
        return {
            "pod_name": pod_name,
            "container_state": "running",
            "container_reason": None,
            "container_exit_code": None,
        }
    except Exception:
        return {}


def _resolve_failure_reason(*, status: str, job: Any, pod_ctx: dict[str, Any]) -> str | None:
    if status == STATUS_SUCCEEDED:
        return None

    job_reason = extract_k8s_job_failure_reason(job)
    if status == STATUS_TIMEOUT and job_reason:
        return job_reason

    pod_reason = pod_ctx.get("container_reason")
    if isinstance(pod_reason, str) and pod_reason:
        if pod_reason in {"ImagePullBackOff", "ErrImagePull"}:
            return pod_reason
        exit_code = pod_ctx.get("container_exit_code")
        if exit_code is not None:
            return f"{pod_reason} (exit_code={exit_code})"
        return pod_reason

    if job_reason:
        return job_reason

    if status == STATUS_TIMEOUT:
        return "DeadlineExceeded"
    return "KubernetesJobFailed"


def _read(obj: Any, key: str, default: Any = None) -> Any:
    if hasattr(obj, key):
        value = getattr(obj, key)
        return default if value is None else value
    if isinstance(obj, dict):
        value = obj.get(key, default)
        return default if value is None else value
    return default
