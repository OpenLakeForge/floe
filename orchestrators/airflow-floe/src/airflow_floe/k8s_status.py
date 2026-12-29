from __future__ import annotations

from typing import Any

STATUS_SUBMITTED = "submitted"
STATUS_RUNNING = "running"
STATUS_SUCCEEDED = "succeeded"
STATUS_FAILED = "failed"
STATUS_TIMEOUT = "timeout"
STATUS_CANCELED = "canceled"


def map_k8s_job_status(job: Any) -> str:
    status = job.get("status") if isinstance(job, dict) else getattr(job, "status", None)
    if status is None:
        return STATUS_SUBMITTED

    active = read_field(status, "active", 0)
    succeeded = read_field(status, "succeeded", 0)
    failed = read_field(status, "failed", 0)
    conditions = read_field(status, "conditions", []) or []
    spec = job.get("spec") if isinstance(job, dict) else getattr(job, "spec", None)
    backoff_limit = read_field(spec, "backoff_limit", read_field(spec, "backoffLimit", 0))
    if not isinstance(backoff_limit, int):
        backoff_limit = 0

    for condition in conditions:
        cond_type = read_field(condition, "type", "")
        cond_status = read_field(condition, "status", "")
        reason = read_field(condition, "reason", "")

        if cond_type == "Complete" and cond_status == "True":
            return STATUS_SUCCEEDED
        if cond_type == "Failed" and cond_status == "True":
            if reason == "DeadlineExceeded":
                return STATUS_TIMEOUT
            return STATUS_FAILED

    if succeeded > 0:
        return STATUS_SUCCEEDED
    if failed > backoff_limit:  # a failed pod is retried until the Job's `Failed` condition
        return STATUS_FAILED
    if active > 0:
        return STATUS_RUNNING
    return STATUS_SUBMITTED


def extract_k8s_job_failure_reason(job: Any) -> str | None:
    status = job.get("status") if isinstance(job, dict) else getattr(job, "status", None)
    if status is None:
        return None

    conditions = read_field(status, "conditions", []) or []
    for condition in conditions:
        cond_type = read_field(condition, "type", "")
        cond_status = read_field(condition, "status", "")
        if cond_type != "Failed" or cond_status != "True":
            continue
        reason = read_field(condition, "reason", "")
        message = read_field(condition, "message", "")
        if reason and message:
            return f"{reason}: {message}"
        if reason:
            return reason
        if message:
            return message
    return None


def resolve_failure_reason(*, status: str, job: Any, pod_ctx: dict[str, Any]) -> str | None:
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


def read_field(obj: Any, key: str, default: Any = None) -> Any:
    if hasattr(obj, key):
        value = getattr(obj, key)
        return default if value is None else value
    if isinstance(obj, dict):
        value = obj.get(key, default)
        return default if value is None else value
    return default


def outcome_pod(core_api: Any, job_name: str, namespace: str, **options: Any) -> Any:
    """With `backoff_limit` > 0 a Job has several pods: the one that succeeded, else the latest attempt."""
    pods = core_api.list_namespaced_pod(namespace=namespace, label_selector=f"floe-job={job_name}", **options)
    items = getattr(pods, "items", None) or pods.get("items", [])
    if not items:
        return None

    def attempt(pod: Any) -> tuple[bool, str]:
        phase = read_field(read_field(pod, "status", {}), "phase", "")
        created = read_field(read_field(pod, "metadata", {}), "creation_timestamp", "")
        return phase == "Succeeded", str(created)

    return max(items, key=attempt)


def is_transient(exc: Exception) -> bool:
    """A 429 or 5xx answer (`ApiException.status`), or a dropped connection (urllib3, under the client)."""
    status = getattr(exc, "status", None)
    if isinstance(status, int) and status:  # 0: the client wraps an SSL or request-body error, not an answer
        return status == 429 or status >= 500
    try:
        from urllib3.exceptions import HTTPError
    except ImportError:  # no kubernetes client installed, so no urllib3 error either
        return isinstance(exc, ConnectionError)
    return isinstance(exc, (ConnectionError, HTTPError))


def make_batch_client() -> Any:
    try:
        from kubernetes import client as k8s_client  # type: ignore[import]
        from kubernetes import config as k8s_config  # type: ignore[import]
    except ImportError as exc:
        raise ImportError("kubernetes Python package is required for kubernetes_job runner") from exc
    try:
        k8s_config.load_incluster_config()
    except k8s_config.ConfigException:
        k8s_config.load_kube_config()
    return k8s_client.BatchV1Api()


def make_core_client(batch_client: Any) -> Any:
    from kubernetes import client as k8s_client  # type: ignore[import]

    api_client = getattr(batch_client, "api_client", None)
    if api_client is not None:
        return k8s_client.CoreV1Api(api_client)
    return k8s_client.CoreV1Api()
