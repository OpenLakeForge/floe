from __future__ import annotations

import json
import logging
import re
import time
import uuid
from collections.abc import Generator
from pathlib import Path
from typing import Any

from .k8s_job_spec import job_manifest
from .k8s_status import (
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUBMITTED,
    STATUS_SUCCEEDED,
    STATUS_TIMEOUT,
    extract_k8s_job_failure_reason,
    is_transient,
    make_batch_client,
    make_core_client,
    map_k8s_job_status,
    outcome_pod,
    read_field,
    resolve_failure_reason,
)
from .manifest_model import ManifestRunnerDefinition
from .runner import RunResult, drain

_log = logging.getLogger(__name__)

_PROFILE_ENV = "FLOE_PROFILE_CONTENT"
_PROFILE_KEY = "profile.yml"
_MANIFEST_DIR = "/floe-manifest"
_MANIFEST_KEY = "manifest.json"
_DEFAULT_POLL_INTERVAL_S = 10
_DEFAULT_TIMEOUT_S = 3600
_RUN_ID_LABEL = "dagster/run-id"
_LABEL_VALUE = re.compile(r"[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?")


def run_kubernetes_job(
    cmd_args: list[str],
    *,
    entity: str,
    runner: ManifestRunnerDefinition,
    jobs_api: Any = None,
    core_api: Any = None,
    dagster_run_id: str | None = None,
    dagster_job_name: str | None = None,
) -> RunResult:
    return drain(
        follow_kubernetes_job(
            cmd_args,
            entity=entity,
            runner=runner,
            jobs_api=jobs_api,
            core_api=core_api,
            dagster_run_id=dagster_run_id,
            dagster_job_name=dagster_job_name,
            follow=False,
        )
    )


def follow_kubernetes_job(
    cmd_args: list[str],
    *,
    entity: str,
    runner: ManifestRunnerDefinition,
    jobs_api: Any = None,
    core_api: Any = None,
    dagster_run_id: str | None = None,
    dagster_job_name: str | None = None,
    follow: bool = True,
) -> Generator[dict[str, Any], None, RunResult]:
    """`run_kubernetes_job` that also yields each Floe JSON event of the pod log while the Job runs.

    The follow is only an early hand-off: `RunResult.stdout` is still the log read once the Job is final.
    """
    namespace = runner.namespace
    if not namespace:
        raise ValueError("kubernetes_job runner requires a non-empty 'namespace' field")

    job_name = _make_job_name(entity)
    # read once: the Job gets these texts, so a file removed after it is submitted cannot fail it
    job_args, manifest_text = _compiled_config(cmd_args[1:])
    job_args, profile_text = _inline_profile(job_args)
    job_spec = build_k8s_job_spec(
        job_name,
        cmd_args[:1] + job_args,
        runner,
        dagster_run_id=dagster_run_id,
        dagster_job_name=dagster_job_name,
        profile_text=profile_text,
    )
    if manifest_text is not None:
        _mount_manifest(job_spec, job_name)

    poll_interval = runner.poll_interval_seconds or _DEFAULT_POLL_INTERVAL_S
    timeout = runner.timeout_seconds or _DEFAULT_TIMEOUT_S

    if jobs_api is None:
        jobs_api = make_batch_client()
    if core_api is None:
        core_api = make_core_client(jobs_api)

    created = jobs_api.create_namespaced_job(namespace=namespace, body=job_spec)

    deadline = time.monotonic() + timeout
    status = STATUS_SUBMITTED
    last_job: Any = None
    reached_final_state = False
    followed: set[str] = set()  # pods whose log ended cleanly; a retry's replacement pod is followed in turn

    try:
        _create_owned(core_api, created, job_name, namespace, manifest_text, profile_text)
        while True:
            try:
                last_job = jobs_api.read_namespaced_job(name=job_name, namespace=namespace)
            except Exception as exc:
                # one failed read says nothing about the Job: deleting it would kill a healthy run
                if not is_transient(exc) or time.monotonic() >= deadline:
                    raise
                _log.warning("retrying the status read of %s/%s: %s", namespace, job_name, exc)
                time.sleep(poll_interval)
                continue
            status = map_k8s_job_status(last_job)
            if status in (STATUS_SUCCEEDED, STATUS_FAILED, STATUS_TIMEOUT):
                reached_final_state = True
                break
            if time.monotonic() >= deadline:
                status = STATUS_TIMEOUT
                break
            if follow and status == STATUS_RUNNING:
                # a failed follow (pod still Pending, dropped connection) is retried from the start at the next poll
                try:
                    if (yield from _follow_pod_events(core_api, job_name, namespace, deadline, followed)):
                        continue
                except Exception:
                    _log.debug("could not follow the log of %s/%s", namespace, job_name, exc_info=True)
            time.sleep(poll_interval)
        # before any deletion: with background propagation the pod would be gone
        stdout = _collect_job_logs(core_api, job_name, namespace)
        pod_ctx = _collect_pod_context(core_api, job_name, namespace)
    finally:
        # an interrupt, an error or the poll timeout leaves a Job nobody watches: it would keep writing
        if not reached_final_state:
            _delete_job(jobs_api, job_name, namespace)

    failure_reason = resolve_failure_reason(status=status, job=last_job, pod_ctx=pod_ctx)
    if status == STATUS_SUCCEEDED:
        exit_code = 0
    else:
        exit_code = int(pod_ctx.get("container_exit_code") or 1)

    backend_metadata: dict[str, str | int | None] = {
        "backend_type": "kubernetes",
        "backend_run_id": job_name,
        "namespace": namespace,
        "job_status": status,
        "job_failure_reason": extract_k8s_job_failure_reason(last_job),
        "pod_name": pod_ctx.get("pod_name"),
        "container_state": pod_ctx.get("container_state"),
        "container_reason": pod_ctx.get("container_reason"),
        "container_exit_code": pod_ctx.get("container_exit_code"),
    }

    return RunResult(
        stdout=stdout,
        stderr="",
        exit_code=exit_code,
        status=status,
        failure_reason=failure_reason,
        backend_metadata=backend_metadata,
    )


def _follow_pod_events(
    core_api: Any, job_name: str, namespace: str, deadline: float, followed: set[str]
) -> Generator[dict[str, Any], None, bool]:
    """Yield the events of the Job's latest pod unless already followed; True once its log ended cleanly."""
    pod = outcome_pod(core_api, job_name, namespace)
    if pod is None:
        raise RuntimeError("no pod to follow yet")
    pod_name = read_field(read_field(pod, "metadata", {}), "name", "")
    if pod_name in followed:
        return False
    response = core_api.read_namespaced_pod_log(
        name=pod_name,
        namespace=namespace,
        follow=True,
        _preload_content=False,
        _request_timeout=max(deadline - time.monotonic(), 1),
    )
    try:
        for line in response:
            if time.monotonic() >= deadline:
                break  # a chatty log must not outlive the Job's deadline: the poll then times it out
            try:
                event = json.loads(line)
            except ValueError:
                continue  # not a Floe event line
            if isinstance(event, dict):
                yield event
    finally:
        response.close()
    followed.add(pod_name)
    return True


def _delete_job(jobs_api: Any, job_name: str, namespace: str) -> None:
    """Best effort, with its pods: a failure is logged and must not mask the error being raised."""
    try:
        jobs_api.delete_namespaced_job(job_name, namespace, propagation_policy="Background")
    except Exception:
        _log.warning("could not delete Kubernetes Job %s/%s", namespace, job_name, exc_info=True)


def build_k8s_job_spec(
    job_name: str,
    cmd_args: list[str],
    runner: ManifestRunnerDefinition,
    *,
    dagster_run_id: str | None = None,
    dagster_job_name: str | None = None,
    profile_text: str | None = None,
) -> dict[str, Any]:
    if profile_text is None:  # else the caller already inlined the profile and holds its text
        args, profile_text = _inline_profile(cmd_args[1:])
        cmd_args = cmd_args[:1] + args

    # the lineage parent run (`floe.lineage.events.parent`): the Job has no Dagster process env
    env: list[dict[str, Any]] = []
    if dagster_run_id:
        env.append({"name": "DAGSTER_RUN_ID", "value": dagster_run_id})
    if dagster_job_name:
        env.append({"name": "DAGSTER_JOB_NAME", "value": dagster_job_name})

    # anyone who can `get jobs` reads the spec: the profile text, literal values included, stays in the Job's Secret
    if profile_text is not None:
        secret_ref = {"name": f"{job_name}-profile", "key": _PROFILE_KEY}
        env.append({"name": _PROFILE_ENV, "valueFrom": {"secretKeyRef": secret_ref}})

    run_label = {_RUN_ID_LABEL: dagster_run_id} if dagster_run_id and _LABEL_VALUE.fullmatch(dagster_run_id) else {}
    return job_manifest(job_name, cmd_args, runner, labels=run_label, env=env)


def _mount_manifest(job: dict[str, Any], job_name: str) -> None:
    pod = job["spec"]["template"]["spec"]
    pod["volumes"] = [{"name": "floe-manifest", "configMap": {"name": f"{job_name}-manifest"}}]
    pod["containers"][0]["volumeMounts"] = [{"name": "floe-manifest", "mountPath": _MANIFEST_DIR, "readOnly": True}]


def _create_owned(
    core_api: Any, job: Any, job_name: str, namespace: str, manifest_text: str | None, profile_text: str | None
) -> None:
    """The objects the Job's pod reads; the Job owns them, so Kubernetes deletes them with it.

    The pod waits for them if it starts first.
    """
    uid = read_field(read_field(job, "metadata", {}), "uid")
    owner = {"apiVersion": "batch/v1", "kind": "Job", "name": job_name, "uid": uid}
    metadata = {"namespace": namespace, "labels": {"app": "floe-runner"}, "ownerReferences": [owner]}
    if manifest_text is not None:
        # a ConfigMap will do: Floe refuses to write a literal secret to a manifest
        # ponytail: it holds 1 MiB, and the API refuses more. Compile only the run's entities if that bites.
        config_map = {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": f"{job_name}-manifest", **metadata},
            "data": {_MANIFEST_KEY: manifest_text},
        }
        core_api.create_namespaced_config_map(namespace=namespace, body=config_map)
    if profile_text is not None:
        secret = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": f"{job_name}-profile", **metadata},
            "stringData": {_PROFILE_KEY: profile_text},
        }
        core_api.create_namespaced_secret(namespace=namespace, body=secret)


def _compiled_config(args: list[str]) -> tuple[list[str], str | None]:
    """`--manifest` in place of the `-c [-p]` of a config on this disk, and that manifest; else `args` as they are.

    The manifest is one file with the includes, `env.file` and profile resolved as they are here (`${VAR}` unexpanded).
    """
    rest: list[str] = []
    given: dict[str, str] = {}
    it = iter(args)
    for arg in it:
        if arg in ("-c", "--config", "-p", "--profile"):
            given[arg.lstrip("-")[0]] = next(it, "")
        else:
            rest.append(arg)
    if not Path(given.get("c", "")).is_file():
        return args, None
    try:
        from floe import build_manifest
    except ImportError:  # a manifest whose `-c` names a file of the run image does not need the core here
        return args, None
    manifest = json.dumps(build_manifest(given["c"], given.get("p")), ensure_ascii=False, separators=(",", ":"))
    return [rest[0], "--manifest", f"{_MANIFEST_DIR}/{_MANIFEST_KEY}", *rest[1:]], manifest


def _inline_profile(args: list[str]) -> tuple[list[str], str | None]:
    """A profile path only exists on the run pod's disk: the Job gets its text (`${VAR}` unexpanded) from a Secret."""
    for i, arg in enumerate(args[:-1]):
        if arg in ("-p", "--profile"):
            path = args[i + 1]
            if "://" in path or path.startswith("env:"):  # already reachable from the Job
                return args, None
            return [*args[:i], "-p", f"env:{_PROFILE_ENV}", *args[i + 2 :]], Path(path).read_text(encoding="utf-8")
    return args, None


def _make_job_name(entity: str) -> str:
    return f"floe-{entity.replace('_', '-').lower()[:20]}-{uuid.uuid4().hex[:8]}"


def _collect_job_logs(core_api: Any, job_name: str, namespace: str) -> str:
    try:
        pod = outcome_pod(core_api, job_name, namespace)
        if pod is None:
            return ""
        pod_name = pod.metadata.name if hasattr(pod, "metadata") else pod.get("metadata", {}).get("name", "")
        if not pod_name:
            return ""
        return core_api.read_namespaced_pod_log(name=pod_name, namespace=namespace) or ""
    except Exception:
        return ""


def _collect_pod_context(core_api: Any, job_name: str, namespace: str) -> dict[str, Any]:
    try:
        pod = outcome_pod(core_api, job_name, namespace)
        if pod is None:
            return {}
        pod_name = read_field(read_field(pod, "metadata", {}), "name", None)
        statuses = read_field(read_field(pod, "status", {}), "container_statuses", []) or []
        if not statuses:
            return {"pod_name": pod_name}

        state = read_field(statuses[0], "state", {})
        terminated = read_field(state, "terminated", None)
        waiting = read_field(state, "waiting", None)

        if terminated:
            return {
                "pod_name": pod_name,
                "container_state": "terminated",
                "container_reason": read_field(terminated, "reason", None),
                "container_exit_code": read_field(terminated, "exit_code", None),
            }
        if waiting:
            return {
                "pod_name": pod_name,
                "container_state": "waiting",
                "container_reason": read_field(waiting, "reason", None),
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
