"""The Kubernetes Job of a `kubernetes_job` runner. airflow-floe vendors this file byte for byte."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from .manifest_model import ManifestRunnerDefinition


def sized_for(runner: ManifestRunnerDefinition, job_name: str | None, domain: str | None) -> ManifestRunnerDefinition:
    """`job_resources[job_name]`, else `domain_resources[domain]`, replaces `resources` wholesale; else they stay."""
    sized = (runner.job_resources or {}).get(job_name) if job_name else None
    if sized is None and domain:  # no domain applies to an entity Job, not even a "" entry
        sized = (runner.domain_resources or {}).get(domain)
    return replace(runner, resources=sized) if sized is not None else runner


def job_manifest(
    job_name: str,
    cmd_args: list[str],
    runner: ManifestRunnerDefinition,
    *,
    labels: dict[str, str],
    env: list[dict[str, Any]],
) -> dict[str, Any]:
    """The `batch/v1` Job that runs `cmd_args`; the connector adds its own `labels` and `env` to the runner's."""
    if not runner.image:
        raise ValueError("kubernetes_job runner requires a non-empty 'image' field")
    if not runner.namespace:
        raise ValueError("kubernetes_job runner requires a non-empty 'namespace' field")

    # the defaults win: `floe-job` is how the runner finds the pod again
    job_labels = {"app": "floe-runner", **labels}
    pod_labels = {**(runner.labels or {}), **job_labels, "floe-job": job_name}
    pod_spec = {
        "containers": [_container(cmd_args, runner, env)],
        "restartPolicy": "Never",
        **_without_empty(
            serviceAccountName=runner.service_account,
            nodeSelector=runner.node_selector,
            tolerations=runner.tolerations,
        ),
    }
    job_spec: dict[str, Any] = {
        "template": {
            "metadata": {"labels": pod_labels, **_without_empty(annotations=runner.annotations)},
            "spec": pod_spec,
        },
        "backoffLimit": runner.backoff_limit or 0,
    }
    if runner.ttl_seconds_after_finished is not None:
        job_spec["ttlSecondsAfterFinished"] = runner.ttl_seconds_after_finished
    if runner.timeout_seconds is not None:
        job_spec["activeDeadlineSeconds"] = runner.timeout_seconds

    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": job_name, "namespace": runner.namespace, "labels": job_labels},
        "spec": job_spec,
    }


def _container(cmd_args: list[str], runner: ManifestRunnerDefinition, env: list[dict[str, Any]]) -> dict[str, Any]:
    runner_env = [{"name": name, "value": value} for name, value in (runner.env or {}).items()]
    secrets = [
        {"name": ref["name"], "valueFrom": {"secretKeyRef": {"name": ref["secret_name"], "key": ref["key"]}}}
        for ref in runner.secrets or []
    ]
    return {
        "name": "floe-runner",
        "image": runner.image,
        **_without_empty(
            command=runner.command if runner.command is not None else cmd_args[:1],
            args=(runner.args or []) + cmd_args[1:],  # a prefix: replacing the list would drop the entity selection
            env=runner_env + secrets + env,
            imagePullPolicy=runner.image_pull_policy,
            securityContext=runner.security_context,
            envFrom=runner.env_from,
            resources=_resources(runner.resources or {}),
        ),
    }


def _resources(resources: dict[str, Any]) -> dict[str, Any]:
    """Limits come only from the `*_limit` fields: `cpu` and `memory_mb` alone are requests."""

    def quantities(cpu: str, memory_mb: str) -> dict[str, str]:
        memory = resources.get(memory_mb)
        return _without_empty(cpu=resources.get(cpu), memory=f"{memory}Mi" if memory is not None else None)

    return _without_empty(requests=quantities("cpu", "memory_mb"), limits=quantities("cpu_limit", "memory_limit_mb"))


def _without_empty(**fields: Any) -> dict[str, Any]:
    return {name: value for name, value in fields.items() if value}
