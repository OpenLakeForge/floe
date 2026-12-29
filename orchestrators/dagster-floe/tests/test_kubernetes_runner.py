from __future__ import annotations

import io
import itertools
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from dagster._core.errors import DagsterExecutionInterruptedError

from floe_dagster.k8s_job_spec import sized_for
from floe_dagster.kubernetes_runner import (
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUBMITTED,
    STATUS_SUCCEEDED,
    STATUS_TIMEOUT,
    build_k8s_job_spec,
    follow_kubernetes_job,
    map_k8s_job_status,
    run_kubernetes_job,
)
from floe_dagster.manifest import load_manifest, resolve_entity_runner
from floe_dagster.manifest_model import ManifestRunnerDefinition
from floe_dagster.runner import LocalRunner, RunRequest, RunResult


def _runner() -> ManifestRunnerDefinition:
    return ManifestRunnerDefinition(
        runner_type="kubernetes_job",
        image="floe-runner:latest",
        namespace="data",
        service_account=None,
        env={"LOG_LEVEL": "INFO"},
        command=None,
        args=None,
        timeout_seconds=60,
        ttl_seconds_after_finished=30,
        poll_interval_seconds=1,
        secrets=None,
    )


def test_generated_named_runners_size_each_entity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import sys

    monkeypatch.delitem(sys.modules, "boto3")
    from floe._cli import main

    config = tmp_path / "config.yml"
    profile = tmp_path / "profile.yml"
    manifest_path = tmp_path / "manifest.json"
    config.write_text("""version: "0.3"
entities:
  - name: small
    source: {format: csv, path: ./input.csv}
    sink: {accepted: {format: parquet, path: ./out}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
  - name: large
    runner: large
    source: {format: csv, path: ./input.csv}
    sink: {accepted: {format: parquet, path: ./out}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
report: {path: ./report}
""")
    profile.write_text("""apiVersion: floe/v1
kind: EnvironmentProfile
metadata: {name: test}
execution:
  runner: {type: kubernetes_job, image: floe:latest, namespace: test, resources: {memory_mb: 512}}
  runners: {large: {resources: {memory_mb: 2048}}}
""")
    monkeypatch.setattr(
        sys, "argv", ["floe", "manifest", "generate", "-c", str(config), "-p", str(profile), "-o", str(manifest_path)]
    )
    assert main() == 0
    manifest = load_manifest(manifest_path)
    for entity in manifest.entities:
        runner = resolve_entity_runner(manifest, entity)
        job = build_k8s_job_spec("test", ["floe", "run"], runner)
        expected = {"small": "512Mi", "large": "2048Mi"}
        assert (
            job["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["memory"] == expected[entity.name]
        )


def _job(active: int = 0, succeeded: int = 0, failed: int = 0, conditions=None):
    return {
        "status": {
            "active": active,
            "succeeded": succeeded,
            "failed": failed,
            "conditions": conditions or [],
        }
    }


def test_build_k8s_job_spec_minimal_mapping() -> None:
    spec = build_k8s_job_spec("floe-orders-abc", ["floe", "run", "-c", "cfg.yml"], _runner())
    container = spec["spec"]["template"]["spec"]["containers"][0]
    assert spec["metadata"]["namespace"] == "data"
    assert container["image"] == "floe-runner:latest"
    assert container["command"] == ["floe"]
    assert container["args"] == ["run", "-c", "cfg.yml"]


def test_build_k8s_job_spec_args_override_keeps_the_entity_selection() -> None:
    runner = replace(_runner(), command=["python"], args=["-m", "floe"])
    spec = build_k8s_job_spec(
        "floe-orders-abc", ["floe", "run", "--manifest", "m.json", "--entities", "orders"], runner
    )
    container = spec["spec"]["template"]["spec"]["containers"][0]
    assert container["command"] == ["python"]
    assert container["args"] == ["-m", "floe", "run", "--manifest", "m.json", "--entities", "orders"]


def test_status_mapping_states() -> None:
    assert map_k8s_job_status(_job(active=1)) == STATUS_RUNNING
    assert map_k8s_job_status(_job(succeeded=1)) == STATUS_SUCCEEDED
    assert map_k8s_job_status(_job(failed=1)) == STATUS_FAILED
    assert map_k8s_job_status({"status": None}) == STATUS_SUBMITTED


def test_run_kubernetes_job_success() -> None:
    jobs_api = MagicMock()
    jobs_api.create_namespaced_job.return_value = None
    jobs_api.read_namespaced_job.side_effect = [
        _job(active=1),
        _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}]),
    ]

    core_api = MagicMock()
    pods = MagicMock()
    pod = MagicMock()
    pod.metadata.name = "pod-1"
    pods.items = [pod]
    core_api.list_namespaced_pod.return_value = pods
    core_api.read_namespaced_pod_log.return_value = '{"schema":"floe.log.v1","event":"run_finished","status":"success"}'

    with patch("time.sleep"):
        result = run_kubernetes_job(
            ["floe", "run", "-c", "cfg.yml"],
            entity="orders",
            runner=_runner(),
            jobs_api=jobs_api,
            core_api=core_api,
        )

    assert result.exit_code == 0
    assert result.status == STATUS_SUCCEEDED
    assert result.failure_reason is None
    assert result.backend_metadata["backend_type"] == "kubernetes"
    assert "run_finished" in result.stdout


def test_run_kubernetes_job_surfaces_timeout_reason() -> None:
    jobs_api = MagicMock()
    jobs_api.create_namespaced_job.return_value = None
    jobs_api.read_namespaced_job.side_effect = [
        _job(
            failed=1,
            conditions=[
                {
                    "type": "Failed",
                    "status": "True",
                    "reason": "DeadlineExceeded",
                    "message": "Job was active longer than specified deadline",
                }
            ],
        ),
    ]

    core_api = MagicMock()
    pods = MagicMock()
    pod = {
        "metadata": {"name": "pod-1"},
        "status": {"container_statuses": [{"state": {"terminated": {"reason": "Error", "exit_code": 137}}}]},
    }
    pods.items = [pod]
    core_api.list_namespaced_pod.return_value = pods
    core_api.read_namespaced_pod_log.return_value = ""

    with patch("time.sleep"):
        result = run_kubernetes_job(
            ["floe", "run", "-c", "cfg.yml"],
            entity="orders",
            runner=_runner(),
            jobs_api=jobs_api,
            core_api=core_api,
        )

    assert result.status == STATUS_TIMEOUT
    assert result.failure_reason.startswith("DeadlineExceeded")
    assert result.backend_metadata["job_failure_reason"].startswith("DeadlineExceeded")


def test_run_kubernetes_job_surfaces_image_pull_reason() -> None:
    jobs_api = MagicMock()
    jobs_api.create_namespaced_job.return_value = None
    jobs_api.read_namespaced_job.side_effect = [
        _job(failed=1, conditions=[{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}]),
    ]

    core_api = MagicMock()
    pods = MagicMock()
    pod = {
        "metadata": {"name": "pod-1"},
        "status": {"container_statuses": [{"state": {"waiting": {"reason": "ImagePullBackOff"}}}]},
    }
    pods.items = [pod]
    core_api.list_namespaced_pod.return_value = pods
    core_api.read_namespaced_pod_log.return_value = ""

    with patch("time.sleep"):
        result = run_kubernetes_job(
            ["floe", "run", "-c", "cfg.yml"],
            entity="orders",
            runner=_runner(),
            jobs_api=jobs_api,
            core_api=core_api,
        )

    assert result.status == STATUS_FAILED
    assert result.failure_reason == "ImagePullBackOff"
    assert result.backend_metadata["container_reason"] == "ImagePullBackOff"


def test_build_k8s_job_spec_renders_resource_requests() -> None:
    runner = replace(_runner(), resources={"cpu": "500m", "memory_mb": 2048})
    spec = build_k8s_job_spec("floe-orders-abc", ["floe", "run"], runner)
    container = spec["spec"]["template"]["spec"]["containers"][0]
    assert container["resources"] == {"requests": {"cpu": "500m", "memory": "2048Mi"}}


def test_build_k8s_job_spec_without_resources_is_unchanged() -> None:
    for resources in (None, {}, {"cpu": None, "memory_mb": None}):
        runner = replace(_runner(), resources=resources)
        spec = build_k8s_job_spec("floe-orders-abc", ["floe", "run"], runner)
        assert "resources" not in spec["spec"]["template"]["spec"]["containers"][0]


def test_manifest_runner_definition_parses_resources() -> None:
    runner = ManifestRunnerDefinition.from_dict({"type": "kubernetes_job", "resources": {"cpu": "1", "memory_mb": 512}})
    assert runner.resources == {"cpu": "1", "memory_mb": 512}


def test_run_kubernetes_job_surfaces_oom_killed_reason() -> None:
    jobs_api = MagicMock()
    jobs_api.read_namespaced_job.side_effect = [
        _job(failed=1, conditions=[{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}]),
    ]
    core_api = MagicMock()
    pods = MagicMock()
    pods.items = [
        {
            "metadata": {"name": "pod-1"},
            "status": {"container_statuses": [{"state": {"terminated": {"reason": "OOMKilled", "exit_code": 137}}}]},
        }
    ]
    core_api.list_namespaced_pod.return_value = pods
    core_api.read_namespaced_pod_log.return_value = ""

    with patch("time.sleep"):
        result = run_kubernetes_job(
            ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
        )

    assert result.failure_reason == "OOMKilled (exit_code=137)"


def test_build_k8s_job_spec_sets_requests_and_limits() -> None:
    runner = replace(
        _runner(),
        resources={"cpu": "1", "memory_mb": 512, "cpu_limit": "2", "memory_limit_mb": 1024},
    )
    container = build_k8s_job_spec("floe-x", ["floe"], runner)["spec"]["template"]["spec"]["containers"][0]
    assert container["resources"] == {
        "requests": {"cpu": "1", "memory": "512Mi"},
        "limits": {"cpu": "2", "memory": "1024Mi"},
    }


def test_sized_for_domain_replaces_resources_only_for_a_listed_domain() -> None:
    runner = replace(
        _runner(),
        resources={"cpu": "1"},
        domain_resources={"sales": {"memory_mb": 4096}},
    )
    assert sized_for(runner, None, "sales").resources == {"memory_mb": 4096}
    assert sized_for(runner, None, "finance").resources == {"cpu": "1"}
    assert sized_for(runner, None, None).resources == {"cpu": "1"}


def test_sized_for_a_listed_job_beats_domain_resources_and_resources() -> None:
    runner = replace(
        _runner(),
        resources={"cpu": "1"},
        domain_resources={"sales": {"memory_mb": 4096}},
        job_resources={"silver_maintenance": {"cpu": "4"}},
    )
    assert sized_for(runner, "silver_maintenance", "sales").resources == {"cpu": "4"}
    assert sized_for(runner, "silver_maintenance", None).resources == {"cpu": "4"}
    assert sized_for(runner, "product_job", "sales").resources == {"memory_mb": 4096}  # unlisted: as today
    assert sized_for(runner, "product_job", None).resources == {"cpu": "1"}


def test_sized_for_an_entity_job_ignores_an_empty_domain_entry() -> None:
    runner = replace(
        _runner(), resources={"cpu": "1"}, domain_resources={"": {"cpu": "4"}}, job_resources={"": {"cpu": "8"}}
    )
    assert sized_for(runner, None, None).resources == {"cpu": "1"}


def test_run_floe_entity_sizes_a_per_entity_job_by_job_resources() -> None:
    execution = load_manifest(Path(__file__).parent / "fixtures" / "manifest.json").execution
    runner = replace(_runner(), resources={"cpu": "1"}, job_resources={"silver_maintenance": {"cpu": "4"}})
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    core_api.list_namespaced_pod.return_value.items = []

    with (
        patch("floe_dagster.kubernetes_runner.make_batch_client", return_value=jobs_api),
        patch("floe_dagster.kubernetes_runner.make_core_client", return_value=core_api),
    ):
        LocalRunner().run_floe_entity(
            RunRequest(
                config_uri="cfg.yml",
                run_id="r1",
                entities=["orders"],
                execution=execution,
                runner_definition=runner,
                dagster_job_name="silver_maintenance",
            )
        )

    body = jobs_api.create_namespaced_job.call_args.kwargs["body"]
    assert body["spec"]["template"]["spec"]["containers"][0]["resources"] == {"requests": {"cpu": "4"}}


def test_run_floe_entities_creates_one_job_named_for_the_domain() -> None:
    execution = load_manifest(Path(__file__).parent / "fixtures" / "manifest.json").execution
    runner = replace(_runner(), domain_resources={"sales": {"cpu": "2"}})
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    core_api.list_namespaced_pod.return_value.items = []

    with (
        patch("floe_dagster.kubernetes_runner.make_batch_client", return_value=jobs_api),
        patch("floe_dagster.kubernetes_runner.make_core_client", return_value=core_api),
    ):
        result = LocalRunner().run_floe_entities(
            RunRequest(
                config_uri="cfg.yml",
                run_id="r1",
                domain="sales",
                entities=["orders", "returns", "refunds"],
                execution=execution,
                runner_definition=runner,
                manifest_uri="s3://m/manifest.json",
            )
        )

    assert result.exit_code == 0
    jobs_api.create_namespaced_job.assert_called_once()
    body = jobs_api.create_namespaced_job.call_args.kwargs["body"]
    assert body["metadata"]["name"].startswith("floe-sales-")
    container = body["spec"]["template"]["spec"]["containers"][0]
    assert container["args"][container["args"].index("--entities") + 1] == "orders,returns,refunds"
    assert container["resources"] == {"requests": {"cpu": "2"}}


def test_run_floe_entities_job_carries_the_dagster_run_for_lineage() -> None:
    execution = load_manifest(Path(__file__).parent / "fixtures" / "manifest.json").execution
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    core_api.list_namespaced_pod.return_value.items = []
    runner = replace(_runner(), labels={"dagster/run-id": "hijacked"})

    with (
        patch("floe_dagster.kubernetes_runner.make_batch_client", return_value=jobs_api),
        patch("floe_dagster.kubernetes_runner.make_core_client", return_value=core_api),
    ):
        LocalRunner().run_floe_entities(
            RunRequest(
                config_uri="cfg.yml",
                run_id="run-1_floe_sales",
                domain="sales",
                entities=["orders"],
                execution=execution,
                runner_definition=runner,
                dagster_run_id="run-1",
                dagster_job_name="daily",
            )
        )

    body = jobs_api.create_namespaced_job.call_args.kwargs["body"]
    env = {e["name"]: e["value"] for e in body["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["DAGSTER_RUN_ID"] == "run-1"  # the Dagster run, not the per-group Floe run id
    assert env["DAGSTER_JOB_NAME"] == "daily"
    assert body["metadata"]["labels"]["dagster/run-id"] == "run-1"
    assert body["spec"]["template"]["metadata"]["labels"]["dagster/run-id"] == "run-1"  # the default wins


def test_run_floe_entity_job_carries_the_dagster_run_for_lineage() -> None:
    execution = load_manifest(Path(__file__).parent / "fixtures" / "manifest.json").execution
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    core_api.list_namespaced_pod.return_value.items = []

    with (
        patch("floe_dagster.kubernetes_runner.make_batch_client", return_value=jobs_api),
        patch("floe_dagster.kubernetes_runner.make_core_client", return_value=core_api),
    ):
        LocalRunner().run_floe_entity(
            RunRequest(
                config_uri="cfg.yml",
                run_id="run-1_0123456789abcdef",
                entities=["orders"],
                execution=execution,
                runner_definition=_runner(),
                dagster_run_id="run-1",
                dagster_job_name="daily",
            )
        )

    body = jobs_api.create_namespaced_job.call_args.kwargs["body"]
    env = {e["name"]: e["value"] for e in body["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert (env["DAGSTER_RUN_ID"], env["DAGSTER_JOB_NAME"]) == ("run-1", "daily")
    assert body["metadata"]["labels"]["dagster/run-id"] == "run-1"


def test_build_k8s_job_spec_without_a_dagster_run_adds_no_variables_or_label() -> None:
    spec = build_k8s_job_spec("floe-orders-abc", ["floe", "run"], _runner())
    env_names = {e["name"] for e in spec["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert not {"DAGSTER_RUN_ID", "DAGSTER_JOB_NAME"} & env_names
    assert "dagster/run-id" not in spec["metadata"]["labels"]
    assert "dagster/run-id" not in spec["spec"]["template"]["metadata"]["labels"]


def test_build_k8s_job_spec_omits_a_run_id_label_that_is_not_a_valid_label_value() -> None:
    spec = build_k8s_job_spec("floe-orders-abc", ["floe", "run"], _runner(), dagster_run_id="x" * 64)
    env_names = {e["name"] for e in spec["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert "DAGSTER_RUN_ID" in env_names
    assert "dagster/run-id" not in spec["metadata"]["labels"]


def _pod_options_runner() -> ManifestRunnerDefinition:
    return replace(
        _runner(),
        labels={"olf.io/flow": "ingest", "floe-job": "hijacked"},
        annotations={"team": "data"},
        image_pull_policy="IfNotPresent",
        security_context={"runAsNonRoot": True, "capabilities": {"drop": ["ALL"]}},
        node_selector={"pool": "batch"},
        tolerations=[{"key": "batch", "operator": "Exists", "effect": "NoSchedule"}],
        backoff_limit=2,
        env_from=[{"secretRef": {"name": "floe-env"}}],
    )


def test_build_k8s_job_spec_applies_the_pod_options() -> None:
    spec = build_k8s_job_spec("floe-orders-abc", ["floe", "run"], _pod_options_runner())
    template = spec["spec"]["template"]
    container = template["spec"]["containers"][0]
    assert template["metadata"]["labels"] == {
        "app": "floe-runner",
        "floe-job": "floe-orders-abc",
        "olf.io/flow": "ingest",
    }
    assert template["metadata"]["annotations"] == {"team": "data"}
    assert container["imagePullPolicy"] == "IfNotPresent"
    assert container["securityContext"] == {"runAsNonRoot": True, "capabilities": {"drop": ["ALL"]}}
    assert container["envFrom"] == [{"secretRef": {"name": "floe-env"}}]
    assert template["spec"]["nodeSelector"] == {"pool": "batch"}
    assert template["spec"]["tolerations"] == [{"key": "batch", "operator": "Exists", "effect": "NoSchedule"}]
    assert spec["spec"]["backoffLimit"] == 2
    assert spec["metadata"]["labels"] == {"app": "floe-runner"}


def test_build_k8s_job_spec_without_pod_options_is_unchanged() -> None:
    spec = build_k8s_job_spec("floe-orders-abc", ["floe", "run"], _runner())
    template = spec["spec"]["template"]
    container = template["spec"]["containers"][0]
    assert template["metadata"] == {"labels": {"app": "floe-runner", "floe-job": "floe-orders-abc"}}
    assert not {"imagePullPolicy", "securityContext", "envFrom"} & container.keys()
    assert not {"nodeSelector", "tolerations"} & template["spec"].keys()
    assert spec["spec"]["backoffLimit"] == 0


def _job_with_retries(backoff_limit: int, **status):
    return {"spec": {"backoffLimit": backoff_limit}, **_job(**status)}


def test_a_failed_pod_is_not_terminal_while_the_job_still_retries() -> None:
    assert map_k8s_job_status(_job_with_retries(2, failed=1, active=1)) == STATUS_RUNNING
    assert map_k8s_job_status(_job_with_retries(2, failed=1)) == STATUS_SUBMITTED
    assert map_k8s_job_status(_job_with_retries(2, failed=2)) == STATUS_SUBMITTED
    assert map_k8s_job_status(_job_with_retries(2, failed=3)) == STATUS_FAILED
    assert map_k8s_job_status(_job_with_retries(0, failed=1)) == STATUS_FAILED
    client_job = SimpleNamespace(spec=SimpleNamespace(backoff_limit=2), status=SimpleNamespace(failed=1, active=1))
    assert map_k8s_job_status(client_job) == STATUS_RUNNING


def test_run_kubernetes_job_keeps_polling_through_a_retry() -> None:
    jobs_api = MagicMock()
    jobs_api.read_namespaced_job.side_effect = [
        _job_with_retries(2, failed=1, active=1),
        _job_with_retries(2, succeeded=1, failed=1, conditions=[{"type": "Complete", "status": "True"}]),
    ]
    core_api = MagicMock()
    core_api.list_namespaced_pod.return_value = MagicMock(items=[])

    with patch("time.sleep") as sleep:
        result = run_kubernetes_job(
            ["floe", "run"],
            entity="orders",
            runner=replace(_runner(), backoff_limit=2),
            jobs_api=jobs_api,
            core_api=core_api,
        )

    assert result.status == STATUS_SUCCEEDED
    assert sleep.call_count == 1


def _attempt(name: str, phase: str, created: str) -> dict:
    return {"metadata": {"name": name, "creation_timestamp": created}, "status": {"phase": phase}}


def _run_with_pods(pods: list[dict], job: dict) -> RunResult:
    jobs_api = MagicMock()
    jobs_api.read_namespaced_job.return_value = job
    core_api = MagicMock()
    core_api.list_namespaced_pod.return_value = MagicMock(items=pods)
    core_api.read_namespaced_pod_log.side_effect = lambda name, namespace: f"logs of {name}"
    with patch("time.sleep"):
        return run_kubernetes_job(
            ["floe", "run"],
            entity="orders",
            runner=replace(_runner(), backoff_limit=2),
            jobs_api=jobs_api,
            core_api=core_api,
        )


def test_a_succeeded_job_reports_the_pod_that_succeeded() -> None:
    pods = [
        _attempt("attempt-1", "Failed", "2026-01-01T10:00:00Z"),
        _attempt("attempt-2", "Succeeded", "2026-01-01T10:05:00Z"),
    ]
    job = _job_with_retries(2, succeeded=1, failed=1, conditions=[{"type": "Complete", "status": "True"}])
    for ordered in (pods, pods[::-1]):
        result = _run_with_pods(ordered, job)
        assert result.stdout == "logs of attempt-2"
        assert result.backend_metadata["pod_name"] == "attempt-2"


def test_a_failed_job_reports_the_latest_attempt() -> None:
    pods = [
        _attempt("attempt-1", "Failed", "2026-01-01T10:00:00Z"),
        _attempt("attempt-2", "Failed", "2026-01-01T10:05:00Z"),
        _attempt("attempt-3", "Failed", "2026-01-01T10:10:00Z"),
    ]
    job = _job_with_retries(
        2, failed=3, conditions=[{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}]
    )
    for ordered in (pods, pods[::-1]):
        result = _run_with_pods(ordered, job)
        assert result.stdout == "logs of attempt-3"
        assert result.backend_metadata["pod_name"] == "attempt-3"


@pytest.mark.parametrize("interrupt", [DagsterExecutionInterruptedError, KeyboardInterrupt])
def test_an_interrupted_poll_deletes_the_job(interrupt) -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(active=1)
    with patch("time.sleep", side_effect=interrupt), pytest.raises(interrupt):
        run_kubernetes_job(["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api)
    name = jobs_api.create_namespaced_job.call_args.kwargs["body"]["metadata"]["name"]
    jobs_api.delete_namespaced_job.assert_called_once_with(name, "data", propagation_policy="Background")


def test_a_failing_deletion_does_not_mask_the_interrupt() -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(active=1)
    jobs_api.delete_namespaced_job.side_effect = RuntimeError("forbidden")
    with patch("time.sleep", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        run_kubernetes_job(["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api)
    jobs_api.delete_namespaced_job.assert_called_once()


def test_a_poll_timeout_collects_logs_then_deletes_the_job_and_still_reports_timeout() -> None:
    order: list[str] = []
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(active=1)
    jobs_api.delete_namespaced_job.side_effect = lambda *a, **k: order.append("delete")
    pod = MagicMock()
    pod.metadata.name = "pod-1"
    core_api.list_namespaced_pod.return_value = MagicMock(items=[pod])
    core_api.read_namespaced_pod_log.side_effect = lambda **k: order.append("logs") or "last words"
    with patch("time.sleep"), patch("time.monotonic", side_effect=[0, 61]):
        result = run_kubernetes_job(
            ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
        )
    assert result.status == STATUS_TIMEOUT
    assert result.stdout == "last words"
    assert result.backend_metadata["pod_name"] == "pod-1"
    assert order == ["logs", "delete"]
    name = jobs_api.create_namespaced_job.call_args.kwargs["body"]["metadata"]["name"]
    jobs_api.delete_namespaced_job.assert_called_once_with(name, "data", propagation_policy="Background")


@pytest.mark.parametrize(
    "job",
    [
        _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}]),
        _job(failed=1, conditions=[{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}]),
        _job(failed=1, conditions=[{"type": "Failed", "status": "True", "reason": "DeadlineExceeded"}]),
    ],
)
def test_a_job_in_a_final_state_is_not_deleted(job) -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = job
    core_api.list_namespaced_pod.return_value = MagicMock(items=[])
    run_kubernetes_job(["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api)
    jobs_api.delete_namespaced_job.assert_not_called()


class _ApiError(Exception):
    """The kubernetes client's `ApiException` carries the HTTP status as `status`."""

    def __init__(self, status: int) -> None:
        super().__init__(f"({status})")
        self.status = status


@pytest.mark.parametrize("error", [_ApiError(503), _ApiError(429), ConnectionResetError("reset by peer")])
def test_a_transient_poll_error_is_retried_and_keeps_the_job(error) -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    done = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    jobs_api.read_namespaced_job.side_effect = [_job(active=1), error, done]
    core_api.list_namespaced_pod.return_value = MagicMock(items=[])
    with patch("time.sleep"):
        result = run_kubernetes_job(
            ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
        )
    assert result.status == STATUS_SUCCEEDED
    jobs_api.delete_namespaced_job.assert_not_called()


def test_a_non_transient_poll_error_propagates_and_deletes_the_job() -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.side_effect = _ApiError(403)
    with patch("time.sleep"), pytest.raises(_ApiError):
        run_kubernetes_job(["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api)
    jobs_api.delete_namespaced_job.assert_called_once()


def test_transient_poll_errors_until_the_deadline_propagate_and_delete_the_job() -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.side_effect = _ApiError(503)
    with patch("time.sleep"), patch("time.monotonic", side_effect=[0, 1, 61]), pytest.raises(_ApiError):
        run_kubernetes_job(["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api)
    assert jobs_api.read_namespaced_job.call_count == 2
    jobs_api.delete_namespaced_job.assert_called_once()


def _profile_container(tmp_path: Path, args_tail: list[str], profile_text: str = "") -> dict:
    profile = tmp_path / "profile.yml"
    profile.write_text(profile_text, encoding="utf-8")
    args = ["floe", "run", "-c", "cfg.yml", *[str(profile) if a == "<profile>" else a for a in args_tail]]
    spec = build_k8s_job_spec("floe-orders-abc", args, _runner())
    return spec["spec"]["template"]["spec"]["containers"][0]


_PROFILE_FROM_SECRET = {
    "name": "FLOE_PROFILE_CONTENT",
    "valueFrom": {"secretKeyRef": {"name": "floe-orders-abc-profile", "key": "profile.yml"}},
}


def test_a_profile_path_is_passed_to_the_job_as_content(tmp_path: Path) -> None:
    text = "version: 1\nstorage:\n  password: hunter2\n"
    container = _profile_container(tmp_path, ["-p", "<profile>", "--entities", "orders"], text)
    assert container["args"] == ["run", "-c", "cfg.yml", "-p", "env:FLOE_PROFILE_CONTENT", "--entities", "orders"]
    assert str(tmp_path) not in " ".join(container["args"])
    env = {e["name"]: e for e in container["env"]}
    # a Job spec is readable with `get jobs`: the profile's literal values go to the Job's own Secret
    assert env["FLOE_PROFILE_CONTENT"] == _PROFILE_FROM_SECRET
    assert "hunter2" not in repr(container)
    assert env["LOG_LEVEL"]["value"] == "INFO"


def test_the_long_profile_flag_is_replaced_too(tmp_path: Path) -> None:
    container = _profile_container(tmp_path, ["--profile", "<profile>"], "a: 1\n")
    assert container["args"] == ["run", "-c", "cfg.yml", "-p", "env:FLOE_PROFILE_CONTENT"]
    assert _PROFILE_FROM_SECRET in container["env"]


def _run_with_profile(tmp_path: Path, jobs_api: MagicMock, core_api: MagicMock) -> None:
    profile = tmp_path / "profile.yml"
    profile.write_text("password: hunter2\n", encoding="utf-8")
    jobs_api.create_namespaced_job.return_value = {"metadata": {"uid": "job-uid-1"}}
    jobs_api.read_namespaced_job.return_value = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    core_api.list_namespaced_pod.return_value = MagicMock(items=[])
    run_kubernetes_job(
        ["floe", "run", "-c", "cfg.yml", "-p", str(profile)],
        entity="orders",
        runner=_runner(),
        jobs_api=jobs_api,
        core_api=core_api,
    )


def test_a_profile_secret_is_created_owned_by_the_job(tmp_path: Path) -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    _run_with_profile(tmp_path, jobs_api, core_api)
    name = jobs_api.create_namespaced_job.call_args.kwargs["body"]["metadata"]["name"]
    core_api.create_namespaced_secret.assert_called_once()
    assert core_api.create_namespaced_secret.call_args.kwargs == {
        "namespace": "data",
        "body": {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": f"{name}-profile",
                "namespace": "data",
                "labels": {"app": "floe-runner"},
                "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "job-uid-1"}],
            },
            "stringData": {"profile.yml": "password: hunter2\n"},
        },
    }


def test_a_profile_removed_after_submission_still_fills_the_secret(tmp_path: Path) -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    profile = tmp_path / "profile.yml"
    profile.write_text("password: hunter2\n", encoding="utf-8")

    def create_job(**_: object) -> dict:
        profile.unlink()
        return {"metadata": {"uid": "job-uid-1"}}

    jobs_api.create_namespaced_job.side_effect = create_job
    jobs_api.read_namespaced_job.return_value = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    core_api.list_namespaced_pod.return_value = MagicMock(items=[])
    run_kubernetes_job(
        ["floe", "run", "-c", "cfg.yml", "-p", str(profile)],
        entity="orders",
        runner=_runner(),
        jobs_api=jobs_api,
        core_api=core_api,
    )
    assert core_api.create_namespaced_secret.call_args.kwargs["body"]["stringData"] == {
        "profile.yml": "password: hunter2\n"
    }
    jobs_api.delete_namespaced_job.assert_not_called()


def test_a_failed_profile_secret_deletes_the_job(tmp_path: Path) -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    core_api.create_namespaced_secret.side_effect = RuntimeError("secrets is forbidden")
    with pytest.raises(RuntimeError, match="forbidden"):
        _run_with_profile(tmp_path, jobs_api, core_api)
    jobs_api.read_namespaced_job.assert_not_called()
    jobs_api.delete_namespaced_job.assert_called_once()


def test_a_run_without_a_local_profile_creates_no_secret() -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])
    core_api.list_namespaced_pod.return_value = MagicMock(items=[])
    run_kubernetes_job(
        ["floe", "run", "-p", "s3://bucket/profile.yml"],
        entity="orders",
        runner=_runner(),
        jobs_api=jobs_api,
        core_api=core_api,
    )
    core_api.create_namespaced_secret.assert_not_called()


def test_a_remote_profile_passes_through(tmp_path: Path) -> None:
    args = ["floe", "run", "-c", "cfg.yml", "-p", "s3://bucket/profile.yml"]
    container = build_k8s_job_spec("floe-orders-abc", args, _runner())["spec"]["template"]["spec"]["containers"][0]
    assert container["args"] == ["run", "-c", "cfg.yml", "-p", "s3://bucket/profile.yml"]
    assert "FLOE_PROFILE_CONTENT" not in {e["name"] for e in container["env"]}


def test_a_run_without_a_profile_is_unchanged() -> None:
    container = build_k8s_job_spec("floe-orders-abc", ["floe", "run", "-c", "cfg.yml"], _runner())["spec"]["template"][
        "spec"
    ]["containers"][0]
    assert container["args"] == ["run", "-c", "cfg.yml"]
    assert container["env"] == [{"name": "LOG_LEVEL", "value": "INFO"}]


def _follow_apis(job_states: list[dict], follow_response):
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.side_effect = job_states
    pod = MagicMock()
    pod.metadata.name = "pod-1"
    core_api.list_namespaced_pod.return_value = MagicMock(items=[pod])

    def pod_log(**kwargs):
        if kwargs.get("follow"):
            if isinstance(follow_response, Exception):
                raise follow_response
            return follow_response
        return "end-read log"

    core_api.read_namespaced_pod_log.side_effect = pod_log
    return jobs_api, core_api


def _complete() -> dict:
    return _job(succeeded=1, conditions=[{"type": "Complete", "status": "True"}])


def test_follow_kubernetes_job_yields_events_before_the_job_completes() -> None:
    jobs_api, core_api = _follow_apis(
        [_job(active=1), _complete()], io.BytesIO(b'{"event": "a"}\nnot json\n{"event": "b"}\n')
    )
    gen = follow_kubernetes_job(
        ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
    )
    events = []
    for _ in _until_return(gen, events):
        assert jobs_api.read_namespaced_job.call_count == 1  # the Complete read has not happened yet
    result = events.pop()
    assert events == [{"event": "a"}, {"event": "b"}]
    assert result.status == STATUS_SUCCEEDED
    assert result.stdout == "end-read log"
    assert core_api.read_namespaced_pod_log.call_args_list[0].kwargs["follow"] is True


def _until_return(gen, sink: list):
    """Iterate `gen`, appending each event to `sink`, then its return value."""
    while True:
        try:
            event = next(gen)
        except StopIteration as stop:
            sink.append(stop.value)
            return
        sink.append(event)
        yield event


def test_follow_kubernetes_job_falls_back_to_the_log_read_at_the_end_when_the_follow_fails() -> None:
    jobs_api, core_api = _follow_apis([_job(active=1), _job(active=1), _complete()], RuntimeError("pod Pending"))
    gen = follow_kubernetes_job(
        ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
    )
    out: list = []
    with patch("time.sleep") as sleep:
        list(_until_return(gen, out))
    assert len(out) == 1  # no event, just the RunResult
    assert out[0].status == STATUS_SUCCEEDED
    assert out[0].stdout == "end-read log"
    assert sleep.call_count == 2  # a failed follow is retried at the next poll


def test_closing_follow_kubernetes_job_early_deletes_the_job() -> None:
    response = io.BytesIO(b'{"event": "a"}\n{"event": "b"}\n')
    jobs_api, core_api = _follow_apis([_job(active=1)], response)
    gen = follow_kubernetes_job(
        ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
    )
    assert next(gen) == {"event": "a"}
    gen.close()
    name = jobs_api.create_namespaced_job.call_args.kwargs["body"]["metadata"]["name"]
    jobs_api.delete_namespaced_job.assert_called_once_with(name, "data", propagation_policy="Background")
    assert response.closed


def test_follow_kubernetes_job_follows_the_replacement_pod_of_a_retry() -> None:
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.side_effect = [_job(active=1), _job(active=1), _complete()]
    pods = [MagicMock(), MagicMock()]
    pods[0].metadata.name, pods[1].metadata.name = "attempt-1", "attempt-2"
    core_api.list_namespaced_pod.side_effect = [MagicMock(items=[pods[0]]), MagicMock(items=[pods[1]])] + [
        MagicMock(items=[pods[1]])
    ] * 3
    logs = {"attempt-1": b'{"event": "a"}\n', "attempt-2": b'{"event": "b"}\n'}

    def pod_log(name, **kwargs):
        return io.BytesIO(logs[name]) if kwargs.get("follow") else "end-read log"

    core_api.read_namespaced_pod_log.side_effect = pod_log
    out: list = []
    gen = follow_kubernetes_job(
        ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
    )
    with patch("time.sleep"):
        list(_until_return(gen, out))
    assert out[:2] == [{"event": "a"}, {"event": "b"}]


def test_follow_kubernetes_job_stops_following_at_the_deadline_and_deletes_the_job() -> None:
    jobs_api, core_api = _follow_apis([_job(active=1)] * 3, io.BytesIO(b"not json\n" * 5 + b'{"event": "late"}\n'))
    gen = follow_kubernetes_job(
        ["floe", "run"], entity="orders", runner=_runner(), jobs_api=jobs_api, core_api=core_api
    )
    out: list = []
    clock = itertools.chain([0, 1, 1], itertools.repeat(100))  # the deadline passes while the log is consumed
    with patch("time.sleep"), patch("time.monotonic", side_effect=clock):
        list(_until_return(gen, out))
    assert len(out) == 1  # no event, just the RunResult
    assert out[0].status == STATUS_TIMEOUT
    jobs_api.delete_namespaced_job.assert_called_once()
