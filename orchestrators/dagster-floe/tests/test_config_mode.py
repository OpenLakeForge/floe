"""Assets and jobs built from the Floe config (manifest built in memory) match manifest mode."""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from dagster import SourceAsset, materialize

floe = pytest.importorskip("floe")
if not hasattr(floe, "build_manifest"):
    pytest.skip("needs the Floe Python core", allow_module_level=True)

from floe_dagster.assets import load_floe_assets
from floe_dagster.definitions import build_definitions, build_job_run_config_from_manifest
from floe_dagster.kubernetes_runner import run_kubernetes_job
from floe_dagster.manifest_model import ManifestRunnerDefinition
from floe_dagster.runner import InProcessRunner, LocalRunner, RunResult

EXAMPLE = Path(__file__).parents[1] / "example" / "config.yml"
PROFILE = """\
apiVersion: floe/v1
kind: EnvironmentProfile
metadata: {name: prod}
execution:
  runner: {type: kubernetes_job, image: registry/floe:0.8, namespace: floe-prod}
  orchestration: {strategy: sequential}
"""


@pytest.fixture
def paths(tmp_path: Path) -> tuple[str, str, str]:
    config, profile, manifest = tmp_path / "config.yml", tmp_path / "prod.yml", tmp_path / "m.json"
    shutil.copy(EXAMPLE, config)
    profile.write_text(PROFILE)
    manifest.write_text(json.dumps(floe.build_manifest(str(config), str(profile))))
    return str(config), str(profile), str(manifest)


def _k8s_args(tags: dict[str, str] | None = None, **source: str) -> tuple[list[str], list[list[str]]]:
    """Asset keys, and the command each materialized entity's Kubernetes Job runs."""
    calls: list[list[str]] = []

    def job(args: list[str], **_: object) -> RunResult:
        calls.append(args)
        return RunResult(stdout="", stderr="", exit_code=0, status="succeeded")

    defs = load_floe_assets(**source, runner=LocalRunner(), domains=["sales"])
    assets = list(defs.assets or [])
    with patch("floe_dagster.kubernetes_runner.run_kubernetes_job", job):
        materialize(assets, raise_on_error=False, tags=tags)
    keys = sorted(k.to_user_string() for a in assets for k in ([a.key] if isinstance(a, SourceAsset) else a.keys))
    return keys, sorted(calls)


def test_config_mode_matches_manifest_mode_but_runs_with_config_and_profile(paths) -> None:
    config, profile, manifest = paths
    manifest_keys, manifest_calls = _k8s_args(manifest_path=manifest)
    config_keys, config_calls = _k8s_args(config_path=config, profile_path=profile)
    assert config_keys == manifest_keys
    assert {k.split("/")[0] for k in manifest_keys} == {"sales"}
    tail = ["--log-format", "json", "--quiet", "--entities"]
    assert manifest_calls == [["floe", "run", "--manifest", manifest, *tail, e] for e in ("invoices", "orders")]
    assert config_calls == [["floe", "run", "-c", config, "-p", profile, *tail, e] for e in ("invoices", "orders")]

    jobs = lambda defs: sorted(j.name for j in defs.resolve_all_job_defs())
    runner = LocalRunner()
    assert jobs(build_definitions(config_path=config, profile_path=profile, runner=runner)) == jobs(
        build_definitions(manifest_path=manifest, runner=runner)
    )
    run_config = build_job_run_config_from_manifest(config_path=config, profile_path=profile)
    assert run_config == build_job_run_config_from_manifest(manifest) is not None


def test_manifest_path_and_config_path_are_exclusive(paths) -> None:
    config, _, manifest = paths
    with pytest.raises(ValueError, match="exactly one of"):
        load_floe_assets(manifest_path=manifest, config_path=config, runner=LocalRunner())


def test_in_process_runner_runs_from_the_config_and_profile(paths) -> None:
    config, _, _ = paths
    calls: list[tuple[str, dict[str, object]]] = []

    class Outcome:
        summary = {"run": {"exit_code": 0}}

    def run(config_path: str, **kwargs: object) -> Outcome:
        calls.append((config_path, kwargs))
        return Outcome()

    # no profile: the example's default runner is local_process, which runs in process
    defs = load_floe_assets(config_path=config, runner=InProcessRunner(), domains=["sales"])
    with patch.object(floe, "run", run):
        result = materialize(list(defs.assets or []), raise_on_error=False)
    run_id = lambda e: f"{result.run_id}_{hashlib.sha1(f'sales__{e}'.encode()).hexdigest()[:16]}"  # one per entity
    expected = [
        (config, {"entities": [e], "run_id": run_id(e), "full_refresh": False, "profile_path": None})
        for e in ("invoices", "orders")
    ]
    assert sorted(calls, key=str) == expected


def test_full_refresh_run_tag_adds_the_flag_to_kubernetes_job_runs(paths) -> None:
    _, _, manifest = paths
    tail = ["--log-format", "json", "--quiet", "--entities"]
    _, tagged = _k8s_args(tags={"floe/full_refresh": "true"}, manifest_path=manifest)
    _, untagged = _k8s_args(manifest_path=manifest)
    assert tagged == [
        ["floe", "run", "--manifest", manifest, *tail, e, "--full-refresh"] for e in ("invoices", "orders")
    ]
    assert untagged == [["floe", "run", "--manifest", manifest, *tail, e] for e in ("invoices", "orders")]


def test_full_refresh_run_tag_runs_in_process_with_full_refresh(paths) -> None:
    config, _, _ = paths
    calls: list[object] = []

    class Outcome:
        summary = {"run": {"exit_code": 0}}

    def run(config_path: str, **kwargs: object) -> Outcome:
        calls.append(kwargs["full_refresh"])
        return Outcome()

    defs = load_floe_assets(config_path=config, runner=InProcessRunner(), domains=["sales"])
    with patch.object(floe, "run", run):
        materialize(list(defs.assets or []), raise_on_error=False, tags={"floe/full_refresh": "true"})
        materialize(list(defs.assets or []), raise_on_error=False)
    assert calls == [True, True, False, False]


def _domain_op_names(config: str, profile: str, **kwargs: str) -> set[str]:
    defs = load_floe_assets(config_path=config, profile_path=profile, runner=LocalRunner(), **kwargs)
    return {a.op.name for a in defs.assets or [] if not isinstance(a, SourceAsset) and a.op.name.startswith("floe_")}


def test_manifest_name_keeps_domain_op_names_across_config_edits(paths) -> None:
    config, profile, _ = paths
    Path(profile).write_text(PROFILE.replace("namespace: floe-prod", "namespace: floe-prod, job_scope: domain"))
    named_before = _domain_op_names(config, profile, manifest_name="sales")
    unnamed_before = _domain_op_names(config, profile)
    assert named_before and unnamed_before

    with open(config, "a") as f:
        f.write("\n# an edit that changes the checksum\n")
    assert _domain_op_names(config, profile, manifest_name="sales") == named_before
    assert all(name.startswith("floe_sales__") for name in named_before)
    assert _domain_op_names(config, profile) != unnamed_before  # without a name, as today


def test_manifest_name_needs_config_path(paths) -> None:
    _, _, manifest = paths
    with pytest.raises(ValueError, match="manifest_name= needs config_path="):
        load_floe_assets(manifest_path=manifest, manifest_name="sales", runner=LocalRunner())


def _submitted(config: str, *tail: str) -> tuple[dict, dict | None]:
    """The pod spec of the Job that runs `-c <config>`, and its Secret."""
    jobs_api, core_api = MagicMock(), MagicMock()
    jobs_api.read_namespaced_job.return_value = {
        "status": {"succeeded": 1, "conditions": [{"type": "Complete", "status": "True"}]}
    }
    core_api.list_namespaced_pod.return_value = MagicMock(items=[])
    runner = ManifestRunnerDefinition.from_dict({"type": "kubernetes_job", "image": "floe", "namespace": "data"})
    args = ["floe", "run", "-c", config, *tail]
    run_kubernetes_job(args, entity="orders", runner=runner, jobs_api=jobs_api, core_api=core_api)
    pod = jobs_api.create_namespaced_job.call_args.kwargs["body"]["spec"]["template"]["spec"]
    secret = core_api.create_namespaced_secret.call_args
    return pod, secret and secret.kwargs["body"]


def test_1047_a_job_gets_every_file_of_the_config_at_its_own_path(tmp_path: Path) -> None:
    project, shared = tmp_path / "project", tmp_path / "shared"
    texts = {
        project / "floe.yml": 'version: "1.0"\nenv: {file: ../shared/vars.yml}\n'
        'include: {domains: ["domains/*/_domain.yml"]}\n',
        shared / "vars.yml": "PREFIX: daily\n",
        project / "domains/sales/_domain.yml": "name: sales\n",
        project / "domains/sales/orders.yml": """\
name: orders
source: {format: csv, path: "./in/{{PREFIX}}/orders.csv"}
sink: {accepted: {format: parquet, path: ./out/orders}}
policy: {severity: warn}
schema: {columns: [{name: id, type: string}]}
""",
    }
    for path, text in texts.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    link = tmp_path / "current.yml"  # Floe reads a symlinked config beside its target
    link.symlink_to(project / "floe.yml")
    pod, secret = _submitted(str(link), "--entities", "orders")
    [container] = pod["containers"]
    assert container["args"] == ["run", "-c", str(project / "floe.yml"), "--entities", "orders"]
    assert secret is not None
    assert {m["mountPath"]: secret["stringData"][m["subPath"]] for m in container["volumeMounts"]} == {
        str(path): text for path, text in texts.items()
    }
    [volume] = pod["volumes"]
    assert volume["secret"] == {"secretName": secret["metadata"]["name"]}
    assert {m["name"] for m in container["volumeMounts"]} == {volume["name"]}


def test_1047_the_profile_and_the_config_share_one_secret(paths) -> None:
    config, profile, _ = paths
    pod, secret = _submitted(config, "-p", profile)
    assert pod["containers"][0]["args"] == ["run", "-c", config, "-p", "env:FLOE_PROFILE_CONTENT"]
    assert secret is not None
    assert secret["stringData"] == {"profile.yml": PROFILE, "config-0.yml": Path(config).read_text()}


def test_1047_a_config_that_only_the_image_has_is_left_to_it() -> None:
    pod, secret = _submitted("/work/only-in-the-image.yml")
    assert pod["containers"][0]["args"] == ["run", "-c", "/work/only-in-the-image.yml"]
    assert secret is None
    assert "volumes" not in pod


def test_1047_the_config_is_read_with_floes_yaml_rules(paths) -> None:
    config = Path(paths[0])
    config.write_text(config.read_text() + "\nenv: {file: on}\n")  # a string to Floe, a boolean to PyYAML
    (config.parent / "on").write_text("PREFIX: daily\n")
    pod, _ = _submitted(str(config))
    assert [m["mountPath"] for m in pod["containers"][0]["volumeMounts"]] == [str(config), str(config.parent / "on")]
