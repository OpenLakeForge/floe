from __future__ import annotations

import copy
import itertools
import json
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

from dagster import AssetKey, AssetSelection, DagsterInstance, materialize

from floe_dagster.asset_checks import FLOE_CHECK_NAMES
from floe_dagster.assets import build_floe_asset_defs
from floe_dagster.definitions import build_definitions_from_manifest_paths
from floe_dagster.runner import LocalRunner, Runner, RunResult

FIXTURE = Path(__file__).parent / "fixtures" / "manifest.json"
NAMES = ["orders", "returns", "refunds"]


def _manifest(
    tmp_path: Path, *, job_scope: str | None = "domain", split_runner: bool = False, domain: str = "sales"
) -> Path:
    payload = json.loads(FIXTURE.read_text(encoding="utf-8"))
    template = next(e for e in payload["entities"] if e["name"] == "orders")
    payload["entities"] = []
    for name in NAMES:
        entity = copy.deepcopy(template)
        entity["name"] = name
        entity["asset_key"] = ["sales", name]
        entity["domain"] = domain
        payload["entities"].append(entity)
    payload["runners"]["definitions"]["k8s"]["job_scope"] = job_scope
    payload["runners"]["definitions"]["k8s"]["domain_resources"] = {domain: {"cpu": "2", "memory_mb": 4096}}
    if split_runner:
        payload["runners"]["definitions"]["k8s_big"] = payload["runners"]["definitions"]["k8s"]
        payload["entities"][-1]["runner"] = "k8s_big"
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _summary(tmp_path: Path, statuses: dict[str, str], reports: dict[str, dict[str, Any]] | None = None) -> str:
    files: dict[str, str | None] = dict.fromkeys(statuses)
    for name, report in (reports or {}).items():
        files[name] = str(tmp_path / f"{name}.json")
        Path(files[name]).write_text(json.dumps(report), encoding="utf-8")
    summary = {
        "entities": [
            {"name": n, "status": s, "results": {"rows_total": 10, "accepted_total": 10}, "report_file": files[n]}
            for n, s in statuses.items()
        ]
    }
    path = tmp_path / "summary.json"
    path.write_text(json.dumps(summary), encoding="utf-8")
    return str(path)


class _Followed:
    """The streamed pod-log response: iterates lines, has `close()`."""

    def __init__(self, events: Iterator[dict]) -> None:
        self._lines = (json.dumps(event).encode() + b"\n" for event in events)

    def __iter__(self) -> Iterator[bytes]:
        return self._lines

    def close(self) -> None:
        pass


def _entity_finished(tmp_path: Path, name: str, status: str = "success", *, report: bool = True) -> dict:
    event: dict[str, Any] = {
        "event": "entity_finished",
        "run_id": "r1",
        "name": name,
        "status": status,
        "files": 1,
        "rows": 10,
        "accepted": 10,
        "rejected": 0,
        "warnings": 0,
        "errors": 0,
    }
    if report:
        path = tmp_path / f"{name}.run.json"
        path.write_text(
            json.dumps({"timings_ms": {"list_ms": 3}, "policy": {"max_rejection_rate": 0.25}}), encoding="utf-8"
        )
        event["report_uri"] = str(path)
    return event


def _run(
    tmp_path: Path,
    statuses: dict[str, str],
    *,
    exit_code: int = 0,
    selection=None,
    events: list[dict] | None = None,
    instance: DagsterInstance | None = None,
    reports: dict[str, dict[str, Any]] | None = None,
    follow: Callable[[], Iterator[dict]] | None = None,
    crash: bool = False,
    **manifest_kw: Any,
):
    """Materialize with the Kubernetes client mocked; returns the result and the Job API mock."""
    manifest = _manifest(tmp_path, **manifest_kw)
    jobs_api, core_api = MagicMock(), MagicMock()
    ok = {"type": "Complete", "status": "True"}
    final = {
        "status": {
            "succeeded": int(exit_code == 0),
            "failed": int(exit_code != 0),
            "conditions": [ok] if exit_code == 0 else [],
        }
    }
    jobs_api.read_namespaced_job.return_value = final
    if follow is not None:  # the Job is running when first read: the log is followed, then it is final
        jobs_api.read_namespaced_job.side_effect = itertools.chain([{"status": {"active": 1}}], itertools.repeat(final))
    finished = {
        "event": "run_finished",
        "run_id": "r1",
        "status": "success",
        "exit_code": exit_code,
        "summary_uri": _summary(tmp_path, statuses, reports),
    }
    core_api.list_namespaced_pod.return_value.items = [{"metadata": {"name": "pod-1"}}]
    end_read = "\n".join(json.dumps(e) for e in [*(events or []), *([] if crash else [finished])])

    def pod_log(**kwargs):
        return _Followed(follow()) if kwargs.get("follow") and follow else end_read

    core_api.read_namespaced_pod_log.side_effect = pod_log
    with (
        patch("floe_dagster.kubernetes_runner._make_batch_client", return_value=jobs_api),
        patch("floe_dagster.kubernetes_runner._make_core_client", return_value=core_api),
    ):
        assets, sources, _ = build_floe_asset_defs(manifest_path=str(manifest), runner=LocalRunner())
        result = materialize([*assets, *sources], selection=selection, raise_on_error=False, instance=instance)
    return result, jobs_api


def _args(jobs_api: MagicMock) -> list[str]:
    return jobs_api.create_namespaced_job.call_args.kwargs["body"]["spec"]["template"]["spec"]["containers"][0]["args"]


def _entities_arg(jobs_api: MagicMock) -> str:
    args = _args(jobs_api)
    return args[args.index("--entities") + 1]


def _materialized(result) -> set[str]:
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}


def test_domain_scope_runs_the_entities_in_one_job_with_a_materialization_each(tmp_path: Path) -> None:
    result, jobs_api = _run(tmp_path, dict.fromkeys(NAMES, "success"))

    assert result.success
    jobs_api.create_namespaced_job.assert_called_once()
    args = _args(jobs_api)
    assert args[args.index("--domain") + 1] == "sales"  # every entity of the domain: no list
    assert "--entities" not in args
    assert _materialized(result) == {"sales/orders", "sales/returns", "sales/refunds"}
    assert args[args.index("--run-id") + 1].startswith(f"{result.run_id}_")  # one Floe run id per group


def test_domain_scope_bounds_the_floe_run_id_for_a_long_domain_name(tmp_path: Path) -> None:
    result, jobs_api = _run(tmp_path, dict.fromkeys(NAMES, "success"), domain="a" * 220)

    assert result.success
    args = _args(jobs_api)
    run_id = args[args.index("--run-id") + 1]  # names `run_<run_id>` on disk: 255 bytes at most
    assert len(run_id) == len(result.run_id) + 17
    assert run_id.startswith(f"{result.run_id}_")


def test_domain_scope_job_carries_the_dagster_run_for_lineage(tmp_path: Path) -> None:
    result, jobs_api = _run(tmp_path, dict.fromkeys(NAMES, "success"))

    body = jobs_api.create_namespaced_job.call_args.kwargs["body"]
    env = {e["name"]: e.get("value") for e in body["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["DAGSTER_RUN_ID"] == result.run_id
    assert env["DAGSTER_JOB_NAME"]
    assert body["metadata"]["labels"]["dagster/run-id"] == result.run_id


def test_domain_scope_subset_runs_only_the_selected_entities(tmp_path: Path) -> None:
    selection = [AssetKey(["sales", "orders"]), AssetKey(["sales", "refunds"])]
    result, jobs_api = _run(tmp_path, {"orders": "success", "refunds": "success"}, selection=selection)

    assert result.success
    jobs_api.create_namespaced_job.assert_called_once()
    assert _entities_arg(jobs_api) == "orders,refunds"
    assert _materialized(result) == {"sales/orders", "sales/refunds"}


def test_domain_scope_a_group_short_of_the_whole_domain_keeps_the_entity_list(tmp_path: Path) -> None:
    """`refunds` runs on another runner, so the Job's entities are not the manifest's whole domain."""
    selection = [AssetKey(["sales", "orders"]), AssetKey(["sales", "returns"])]
    result, jobs_api = _run(
        tmp_path, {"orders": "success", "returns": "success"}, selection=selection, split_runner=True
    )

    assert result.success
    assert _entities_arg(jobs_api) == "orders,returns"
    assert "--domain" not in _args(jobs_api)


def test_domain_scope_failed_entity_fails_alone_and_the_ones_before_it_materialize(tmp_path: Path) -> None:
    """The supplied summary omits refunds, so refunds is reported as not run rather than failed."""
    result, jobs_api = _run(tmp_path, {"orders": "success", "returns": "aborted"}, exit_code=2)

    assert not result.success
    jobs_api.create_namespaced_job.assert_called_once()
    assert _materialized(result) == {"sales/orders"}
    [failure] = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    message = failure.event_specific_data.error.message
    assert "entities returns; not run: refunds" in message


def _check_run_ids(result) -> set[str]:
    return {str(c.metadata["run_id"].value) for c in result.get_asset_check_evaluations()}


def test_a_crashed_domain_run_reports_the_run_id_floe_logged(tmp_path: Path) -> None:
    events = [{"event": "run_started", "run_id": "2026-01-02T03-04-05Z", "config": "c", "report_base": "r"}]
    result, jobs_api = _run(tmp_path, {}, exit_code=1, events=events, crash=True)
    assert not result.success
    assert _check_run_ids(result) == {"2026-01-02T03-04-05Z"}

    result, jobs_api = _run(tmp_path, {}, exit_code=1, crash=True)  # it died before its first event
    job = jobs_api.create_namespaced_job.call_args.kwargs["body"]["metadata"]["name"]
    assert _check_run_ids(result) == {job}


def test_a_crashed_domain_run_without_a_backend_reports_the_run_id_it_was_given(tmp_path: Path) -> None:
    given: list[str | None] = []

    class Crashing(LocalRunner):
        def run_floe_entities(self, config_uri, run_id, *args, **kwargs) -> RunResult:
            given.append(run_id)
            return RunResult(stdout="", stderr="", exit_code=1)

        stream_floe_entities = Runner.stream_floe_entities

    assets, sources, _ = build_floe_asset_defs(manifest_path=str(_manifest(tmp_path)), runner=Crashing())
    result = materialize([*assets, *sources], raise_on_error=False)
    assert _check_run_ids(result) == set(given)


def test_domain_scope_failure_carries_the_failure_report_evidence(tmp_path: Path) -> None:
    failure = tmp_path / "run.failure.json"
    failure.write_text(
        json.dumps(
            {
                "error": {"type": "FloeStorageError", "code": None, "message": "boom"},
                "entities": [
                    {"name": "sales.orders", "state": "failed"},
                    {"name": "sales.returns", "state": "not_started"},
                    {"name": "sales.refunds", "state": "unknown"},
                ],
            }
        ),
        encoding="utf-8",
    )
    events = [{"event": "log", "code": "run_failure_report", "message": f"run failure report: {failure}"}]
    result, _ = _run(tmp_path, {"orders": "failed"}, exit_code=1, events=events)

    [step] = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    meta = {k: getattr(v, "value", v) for k, v in step.event_specific_data.user_failure_data.metadata.items()}
    assert meta["floe/failure_report_uri"] == str(failure)
    assert meta["floe/entity_states"] == {
        "sales.orders": "failed",
        "sales.returns": "not_started",
        "sales.refunds": "unknown",
    }


def test_domain_scope_outputs_carry_entity_and_output_metadata(tmp_path: Path) -> None:
    manifest = _manifest(tmp_path)
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    for entity in payload["entities"]:
        entity["policy_severity"] = "reject"
    manifest.write_text(json.dumps(payload), encoding="utf-8")

    assets, _, _ = build_floe_asset_defs(manifest_path=str(manifest), runner=LocalRunner())
    [domain_asset] = assets
    seen = {(spec.metadata["floe/entity"], spec.metadata["floe/output"]): spec.key for spec in domain_asset.specs}
    assert seen == {
        (name, output): AssetKey(["sales", *segment, name])
        for name in NAMES
        for output, segment in (("accepted", []), ("rejected", ["rejected"]))
    }


def test_entity_scope_is_unchanged_when_job_scope_is_unset(tmp_path: Path) -> None:
    result, jobs_api = _run(tmp_path, {"orders": "success"}, job_scope=None, selection=[AssetKey(["sales", "orders"])])

    assert result.success
    assert jobs_api.create_namespaced_job.call_args.kwargs["body"]["metadata"]["name"].startswith("floe-orders-")
    assert _entities_arg(jobs_api) == "orders"


def test_an_entity_with_its_own_runner_gets_its_own_domain_asset(tmp_path: Path) -> None:
    manifest = _manifest(tmp_path)
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    payload["runners"]["definitions"]["k8s_big"] = payload["runners"]["definitions"]["k8s"]
    payload["entities"][-1]["runner"] = "k8s_big"
    manifest.write_text(json.dumps(payload), encoding="utf-8")

    assets, _, _ = build_floe_asset_defs(manifest_path=str(manifest), runner=LocalRunner())

    assert len({a.node_def.name for a in assets}) == 2


def test_each_output_keeps_its_own_entitys_source(tmp_path: Path) -> None:
    assets, _, _ = build_floe_asset_defs(manifest_path=str(_manifest(tmp_path)), runner=LocalRunner())
    [domain] = assets
    assert domain.asset_deps[AssetKey(["sales", "orders"])] == {AssetKey(["sales", "orders_source"])}
    assert domain.asset_deps[AssetKey(["sales", "refunds"])] == {AssetKey(["sales", "refunds_source"])}


def test_a_checks_only_selection_still_runs_the_entity(tmp_path: Path) -> None:
    assets, _, _ = build_floe_asset_defs(manifest_path=str(_manifest(tmp_path)), runner=LocalRunner())
    selection = AssetSelection.checks(
        *(k for k in assets[0].check_keys if k.asset_key == AssetKey(["sales", "orders"]))
    )
    result, jobs_api = _run(tmp_path, {"orders": "success"}, selection=selection)

    assert result.success
    assert _entities_arg(jobs_api) == "orders"
    assert _materialized(result) == set()
    assert len(result.get_asset_check_evaluations()) == len(FLOE_CHECK_NAMES)


def test_a_later_entity_aborting_does_not_fail_the_checks_of_an_earlier_one(tmp_path: Path) -> None:
    result, _ = _run(tmp_path, {"orders": "success", "returns": "aborted"}, exit_code=2)
    orders = [c for c in result.get_asset_check_evaluations() if c.asset_key == AssetKey(["sales", "orders"])]
    assert orders
    assert all(c.passed for c in orders)


def test_a_failed_backend_fails_the_step_even_when_every_entity_succeeded(tmp_path: Path) -> None:
    result, _ = _run(tmp_path, dict.fromkeys(NAMES, "success"), exit_code=1)

    assert not result.success
    assert _materialized(result) == {"sales/orders", "sales/returns", "sales/refunds"}  # outcomes are kept


def test_two_manifests_with_one_domain_and_runner_load_together(tmp_path: Path) -> None:
    first = _manifest(tmp_path)
    payload = json.loads(first.read_text(encoding="utf-8"))
    payload["manifest_id"] = "other"
    payload["entities"] = payload["entities"][:1]
    payload["entities"][0]["name"] = "audit"
    payload["entities"][0]["asset_key"] = ["sales", "audit"]
    second = tmp_path / "other.json"
    second.write_text(json.dumps(payload), encoding="utf-8")

    definitions = build_definitions_from_manifest_paths(manifest_paths=[str(first), str(second)])

    assert definitions.resolve_all_job_defs()  # conflicting op names raise here


def test_runners_whose_names_sanitize_alike_get_distinct_ops(tmp_path: Path) -> None:
    manifest = _manifest(tmp_path)
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    for name in ("k8s-big", "k8s_big"):
        payload["runners"]["definitions"][name] = payload["runners"]["definitions"]["k8s"]
    payload["entities"][0]["runner"] = "k8s-big"
    payload["entities"][1]["runner"] = "k8s_big"
    manifest.write_text(json.dumps(payload), encoding="utf-8")

    definitions = build_definitions_from_manifest_paths(manifest_paths=[str(manifest)])

    assert definitions.resolve_all_job_defs()  # conflicting op names raise here


def test_source_key_fn_gives_each_domain_output_its_own_upstream(tmp_path: Path) -> None:
    assets, sources, _ = build_floe_asset_defs(
        manifest_path=str(_manifest(tmp_path)),
        runner=LocalRunner(),
        source_key_fn=lambda entity: AssetKey(["crm", entity.name]),
    )
    (domain_asset,) = assets
    assert set(domain_asset.keys_by_input_name.values()) == {AssetKey(["crm", n]) for n in NAMES}
    for name in NAMES:
        assert domain_asset.asset_deps[AssetKey(["sales", name])] == {AssetKey(["crm", name])}
    assert sources == []


def test_domain_scope_replays_the_floe_output_as_one_log_event(tmp_path: Path) -> None:
    """Every Dagster log record is an event-log write, so a finished run's lines go as one."""
    base = {"schema": "floe.log.v1", "level": "info", "run_id": "r1", "ts_ms": 1}
    events = [{**base, "event": "entity_started", "name": name} for name in NAMES]
    instance = DagsterInstance.ephemeral()

    result, _ = _run(tmp_path, dict.fromkeys(NAMES, "success"), events=events, instance=instance)

    assert result.success
    floe_logs = [
        r.user_message
        for r in instance.all_logs(result.run_id)
        if r.dagster_event is None and "floe " in r.user_message
    ]
    assert len(floe_logs) == 1
    lines = floe_logs[0].splitlines()
    assert lines[: len(NAMES)] == [f"floe entity started run_id=r1 entity={name}" for name in NAMES]
    assert lines[-1].startswith("floe run finished")


def test_domain_scope_failure_carries_the_rejection_threshold_of_the_aborted_entity(tmp_path: Path) -> None:
    policy = {"max_rejection_rate": 0.25, "rejection_rate": 0.5, "max_rejection_rate_exceeded": True}
    statuses = {"orders": "success", "returns": "aborted", "refunds": "success"}
    result, _ = _run(tmp_path, statuses, exit_code=2, reports={"returns": {"files": [], "policy": policy}})

    [event] = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    meta = event.event_specific_data.user_failure_data.metadata
    assert meta["returns/floe/max_rejection_rate"].value == 0.25
    assert meta["returns/floe/max_rejection_rate_exceeded"].value is True


def _materializations(result, key: str) -> list:
    return [e for e in result.get_asset_materialization_events() if e.asset_key.to_user_string() == key]


def test_domain_scope_yields_an_entity_before_the_next_entity_finished_is_read(tmp_path: Path) -> None:
    instance = DagsterInstance.ephemeral()
    seen: dict[str, Any] = {}

    def follow():
        yield _entity_finished(tmp_path, "orders")
        seen["orders"] = instance.get_latest_materialization_event(AssetKey(["sales", "orders"]))
        yield _entity_finished(tmp_path, "returns")
        seen["returns"] = instance.get_latest_materialization_event(AssetKey(["sales", "returns"]))
        yield _entity_finished(tmp_path, "refunds")

    result, _ = _run(tmp_path, dict.fromkeys(NAMES, "success"), instance=instance, follow=follow)

    assert result.success
    assert seen["orders"] is not None  # stored before `returns`' line was read
    assert seen["returns"] is not None
    for name in NAMES:
        assert len(_materializations(result, f"sales/{name}")) == 1
    assert len(result.get_asset_check_evaluations()) == len(FLOE_CHECK_NAMES) * len(NAMES)
    meta = _materializations(result, "sales/orders")[0].materialization.metadata
    assert meta["floe/timings/list_ms"].value == 3
    assert meta["rows"].value == 10
    assert meta["floe/max_rejection_rate"].value == 0.25  # entity-level policy metadata is streamed too
    assert not {"status", "exit_code", "summary_uri", "backend_metadata"} & set(meta)


def test_domain_scope_streamed_entities_are_not_yielded_again_at_run_end(tmp_path: Path) -> None:
    def follow():  # a re-followed log replays the first line
        yield _entity_finished(tmp_path, "orders")
        yield _entity_finished(tmp_path, "orders")

    result, _ = _run(tmp_path, dict.fromkeys(NAMES, "success"), follow=follow)

    assert result.success
    assert _materialized(result) == {"sales/orders", "sales/returns", "sales/refunds"}
    assert len(_materializations(result, "sales/orders")) == 1


def test_domain_scope_an_entity_finished_without_a_report_uri_is_yielded_at_run_end(tmp_path: Path) -> None:
    def follow():  # an older Floe
        yield _entity_finished(tmp_path, "orders", report=False)

    result, _ = _run(tmp_path, dict.fromkeys(NAMES, "success"), follow=follow)

    assert result.success
    [orders] = _materializations(result, "sales/orders")
    assert {"status", "exit_code", "summary_uri"} <= set(orders.materialization.metadata)


def test_domain_scope_a_failure_after_a_streamed_entity_keeps_it_and_reports_the_rest(tmp_path: Path) -> None:
    def follow():
        yield _entity_finished(tmp_path, "orders")
        yield _entity_finished(tmp_path, "returns", "aborted", report=False)

    result, _ = _run(tmp_path, {"orders": "success", "returns": "aborted"}, exit_code=2, follow=follow)

    assert not result.success
    assert _materialized(result) == {"sales/orders"}
    [failure] = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    assert "entities returns; not run: refunds" in failure.event_specific_data.error.message
