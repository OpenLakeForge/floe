import json
from dataclasses import replace
from importlib.metadata import requires
from pathlib import Path

import pytest
from packaging.requirements import Requirement

from floe_dagster.manifest import (
    entity_table,
    load_manifest,
    render_execution_args,
    resolve_config_uri,
    resolve_entity_runner,
)
from floe_dagster.manifest_model import SUPPORTED_SPEC_VERSIONS, FloeManifest


def test_the_floe_extra_installs_only_a_floe_whose_manifest_is_accepted():
    floe = next(r for r in map(Requirement, requires("dagster-floe") or []) if r.name == "floe-python")
    major, minor = map(int, SUPPORTED_SPEC_VERSIONS[-1].split("."))

    assert floe.specifier.contains(f"{major}.{minor}.9")
    assert not floe.specifier.contains(f"{major}.{minor + 1}.0")


@pytest.mark.parametrize("spec_version", ["0.2", "0.11", "1.10", "2.0"])
def test_manifest_rejects_unsupported_spec_version(tmp_path: Path, spec_version: str):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["spec_version"] = spec_version
    manifest_path = tmp_path / "manifest.unsupported.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match=f"spec_version {spec_version} is not supported"):
        load_manifest(manifest_path)


@pytest.mark.parametrize(
    "spec_version", ["0.8", "0.9", "0.10", "1.0", "1.1", "1.2", "1.3", "1.4", "1.5", "1.6", "1.7", "1.8", "1.9"]
)
def test_manifest_accepts_floe_0_8_to_1_0(tmp_path: Path, spec_version: str):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["spec_version"] = spec_version
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    assert load_manifest(manifest_path).spec_version == spec_version


def test_manifest_rejects_rust_0_7_manifest(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = {"schema": "floe.manifest.v1"} | json.loads(fixture.read_text(encoding="utf-8"))
    payload["spec_version"] = "0.2"
    manifest_path = tmp_path / "manifest.v1.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="spec_version 0.2 is not supported"):
        load_manifest(manifest_path)


def test_manifest_accepts_the_d20_sources_index_and_project_metadata(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["metadata"] = {"project": "sales", "owner": "data", "tags": ["bronze"]}
    payload["sources"] = [{"name": "crm", "format": "csv", "uri": "s3://b/crm", "entities": ["sales.orders"]}]
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    load_manifest(manifest_path)

    del payload["sources"][0]["entities"]
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="'entities' is a required property"):
        load_manifest(manifest_path)


def test_manifest_asset_keys_and_groups():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    manifest = load_manifest(fixture)

    assert [e.asset_key for e in manifest.entities] == [["hr", "employees"], ["sales", "orders"]]
    assert [e.group_name for e in manifest.entities] == ["hr", "sales"]


def test_render_execution_args_replaces_placeholders():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    manifest = load_manifest(fixture)
    args = render_execution_args(
        manifest.execution,
        config_uri="/tmp/config.yml",
        entity_name="employees",
        run_id="run-42",
    )
    assert args == [
        "run",
        "-c",
        "/tmp/config.yml",
        "--log-format",
        "json",
        "--run-id",
        "run-42",
        "--entities",
        "employees",
    ]


def test_resolve_config_uri_with_relative_path():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    data = json.loads(fixture.read_text(encoding="utf-8"))
    manifest = load_manifest(fixture)
    resolved = resolve_config_uri(str(fixture), manifest.config_uri)
    assert resolved == str((fixture.parent / data["config_uri"]).resolve())


def test_resolve_entity_runner_prefers_entity_override():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    manifest = load_manifest(fixture)

    employees_runner = resolve_entity_runner(manifest, manifest.entities[0])
    orders_runner = resolve_entity_runner(manifest, manifest.entities[1])

    assert employees_runner.runner_type == "local_process"
    assert orders_runner.runner_type == "kubernetes_job"


def test_manifest_rejects_non_json_log_format():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["execution"]["log_format"] = "text"

    with pytest.raises(ValueError, match="execution.log_format"):
        FloeManifest.from_dict(payload)


def test_manifest_schema_rejects_unknown_top_level_key(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["unexpected_top_level"] = True
    manifest_path = tmp_path / "manifest.invalid.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="manifest schema validation failed"):
        load_manifest(manifest_path)


def test_manifest_schema_accepts_runtime_env_and_work_root(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["runtime_env"] = "image"
    payload["work_root"] = "/work"
    manifest_path = tmp_path / "manifest.runtime_env.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    manifest = load_manifest(manifest_path)
    assert manifest.manifest_id == payload["manifest_id"]


def test_manifest_schema_rejects_missing_entity_source(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    del payload["entities"][0]["source"]
    manifest_path = tmp_path / "manifest.invalid.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="manifest schema validation failed"):
        load_manifest(manifest_path)


def test_manifest_schema_accepts_extended_k8_runner_fields(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["runners"]["definitions"]["k8s"].update(
        {
            "command": ["floe"],
            "args": ["run", "-c", "{config_uri}", "--entities", "{entity_name}"],
            "timeout_seconds": 120,
            "ttl_seconds_after_finished": 60,
            "poll_interval_seconds": 5,
            "secrets": [{"name": "API_TOKEN", "secret_name": "floe-secrets", "key": "token"}],
        }
    )
    manifest_path = tmp_path / "manifest.k8.extended.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    manifest = load_manifest(manifest_path)
    k8s_runner = manifest.runners.definitions["k8s"]
    assert k8s_runner.command == ["floe"]
    assert k8s_runner.poll_interval_seconds == 5
    assert k8s_runner.secrets is not None and k8s_runner.secrets[0]["name"] == "API_TOKEN"


def test_entity_source_uri_parsed_from_source_object():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    manifest = load_manifest(fixture)

    assert manifest.entities[0].source_uri == "./in/hr/employees.csv"
    assert manifest.entities[1].source_uri == "./in/sales/orders.csv"


def test_entity_policy_severity_parsed():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    manifest = load_manifest(fixture)

    # employees uses "reject", orders uses "warn"
    assert manifest.entities[0].policy_severity == "reject"
    assert manifest.entities[1].policy_severity == "warn"


def test_entity_policy_severity_defaults_to_none_when_absent():
    # policy_severity is required and non-nullable in the manifest schema (Rust
    # ManifestEntity.policy_severity is a plain String, never absent or null for a
    # real manifest) - but the dataclass layer still tolerates an absent/null value
    # on its own, so exercise it directly via from_dict, bypassing schema validation.
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    del payload["entities"][0]["policy_severity"]

    manifest = FloeManifest.from_dict(payload)
    assert manifest.entities[0].policy_severity is None


def test_entity_table_expands_the_domain_token_of_a_glue_database():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    glue = {"name": "glue", "type_config": {"type": "glue", "region": "eu-west-1", "database": "dev_{domain}_silver"}}
    payload["catalogs"] = {"default": "glue", "definitions": [glue]}
    manifest = FloeManifest.from_dict(payload)
    entity = manifest.entities[0]

    def table(domain: str | None, namespace: str | None) -> str | None:
        iceberg = {"table": "orders", **({"namespace": namespace} if namespace else {})}
        return entity_table(manifest, replace(entity, domain=domain, iceberg=iceberg))

    assert table("Sales", None) == "glue.dev_sales_silver.orders"
    assert table("sales", "Finance EU") == "glue.dev_finance_eu_silver.orders"


def test_entity_source_resource_parsed_and_defaults_to_none():
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["entities"][0]["source"].update({"ref": "crm", "resource": "orders"})
    payload["entities"][1]["source"].pop("resource", None)

    entities = FloeManifest.from_dict(payload).entities
    assert (entities[0].source_ref, entities[0].source_resource) == ("crm", "orders")
    assert entities[1].source_resource is None


def test_manifest_schema_accepts_databricks_runner_fields(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["runners"] = {
        "default": "dbx",
        "definitions": {
            "dbx": {
                "type": "databricks_job",
                "workspace_url": "https://adb-1234.5.azuredatabricks.net",
                "existing_cluster_id": "1111-222222-abc123",
                "config_uri": "dbfs:/floe/configs/prod.yml",
                "python_file_uri": "dbfs:/floe/bin/floe_entry.py",
                "job_name": "floe-sales-prod",
                "command": "floe",
                "args": ["run", "-c", "dbfs:/floe/configs/prod.yml"],
                "poll_interval_seconds": 20,
                "timeout_seconds": 1800,
                "auth": {"service_principal_oauth_ref": "env://DATABRICKS_TOKEN"},
                "env_parameters": {"FLOE_ENV": "prod"},
            }
        },
    }
    manifest_path = tmp_path / "manifest.dbx.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    manifest = load_manifest(manifest_path)
    runner = manifest.runners.definitions["dbx"]
    assert runner.runner_type == "databricks_job"
    assert runner.command == ["floe"]
    assert runner.workspace_url == "https://adb-1234.5.azuredatabricks.net"


def test_resolve_config_uri_with_remote_manifest_relative_path():
    result = resolve_config_uri("s3://bucket/manifests/prod.json", "../configs/prod.yml")
    assert result == "s3://bucket/configs/prod.yml"


def test_resolve_config_uri_with_remote_manifest_same_dir():
    result = resolve_config_uri("s3://bucket/manifests/prod.json", "prod.yml")
    assert result == "s3://bucket/manifests/prod.yml"


def test_load_manifest_remote_uri_raises_if_fsspec_missing(monkeypatch) -> None:
    import sys

    monkeypatch.setitem(sys.modules, "fsspec", None)
    with pytest.raises(ImportError, match="fsspec"):
        load_manifest("s3://bucket/manifest.json")


def test_load_manifest_remote_uri_uses_fsspec(monkeypatch) -> None:
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    manifest_text = fixture.read_text(encoding="utf-8")

    class _FakeFile:
        def __init__(self, text):
            self._text = text

        def read(self):
            return self._text

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

    import types

    fake_fsspec = types.ModuleType("fsspec")
    fake_fsspec.open = lambda uri, *args, **kwargs: _FakeFile(manifest_text)
    monkeypatch.setitem(__import__("sys").modules, "fsspec", fake_fsspec)

    result = load_manifest("s3://bucket/test/manifest.json")
    assert result.manifest_id


def test_load_manifest_abfss_uri_uses_fsspec(monkeypatch) -> None:
    import io
    import types

    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    opened = []

    def fake_open(uri, *args, **kwargs):
        opened.append(uri)
        return io.StringIO(fixture.read_text(encoding="utf-8"))

    fake_fsspec = types.ModuleType("fsspec")
    fake_fsspec.open = fake_open
    monkeypatch.setitem(__import__("sys").modules, "fsspec", fake_fsspec)

    uri = "abfss://c@a.dfs.core.windows.net/m.json"
    assert load_manifest(uri).manifest_id
    assert opened == [uri]


def test_resolve_config_uri_abfss_manifest_resolves_relative() -> None:
    result = resolve_config_uri("abfss://c@a.dfs.core.windows.net/manifests/m.json", "../configs/c.yml")
    assert result == "abfss://c@a.dfs.core.windows.net/configs/c.yml"


def test_load_manifest_remote_uri_honors_endpoint_env(monkeypatch) -> None:
    import io
    import types

    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    calls = []

    def fake_open(uri, *args, **kwargs):
        calls.append(kwargs)
        return io.StringIO(fixture.read_text(encoding="utf-8"))

    fake_fsspec = types.ModuleType("fsspec")
    fake_fsspec.open = fake_open
    monkeypatch.setitem(__import__("sys").modules, "fsspec", fake_fsspec)
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://seaweedfs:8333")
    monkeypatch.setenv("AWS_S3_FORCE_PATH_STYLE", "1")

    load_manifest("s3://bucket/test/manifest.json")
    assert calls == [
        {
            "encoding": "utf-8",
            "client_kwargs": {"endpoint_url": "http://seaweedfs:8333"},
            "config_kwargs": {"s3": {"addressing_style": "path"}},
        }
    ]


# ---------------------------------------------------------------------------
# ManifestOrchestration parsing
# ---------------------------------------------------------------------------


def _base_execution_dict(**kwargs):
    base = {
        "entrypoint": "floe",
        "base_args": ["run", "--manifest", "{manifest_uri}", "--log-format", "json"],
        "per_entity_args": ["--entities", "{entity_name}"],
        "log_format": "json",
        "result_contract": {
            "run_finished_event": True,
            "summary_uri_field": "summary_uri",
            "exit_codes": {"0": "success_or_rejected"},
        },
        "defaults": {"env": {}, "workdir": None},
    }
    base.update(kwargs)
    return base


def test_manifest_orchestration_absent_when_not_in_execution():
    from floe_dagster.manifest_model import ManifestExecution

    data = _base_execution_dict()
    execution = ManifestExecution.from_dict(data)
    assert execution.orchestration is None


def test_manifest_orchestration_parsed_strategy_sequential():
    from floe_dagster.manifest_model import ManifestExecution

    data = _base_execution_dict(orchestration={"strategy": "sequential"})
    execution = ManifestExecution.from_dict(data)
    assert execution.orchestration is not None
    assert execution.orchestration.strategy == "sequential"
    assert execution.orchestration.max_concurrent_entities is None


def test_manifest_orchestration_parsed_max_concurrent():
    from floe_dagster.manifest_model import ManifestExecution

    data = _base_execution_dict(orchestration={"max_concurrent_entities": 2})
    execution = ManifestExecution.from_dict(data)
    assert execution.orchestration is not None
    assert execution.orchestration.max_concurrent_entities == 2
    assert execution.orchestration.strategy is None


def test_manifest_orchestration_parsed_both_fields():
    from floe_dagster.manifest_model import ManifestExecution

    data = _base_execution_dict(orchestration={"max_concurrent_entities": 1, "strategy": "sequential"})
    execution = ManifestExecution.from_dict(data)
    assert execution.orchestration is not None
    assert execution.orchestration.max_concurrent_entities == 1
    assert execution.orchestration.strategy == "sequential"


def test_manifest_orchestration_null_value_treated_as_absent():
    from floe_dagster.manifest_model import ManifestExecution

    data = _base_execution_dict(orchestration=None)
    execution = ManifestExecution.from_dict(data)
    assert execution.orchestration is None


def test_runner_definition_reads_job_scope_and_domain_resources(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    default = payload["runners"]["default"]
    runner = payload["runners"]["definitions"][default]
    runner["job_scope"] = "domain"
    runner["resources"] = {"cpu": "1", "memory_mb": 512, "memory_limit_mb": 1024}
    runner["domain_resources"] = {"sales": {"cpu": "2", "memory_mb": 4096}}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    definition = load_manifest(path).runners.definitions[default]

    assert definition.job_scope == "domain"
    assert definition.domain_resources == {"sales": {"cpu": "2", "memory_mb": 4096}}


def test_runner_definition_reads_job_resources(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    default = payload["runners"]["default"]
    payload["runners"]["definitions"][default]["job_resources"] = {"silver_maintenance": {"cpu": "4"}}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    assert load_manifest(path).runners.definitions[default].job_resources == {"silver_maintenance": {"cpu": "4"}}


def test_runner_definition_rejects_job_resources_that_are_not_an_object(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["runners"]["definitions"][payload["runners"]["default"]]["job_resources"] = ["silver_maintenance"]
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="job_resources"):
        load_manifest(path)


def test_runner_definition_rejects_unknown_job_scope(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["runners"]["definitions"][payload["runners"]["default"]]["job_scope"] = "all"
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="job_scope"):
        load_manifest(path)


def test_runner_definition_reads_the_pod_options(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    default = payload["runners"]["default"]
    options = {
        "labels": {"olf.io/flow": "ingest"},
        "annotations": {"team": "data"},
        "image_pull_policy": "Always",
        "security_context": {"runAsUser": 1000},
        "node_selector": {"pool": "batch"},
        "tolerations": [{"key": "batch", "operator": "Exists"}],
        "backoff_limit": 3,
        "env_from": [{"secretRef": {"name": "floe-env"}}],
    }
    payload["runners"]["definitions"][default].update(options)
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    definition = load_manifest(path).runners.definitions[default]

    assert {name: getattr(definition, name) for name in options} == options


def test_runner_definition_rejects_a_negative_backoff_limit(tmp_path: Path):
    fixture = Path(__file__).parent / "fixtures" / "manifest.json"
    payload = json.loads(fixture.read_text(encoding="utf-8"))
    payload["runners"]["definitions"][payload["runners"]["default"]]["backoff_limit"] = -1
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="backoff_limit"):
        load_manifest(path)
