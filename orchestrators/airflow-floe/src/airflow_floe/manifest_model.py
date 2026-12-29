"""The manifest of `floe manifest generate`. airflow-floe vendors this file byte for byte."""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

# D22: a manifest's spec_version is the Floe major.minor that generated it.
SUPPORTED_SPEC_VERSIONS = ("0.8", "0.9", "0.10", "1.0", "1.1", "1.2", "1.3", "1.4", "1.5", "1.6", "1.7", "1.8", "1.9")


@dataclass(frozen=True)
class ManifestEntity:
    name: str
    domain: str | None
    group_name: str
    source_format: str
    accepted_sink_uri: str
    rejected_sink_uri: str | None
    asset_key: list[str]
    runner: str | None
    source_uri: str | None = None
    policy_severity: str | None = None
    write_mode: str | None = None
    incremental_mode: str | None = None
    source_ref: str | None = None
    source_resource: str | None = None
    iceberg: dict[str, Any] | None = None  # sinks.accepted.iceberg when the sink is Iceberg

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestEntity:
        source, accepted = data["source"], data["sinks"]["accepted"]
        iceberg = (accepted.get("iceberg") or {}) if accepted["format"] == "iceberg" else None
        return ManifestEntity(
            name=data["name"],
            domain=data.get("domain"),
            group_name=data["group_name"],
            source_format=data["source_format"],
            accepted_sink_uri=data["accepted_sink_uri"],
            rejected_sink_uri=data.get("rejected_sink_uri"),
            asset_key=data["asset_key"],
            runner=data.get("runner"),
            source_uri=source["uri"],
            policy_severity=data.get("policy_severity"),
            write_mode=data.get("write_mode"),
            incremental_mode=data.get("incremental_mode"),
            source_ref=source.get("ref"),
            source_resource=source.get("resource"),
            iceberg=iceberg,
        )


@dataclass(frozen=True)
class ManifestOrchestration:
    max_concurrent_entities: int | None
    strategy: str | None

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestOrchestration:
        return ManifestOrchestration(
            max_concurrent_entities=data.get("max_concurrent_entities"),
            strategy=data.get("strategy"),
        )


@dataclass(frozen=True)
class ManifestExecutionResultContract:
    run_finished_event: bool
    summary_uri_field: str
    exit_codes: dict[str, str]

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestExecutionResultContract:
        return ManifestExecutionResultContract(
            run_finished_event=data["run_finished_event"],
            summary_uri_field=data["summary_uri_field"],
            exit_codes=data["exit_codes"],
        )


@dataclass(frozen=True)
class ManifestExecutionDefaults:
    env: dict[str, str]
    workdir: str | None

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestExecutionDefaults:
        return ManifestExecutionDefaults(
            env=data["env"],
            workdir=data.get("workdir"),
        )


@dataclass(frozen=True)
class ManifestExecution:
    entrypoint: str
    base_args: list[str]
    per_entity_args: list[str]
    log_format: str
    result_contract: ManifestExecutionResultContract
    defaults: ManifestExecutionDefaults
    orchestration: ManifestOrchestration | None = None

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestExecution:
        log_format = data["log_format"]
        if log_format != "json":
            raise ValueError("execution.log_format must be 'json' for dagster-floe")
        orchestration = data.get("orchestration")
        return ManifestExecution(
            entrypoint=data["entrypoint"],
            base_args=data["base_args"],
            per_entity_args=data["per_entity_args"],
            log_format=log_format,
            result_contract=ManifestExecutionResultContract.from_dict(data["result_contract"]),
            defaults=ManifestExecutionDefaults.from_dict(data["defaults"]),
            orchestration=None if orchestration is None else ManifestOrchestration.from_dict(orchestration),
        )


@dataclass(frozen=True)
class ManifestRunnerDefinition:
    runner_type: str
    image: str | None
    namespace: str | None
    service_account: str | None
    env: dict[str, str] | None
    command: list[str] | None
    args: list[str] | None
    timeout_seconds: int | None
    ttl_seconds_after_finished: int | None
    poll_interval_seconds: int | None
    secrets: list[dict[str, Any]] | None
    workspace_url: str | None = None
    existing_cluster_id: str | None = None
    config_uri: str | None = None
    python_file_uri: str | None = None
    job_name: str | None = None
    auth: dict[str, str] | None = None
    env_parameters: dict[str, str] | None = None
    resources: dict[str, Any] | None = None
    job_scope: str | None = None  # "entity" (when unset) or "domain"
    domain_resources: dict[str, dict[str, Any]] | None = None  # by domain, replaces `resources`
    job_resources: dict[str, dict[str, Any]] | None = None  # by Dagster job or DAG id, beats `domain_resources`
    labels: dict[str, str] | None = None  # pod labels, added to the defaults
    annotations: dict[str, str] | None = None
    image_pull_policy: str | None = None
    security_context: dict[str, Any] | None = None  # container securityContext, verbatim
    node_selector: dict[str, str] | None = None
    tolerations: list[dict[str, Any]] | None = None  # verbatim
    backoff_limit: int | None = None  # Job backoffLimit, 0 when unset
    env_from: list[dict[str, Any]] | None = None  # container envFrom, verbatim

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestRunnerDefinition:
        return ManifestRunnerDefinition(
            runner_type=data["type"],
            image=data.get("image"),
            namespace=data.get("namespace"),
            service_account=data.get("service_account"),
            env=data.get("env"),
            command=[command] if isinstance(command := data.get("command"), str) else command,
            args=data.get("args"),
            timeout_seconds=data.get("timeout_seconds"),
            ttl_seconds_after_finished=data.get("ttl_seconds_after_finished"),
            poll_interval_seconds=data.get("poll_interval_seconds"),
            secrets=data.get("secrets"),
            workspace_url=data.get("workspace_url"),
            existing_cluster_id=data.get("existing_cluster_id"),
            config_uri=data.get("config_uri"),
            python_file_uri=data.get("python_file_uri"),
            job_name=data.get("job_name"),
            auth=data.get("auth"),
            env_parameters=data.get("env_parameters"),
            resources=data.get("resources"),
            job_scope=data.get("job_scope"),
            domain_resources=data.get("domain_resources"),
            job_resources=data.get("job_resources"),
            labels=data.get("labels"),
            annotations=data.get("annotations"),
            image_pull_policy=data.get("image_pull_policy"),
            security_context=data.get("security_context"),
            node_selector=data.get("node_selector"),
            tolerations=data.get("tolerations"),
            backoff_limit=data.get("backoff_limit"),
            env_from=data.get("env_from"),
        )


@dataclass(frozen=True)
class ManifestRunners:
    default: str
    definitions: dict[str, ManifestRunnerDefinition]

    @staticmethod
    def from_dict(data: dict[str, Any]) -> ManifestRunners:
        default = data["default"]
        definitions = {key: ManifestRunnerDefinition.from_dict(value) for key, value in data["definitions"].items()}
        if default not in definitions:
            raise ValueError(f"runners.default '{default}' not found in runners.definitions")
        return ManifestRunners(default=default, definitions=definitions)


@dataclass(frozen=True)
class FloeManifest:
    generated_at_ts_ms: int
    floe_version: str
    spec_version: str
    manifest_id: str
    config_uri: str
    config_checksum: str | None
    report_base_uri: str
    execution: ManifestExecution
    runners: ManifestRunners
    entities: list[ManifestEntity]
    storages: dict[str, Any] | None = None
    catalogs: dict[str, Any] | None = None
    lineage: dict[str, Any] | None = None
    manifest_name: str | None = None
    manifest_revision: str | None = None
    profile_uri: str | None = None
    profile_checksum: str | None = None
    sources: dict[str, dict[str, Any]] | None = None  # D20 index, by source name

    @staticmethod
    def from_dict(data: dict[str, Any]) -> FloeManifest:
        """From a payload that `parse_manifest` has checked against the schema: nothing is checked twice."""
        return FloeManifest(
            generated_at_ts_ms=data["generated_at_ts_ms"],
            floe_version=data["floe_version"],
            spec_version=data["spec_version"],
            manifest_id=data["manifest_id"],
            config_uri=data["config_uri"],
            config_checksum=data.get("config_checksum"),
            report_base_uri=data["report_base_uri"],
            execution=ManifestExecution.from_dict(data["execution"]),
            runners=ManifestRunners.from_dict(data["runners"]),
            entities=[ManifestEntity.from_dict(item) for item in data["entities"]],
            storages=data.get("storages"),
            catalogs=data.get("catalogs"),
            lineage=data.get("lineage"),
            manifest_name=data.get("manifest_name"),
            manifest_revision=data.get("manifest_revision"),
            profile_uri=data.get("profile_uri"),
            profile_checksum=data.get("profile_checksum"),
            sources={s["name"]: s for s in data.get("sources") or []},
        )


def parse_manifest(payload: dict[str, Any]) -> FloeManifest:
    spec_version = payload.get("spec_version")
    if spec_version not in SUPPORTED_SPEC_VERSIONS:
        raise ValueError(
            f"manifest spec_version {spec_version} is not supported "
            f"(supported: {', '.join(SUPPORTED_SPEC_VERSIONS)}); "
            "regenerate it with a supported Floe release"
        )
    _validate_manifest_payload(payload)
    return FloeManifest.from_dict(payload)


def _validate_manifest_payload(payload: dict[str, Any]) -> None:
    validator = _manifest_validator()
    errors = sorted(validator.iter_errors(payload), key=lambda error: list(error.path))
    if not errors:
        return
    first = errors[0]
    path = ".".join(str(part) for part in first.absolute_path) or "$"
    raise ValueError(f"manifest schema validation failed at {path}: {first.message}")


@lru_cache(maxsize=1)
def _manifest_validator() -> Draft202012Validator:
    schema_path = Path(__file__).with_name("schemas") / "floe.manifest.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return Draft202012Validator(schema)
