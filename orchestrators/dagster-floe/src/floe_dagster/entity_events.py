"""What a finished run says about one entity, as Dagster checks, outputs and metadata."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from dagster import AssetCheckKey, AssetKey, Failure, MetadataValue, Output

from .asset_checks import build_asset_check_results, policy_metadata
from .events import FloeRunFinished
from .manifest_model import ManifestEntity
from .reports import (
    _count_files_with_rejections,
    _dominant_rejection_reason,
    _extract_entity_stats,
    _failure_evidence,
    _load_entity_report_json,
)
from .runner import RunResult


def _entity_events(
    context: Any,
    *,
    entity: ManifestEntity,
    config_uri: str,
    finished: FloeRunFinished,
    result: RunResult | None,
    summary: dict[str, Any] | None,
    failed: bool,
    out_prefix: str = "",
    accepted_selected: bool = True,
    rejected_selected: bool = True,
    check_status: str | None = None,
    selected_checks: set[AssetCheckKey] | None = None,
):
    """Yield one entity's checks and outputs from a finished run; return its `Failure` (not raised).

    Without a `result` (streamed at its `entity_finished`) the run-level keys are left out.
    """
    accepted_key = list(entity.asset_key)
    entity_name = entity.name
    summary_uri = finished.summary_uri
    entity_stats: dict[str, Any] = {}
    entity_report_json: dict[str, Any] | None = None

    # Prefer entity_report_uris from the event (richer contract); fall back to the
    # entity_report_file in the run summary.
    entity_report_uri = finished.entity_report_uris.get(entity_name)
    if summary is not None:
        entity_stats = _extract_entity_stats(summary, entity_name)
        if not entity_report_uri:
            entity_report_uri = _as_optional_str(entity_stats.get("entity_report_file"))
        if entity_report_uri:
            try:
                entity_report_json = _load_entity_report_json(entity_report_uri, config_uri)
            except Exception as exc:  # noqa: BLE001
                context.log.warning(f"failed to load run summary/entity report: {exc}")

    metadata = _accepted_metadata(finished, result, entity_stats, entity_report_json, entity_report_uri)
    check_results = build_asset_check_results(
        asset_key=accepted_key,
        entity_name=entity_name,
        finished=replace(finished, status=check_status) if check_status else finished,
        entity_report=entity_report_json,
        entity_stats=entity_stats,
        summary_uri=summary_uri,
        entity_report_uri=entity_report_uri,
    )
    for check_result in check_results:
        if (
            selected_checks is None
            or AssetCheckKey(AssetKey(accepted_key), check_result.check_name or "") in selected_checks
        ):
            yield check_result

    if failed and result is not None:
        metadata.update(_failure_evidence(context, result.stdout, config_uri))
        return Failure(description=f"floe run failed for entity {entity_name}", metadata=metadata)

    if not accepted_selected:
        return None
    yield Output(value=None, output_name=f"{out_prefix}accepted", metadata=metadata)
    if _has_rejected_asset(entity) and rejected_selected:
        rejected_metadata = _rejected_metadata(
            entity, finished, result, entity_stats, entity_report_json, entity_report_uri
        )
        yield Output(value=None, output_name=f"{out_prefix}rejected", metadata=rejected_metadata)
    return None


def _has_rejected_asset(entity: ManifestEntity) -> bool:
    if entity.policy_severity is not None:
        return entity.policy_severity in ("reject", "abort")
    # Backward compat: old manifests without policy_severity
    return entity.rejected_sink_uri is not None


def _as_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return str(value)


def _accepted_metadata(
    finished: FloeRunFinished,
    result: RunResult | None,
    entity_stats: dict[str, Any],
    report: dict[str, Any] | None,
    report_uri: str | None,
) -> dict[str, Any]:
    metadata: dict[str, Any] = {"run_id": finished.run_id}
    if result is not None:
        metadata["status"] = finished.status
        metadata["exit_code"] = finished.exit_code
    if finished.summary_uri:
        metadata["summary_uri"] = finished.summary_uri

    metadata.update(entity_stats)
    if report_uri:
        metadata["entity_report_uri"] = report_uri
    metadata.update(_timing_metadata(report))
    metadata.update(policy_metadata((report or {}).get("policy")))
    if result is not None:
        if result.failure_reason:
            metadata["failure_reason"] = result.failure_reason
        if result.status:
            metadata["backend_status"] = result.status
        if result.backend_metadata:
            metadata["backend_metadata"] = result.backend_metadata
    return metadata


def _rejected_metadata(
    entity: ManifestEntity,
    finished: FloeRunFinished,
    result: RunResult | None,
    entity_stats: dict[str, Any],
    report: dict[str, Any] | None,
    report_uri: str | None,
) -> dict[str, Any]:
    rows = entity_stats.get("rows") or 0
    rejected_count = entity_stats.get("rejected") or 0
    metadata: dict[str, Any] = {
        "run_id": finished.run_id,
        "rejected": MetadataValue.int(rejected_count),
        "rejection_rate": MetadataValue.float(rejected_count / rows if rows > 0 else 0.0),
    }
    if result is not None:
        metadata["status"] = finished.status
    if entity.rejected_sink_uri:
        metadata["dagster/uri"] = MetadataValue.url(entity.rejected_sink_uri)
    if report_uri:
        metadata["entity_report_uri"] = report_uri
    metadata.update(_rejected_sink_metadata(report, entity.rejected_sink_uri))
    if report:
        metadata["files_with_rejections"] = MetadataValue.int(_count_files_with_rejections(report))
        if dominant := _dominant_rejection_reason(report):
            metadata["dominant_rejection_reason"] = dominant
    return metadata


def _timing_metadata(report: dict[str, Any] | None) -> dict[str, Any]:
    """`floe/timings/<phase>_ms` for each phase that ran; a report without `timings_ms` adds nothing."""
    timings = report.get("timings_ms") if report else None
    if not isinstance(timings, dict):
        return {}
    return {
        f"floe/timings/{key}": MetadataValue.int(value)
        for key, value in timings.items()
        if isinstance(value, int) and not isinstance(value, bool)
    }


def _rejected_sink_metadata(report: dict[str, Any] | None, configured_uri: str | None) -> dict[str, Any]:
    """The rejected output's format (csv, parquet, ...) and URI as the entity report recorded them."""
    sink = (report or {}).get("sink")
    rejected = sink.get("rejected") if isinstance(sink, dict) else None
    if not isinstance(rejected, dict):
        return {}
    metadata: dict[str, Any] = {}
    if isinstance(rejected.get("format"), str):
        metadata["floe/rejected_format"] = rejected["format"]
    if uri := rejected.get("path") or configured_uri:
        metadata["floe/rejected_uri"] = str(uri)
    return metadata
