"""Reading a run's report files (run summary, entity report, failure report), local or remote."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from dagster import MetadataValue

from .events import parse_json_event_lines
from .manifest import _boto3_read_text, _fsspec_storage_options


def _failure_evidence(context: Any, stdout: str, config_uri: str) -> dict[str, Any]:
    """What `run.failure.json` says about a failed run; a missing or unreadable file is a note, not an error."""
    uri = None
    for event in parse_json_event_lines(stdout):
        if event.get("event") == "log" and event.get("code") == "run_failure_report":
            uri = str(event.get("message") or "").removeprefix("run failure report: ") or None
    if uri is None:
        return {"floe/failure_evidence": "unavailable: the run emitted no run_failure_report event"}
    try:
        report = _load_json_document(uri, config_uri, label="run failure report")
    except Exception as exc:  # noqa: BLE001 - evidence only; the failure itself is raised by the caller
        context.log.warning(f"failed to load run failure report: {exc}")
        return {"floe/failure_report_uri": uri, "floe/failure_evidence": f"unavailable: {exc}"}
    error = report.get("error")
    error = error if isinstance(error, dict) else {}
    entities = report.get("entities")
    entities = entities if isinstance(entities, list) else []
    return {
        "floe/failure_report_uri": uri,
        "floe/error_type": error.get("type"),
        "floe/error_code": error.get("code"),
        # a state other than "completed" is never a success: not_started and unknown stay as written
        "floe/entity_states": MetadataValue.json(
            {e["name"]: e.get("state") for e in entities if isinstance(e, dict) and "name" in e}
        ),
    }


def _load_summary_json(summary_uri: str, config_uri: str) -> dict[str, Any]:
    return _load_json_document(summary_uri, config_uri, label="summary")


def _load_entity_report_json(entity_report_uri: str, config_uri: str) -> dict[str, Any]:
    return _load_json_document(entity_report_uri, config_uri, label="entity report")


def _load_json_document(ref: str, config_uri: str, *, label: str) -> dict[str, Any]:
    data = json.loads(_read_json_text(ref, config_uri))
    if not isinstance(data, dict):
        raise ValueError(f"{label} JSON must be an object")
    return data


def _read_json_text(ref: str, config_uri: str) -> str:
    if ref.startswith("local://"):
        raw_path = unquote(ref[len("local://") :])
        path = Path(raw_path)
        if not path.is_absolute() and "://" not in config_uri:
            path = (Path(config_uri).resolve().parent / path).resolve()
        return path.read_text(encoding="utf-8")
    if ref.startswith("file://"):
        parsed = urlparse(ref)
        return Path(unquote(parsed.path)).read_text(encoding="utf-8")
    if "://" in ref:
        return _fsspec_read_text(ref)
    path = Path(ref)
    if not path.is_absolute() and "://" not in config_uri:
        path = (Path(config_uri).resolve().parent / path).resolve()
    return path.read_text(encoding="utf-8")


def _fsspec_read_text(uri: str) -> str:
    text = _boto3_read_text(uri)
    if text is not None:
        return text
    try:
        import fsspec
    except ImportError as exc:
        raise ImportError("reading remote report URIs requires fsspec; install it with: pip install fsspec") from exc
    with fsspec.open(uri, "r", encoding="utf-8", **_fsspec_storage_options(uri)) as f:
        return f.read()  # pyright: ignore[reportAttributeAccessIssue] -- stub types a glob result


def _extract_entity_stats(summary_json: dict[str, Any], entity_name: str) -> dict[str, Any]:
    entities = summary_json.get("entities") or []
    if not isinstance(entities, list):
        return {}
    for item in entities:
        if not isinstance(item, dict):
            continue
        if item.get("name") != entity_name:
            continue
        results = item.get("results") or {}
        if not isinstance(results, dict):
            results = {}
        return {
            "files": results.get("files_total"),
            "rows": results.get("rows_total"),
            "accepted": results.get("accepted_total"),
            "rejected": results.get("rejected_total"),
            "warnings": results.get("warnings_total"),
            "errors": results.get("errors_total"),
            "entity_status": item.get("status"),
            "entity_report_file": item.get("report_file"),
        }
    return {}


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _count_files_with_rejections(report: dict[str, Any]) -> int:
    files = report.get("files")
    if not isinstance(files, list):
        return 0
    return sum(1 for f in files if isinstance(f, dict) and _safe_int(f.get("rejected_count")) > 0)


def _dominant_rejection_reason(report: dict[str, Any]) -> str | None:
    files = report.get("files")
    if not isinstance(files, list):
        return None
    counts: dict[str, int] = {}
    for f in files:
        if not isinstance(f, dict):
            continue
        validation = f.get("validation")
        rules = validation.get("rules") if isinstance(validation, dict) else None
        if not isinstance(rules, list):
            continue
        for rule in rules:
            if not isinstance(rule, dict):
                continue
            name = rule.get("rule") or ""
            if not isinstance(name, str) or not name:
                continue
            violations = _safe_int(rule.get("violations"))
            if violations > 0:
                counts[name] = counts.get(name, 0) + violations
    if not counts:
        return None
    return max(counts, key=lambda k: counts[k])
