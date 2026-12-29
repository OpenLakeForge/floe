"""The keys that the manifest schema requires and airflow-floe does not read."""

from __future__ import annotations

from typing import Any


def complete(payload: dict[str, Any]) -> dict[str, Any]:
    target = {"format": "csv", "storage": "local", "uri": "x", "path": "x", "resolved": True}
    entity = {
        "source": target,
        "sinks": {"accepted": target},
        "policy_severity": "reject",
        "write_mode": "overwrite",
        "incremental_mode": "none",
        "schema": {"columns": [], "primary_key": [], "unique_keys": []},
    }
    entities = [{**entity, **item} for item in payload["entities"]]
    required = {"floe_version": "1.8.0", "manifest_id": "m", "report_base_uri": "r", "domains": []}
    return {**required, **payload, "entities": entities}
