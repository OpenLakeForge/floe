"""Manifest loader for Airflow-Floe integration."""

from __future__ import annotations

import json
from pathlib import Path

from .manifest_model import FloeManifest, parse_manifest


def load_manifest(path: str | Path) -> FloeManifest:
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("manifest file must contain a JSON object")
    return parse_manifest(payload)
