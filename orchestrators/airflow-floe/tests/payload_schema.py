"""Check a run payload against the schema the README points to."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

_SCHEMA = Path(__file__).resolve().parents[1] / "schemas" / "floe.airflow.run.v1.json"


def assert_valid_payload(payload: dict[str, Any]) -> None:
    Draft202012Validator(json.loads(_SCHEMA.read_text(encoding="utf-8"))).validate(payload)
