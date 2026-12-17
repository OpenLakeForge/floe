from __future__ import annotations

import json
from pathlib import Path

from floe.config.parse import parse_config
from floe.contract.changes import classify
from floe.contract.diff import diff_entity, render_diff


def findings(tmp_path: Path, source: str, schema: str, sample: str, ext: str = "csv") -> list[tuple[str, str]]:  # fmt: skip
    data = tmp_path / f"sample.{ext}"
    data.write_text(sample)
    config = tmp_path / "config.yml"
    config.write_text(f"""\
version: "0.1"
entities:
  - name: orders
    source: {source}
    sink: {{accepted: {{format: parquet, path: out}}}}
    policy: {{severity: reject}}
    schema: {schema}
""")
    [entity] = parse_config(config, {}).entities
    return [(c.kind, c.path) for c in diff_entity(entity, data)]


CSV = '{format: csv, path: in, options: {separator: ","}}'
ORDERS = """
      columns:
        - {name: id, type: int64, nullable: false}
        - {name: amount, type: "decimal(10,2)"}
        - {name: status, type: string}"""


def test_unchanged_sample_has_no_findings(tmp_path: Path) -> None:
    assert findings(tmp_path, CSV, ORDERS, "id,amount,status\n1,2.50,NEW\n") == []


def test_each_finding_kind(tmp_path: Path) -> None:
    sample = "id,amount,channel\n1,abc,web\n,2.50,shop\n"
    assert findings(tmp_path, CSV, ORDERS, sample) == [
        ("breaking", "schema.columns[amount].type"),
        ("breaking", "schema.columns[status]"),
        ("loosening", "schema.columns[id].nullable"),
        ("additive", "schema.columns[channel]"),
    ]


def test_kinds_are_the_ones_import_gives_the_implied_contract_edit() -> None:
    old: dict[str, object] = {
        "schema": {"columns": [{"name": "id", "type": "int64", "nullable": False}]}
    }
    new: dict[str, object] = {"schema": {"columns": [{"name": "id", "type": "string", "nullable": True}, {"name": "x"}]}}  # fmt: skip
    assert sorted((c.kind, c.path) for c in classify(old, new)) == [
        ("additive", "schema.columns[x]"),
        ("breaking", "schema.columns[id].type"),
        ("loosening", "schema.columns[id].nullable"),
    ]
    assert classify(old, {"schema": {"columns": []}})[0].kind == "breaking"


def test_source_and_normalisation_match_as_the_run_does(tmp_path: Path) -> None:
    schema = """
      normalize_columns: {enabled: true, strategy: snake_case}
      columns:
        - {name: customer_id, type: int64, source: CUST_ID}
        - {name: order_date, type: date}"""
    assert findings(tmp_path, CSV, schema, "CUST_ID,Order Date\n1,2026-01-05\n") == []
    assert findings(tmp_path, CSV, schema, "CUST,Order Date\n1,2026-01-05\n") == [
        ("breaking", "schema.columns[customer_id]"),
        ("additive", "schema.columns[cust]"),
    ]


def test_json_nested_selectors_match_their_top_level_key(tmp_path: Path) -> None:
    source = "{format: json, path: in, options: {json_mode: ndjson}}"
    schema = """
      columns:
        - {name: order_id, type: string, source: order.id, nullable: false}
        - {name: total, type: number, source: "totals.amount"}
        - {name: note, type: string}"""
    same = '{"order": {"id": "o1"}, "totals": {"amount": 1.5}, "note": "x"}\n'
    assert findings(tmp_path, source, schema, same, "json") == []
    drift = '{"order": {"id": null}, "totals": {"amount": "n/a"}, "promo": 1}\n'
    assert findings(tmp_path, source, schema, drift, "json") == [
        ("breaking", "schema.columns[note]"),
        ("breaking", "schema.columns[total].type"),
        ("loosening", "schema.columns[order_id].nullable"),
        ("additive", "schema.columns[promo]"),
    ]
    gone = '{"order": {"id": "o1"}, "note": "x"}\n'
    assert findings(tmp_path, source, schema, gone, "json") == [
        ("breaking", "schema.columns[total]")
    ]


def test_coerce_mode_reports_no_cast_finding(tmp_path: Path) -> None:
    source = '{format: csv, path: in, options: {separator: ","}, cast_mode: coerce}'
    assert findings(tmp_path, source, ORDERS, "id,amount,status\n1,abc,NEW\n") == []


def test_render_text_and_json(tmp_path: Path) -> None:
    data = tmp_path / "s.csv"
    data.write_text("id,amount\n1,abc\n")
    config = tmp_path / "config.yml"
    config.write_text(f"""\
version: "0.1"
entities:
  - name: orders
    source: {CSV}
    sink: {{accepted: {{format: parquet, path: out}}}}
    policy: {{severity: reject}}
    schema: {ORDERS}
""")
    [entity] = parse_config(config, {}).entities
    changes = diff_entity(entity, data)
    assert render_diff("orders", "s.csv", changes, "text") == (
        "breaking:\n"
        "  orders: schema.columns[amount].type: decimal(10,2): 1 of 1 value(s) do not cast\n"
        "  orders: schema.columns[status]: missing from the file"
    )
    assert json.loads(render_diff("orders", "s.csv", changes, "json")) == {
        "entity": "orders",
        "input": "s.csv",
        "findings": [
            {
                "kind": "breaking",
                "path": "schema.columns[amount].type",
                "detail": "decimal(10,2): 1 of 1 value(s) do not cast",
            },
            {
                "kind": "breaking",
                "path": "schema.columns[status]",
                "detail": "missing from the file",
            },
        ],
    }
    assert (
        render_diff("orders", "s.csv", [], "text")
        == "orders: s.csv matches the contract"
    )
