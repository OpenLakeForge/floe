from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from floe.config.parse import parse_config
from floe.contract.changes import classify
from floe.contract.diff import diff_entity, render_diff
from floe.errors import FloeRunError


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


def test_json_selector_with_xml_path_characters_is_a_top_level_key(
    tmp_path: Path,
) -> None:
    source = "{format: json, path: in}"
    schema = '{columns: [{name: ab, type: int64, source: "a/b"}, {name: c, type: string, source: "x@y"}]}'  # fmt: skip
    assert findings(tmp_path, source, schema, '[{"a/b": 1, "x@y": "z"}]', "json") == []


def test_ragged_csv_rows_are_breaking(tmp_path: Path) -> None:
    schema = "{columns: [{name: id, type: int64}]}"
    assert findings(tmp_path, CSV, schema, "id\n1,unexpected\n2\n") == [
        ("breaking", "file")
    ]


def test_csv_is_read_chunk_by_chunk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from floe.contract import diff
    from floe.read.csv import read_csv

    read: list[int] = []
    read_when_checked: list[int] = []

    def chunks(entity: Any, path: Path, names: list[str]) -> Iterator[Any]:
        for c in read_csv(path, entity.source.options, names, chunk_rows=1):
            read.append(c.offset)
            yield c.offset, c.df, c.ragged

    def normalize(df: Any, strategy: str | None) -> Any:
        read_when_checked.append(len(read))
        return df

    monkeypatch.setattr(diff, "read_chunks", chunks)
    monkeypatch.setattr(diff, "normalize_columns", normalize)
    sample = "id,amount,status\n1,2,A\n2,3,B\n3,4,C\n"
    assert findings(tmp_path, CSV, ORDERS, sample) == []
    assert read_when_checked == [1, 2, 3]  # no chunk is read ahead of its check


XML = "{format: xml, path: in, options: {row_tag: row}}"
ORDER_ID = "{columns: [{name: oid, source: order/id, type: int64}]}"


def test_xml_nested_selector_present_in_a_later_row_is_not_missing(tmp_path: Path) -> None:  # fmt: skip
    sample = "<rows><row/><row><order><id>1</id></order></row></rows>"
    assert findings(tmp_path, XML, ORDER_ID, sample, "xml") == []


def test_xml_nested_selector_absent_from_the_sample_is_missing(tmp_path: Path) -> None:  # fmt: skip
    assert findings(tmp_path, XML, ORDER_ID, "<rows><row/></rows>", "xml") == [
        ("breaking", "schema.columns[oid]")
    ]


def test_xml_nested_selector_normalising_to_its_root_is_still_missing(tmp_path: Path) -> None:  # fmt: skip
    schema = "{columns: [{name: o, source: order/_, type: string}], normalize_columns: {enabled: true, strategy: snake_case}}"  # fmt: skip
    assert findings(tmp_path, XML, schema, "<rows><row/></rows>", "xml") == [
        ("breaking", "schema.columns[o]")
    ]


def test_xml_top_level_column_absent_from_the_first_row_is_missing_as_in_the_run(tmp_path: Path) -> None:  # fmt: skip
    schema = "{columns: [{name: id, type: int64}]}"
    sample = "<rows><row/><row><id>1</id></row></rows>"
    assert findings(tmp_path, XML, schema, sample, "xml") == [
        ("breaking", "schema.columns[id]")
    ]


def test_xml_attribute_selector_is_not_judged_by_element_names(tmp_path: Path) -> None:  # fmt: skip
    schema = "{columns: [{name: id, source: '@id', type: int64}]}"
    assert findings(tmp_path, XML, schema, '<rows><row id="1"/></rows>', "xml") == []


def test_xml_type_and_null_checks(tmp_path: Path) -> None:
    schema = "{columns: [{name: id, type: int64}, {name: n, type: string, nullable: false}]}"  # fmt: skip
    sample = "<rows><row><id>x</id><n/></row></rows>"
    assert findings(tmp_path, XML, schema, sample, "xml") == [
        ("breaking", "schema.columns[id].type"),
        ("loosening", "schema.columns[n].nullable"),
    ]


def test_coerce_mode_counts_nulls_after_the_cast(tmp_path: Path) -> None:
    source = '{format: csv, path: in, options: {separator: ","}, cast_mode: coerce}'
    schema = "{columns: [{name: id, type: int64, nullable: false}]}"
    assert findings(tmp_path, source, schema, "id\nabc\n") == [
        ("loosening", "schema.columns[id].nullable")
    ]


def test_a_cast_polars_cannot_do_is_a_run_error(tmp_path: Path) -> None:
    import datetime

    import polars as pl

    data = tmp_path / "sample.parquet"
    pl.DataFrame({"d": [datetime.date(2026, 1, 1)]}).write_parquet(data)
    config = tmp_path / "config.yml"
    config.write_text("""\
version: "0.1"
entities:
  - name: orders
    source: {format: parquet, path: in}
    sink: {accepted: {format: parquet, path: out}}
    policy: {severity: reject}
    schema: {columns: [{name: d, type: boolean}]}
""")
    [entity] = parse_config(config, {}).entities
    with pytest.raises(FloeRunError) as err:
        diff_entity(entity, data)
    assert str(err.value).startswith("entity.name=orders cast failed: ")
    assert err.value.code == "run_invalid_input"
