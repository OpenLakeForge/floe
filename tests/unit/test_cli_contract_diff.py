"""`floe contract diff` against the example projects."""

import json
import sys
from pathlib import Path

import pytest

from floe._cli import main

ROOT = Path(__file__).resolve().parents[2]
PROJECT = ROOT / "example/business-contract/project"


def floe(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *args: str
) -> tuple[int, str, str]:
    monkeypatch.setattr(sys, "argv", ["floe", "contract", "diff", *args])
    code = main()
    out, err = capsys.readouterr()
    return code, out, err


@pytest.mark.parametrize("entity", ["customers", "orders", "order_lines"])
def test_unchanged_example_sample_exits_zero(
    entity: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sample = PROJECT / f"in/sales/{entity}_export.csv"
    code, out, _ = floe(monkeypatch, capsys, "-c", str(PROJECT / "config.yml"), "--entity", entity, "--input", str(sample))  # fmt: skip
    assert (code, out) == (0, f"{entity}: {sample} matches the contract\n")


def test_drifted_sample_reports_three_findings_and_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sample = tmp_path / "orders.csv"
    sample.write_text(
        "ORDER_NO,CUST_ID,ORDER_TS,TOTAL,CHANNEL\n"
        "ORD0000001,1,2026-01-05T10:15:00,twelve,web\n"
        "ORD0000002,2,2026-01-06T08:00:00,89.99,shop\n"
    )
    args = ["-c", str(PROJECT / "config.yml"), "--entity", "orders", "--input", str(sample)]  # fmt: skip
    code, out, _ = floe(monkeypatch, capsys, *args)
    assert code == 1
    assert out == (
        "breaking:\n"
        "  orders: schema.columns[status]: missing from the file\n"
        "  orders: schema.columns[total_amount].type: decimal(19,2): 1 of 2 value(s) do not cast\n"
        "additive:\n"
        "  orders: schema.columns[CHANNEL]: extra in the file\n"
    )
    code, out, _ = floe(monkeypatch, capsys, *args, "--format", "json")
    assert code == 1
    report = json.loads(out)
    assert (report["entity"], report["input"]) == ("orders", str(sample))
    assert [(f["kind"], f["path"]) for f in report["findings"]] == [
        ("breaking", "schema.columns[status]"),
        ("breaking", "schema.columns[total_amount].type"),
        ("additive", "schema.columns[CHANNEL]"),
    ]


def test_additive_only_exits_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sample = tmp_path / "lines.csv"
    sample.write_text("ORDER_NO,LINE_NO,SKU,QTY,NOTE\nORD0000001,1,SKU-A,2,x\n")
    code, out, _ = floe(monkeypatch, capsys, "-c", str(PROJECT / "config.yml"), "--entity", "order_lines", "--input", str(sample), "--format", "json")  # fmt: skip
    assert code == 0
    assert json.loads(out)["findings"] == [
        {
            "kind": "additive",
            "path": "schema.columns[NOTE]",
            "detail": "extra in the file",
        }
    ]


def test_json_sample_against_the_example_config(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    config = str(ROOT / "example/config.yml")
    valid, invalid = (str(ROOT / f"example/in/orders/orders_{n}.json") for n in ("valid", "invalid"))  # fmt: skip
    assert floe(monkeypatch, capsys, "-c", config, "--entity", "orders", "--input", valid)[0] == 0  # fmt: skip
    code, out, _ = floe(monkeypatch, capsys, "-c", config, "--entity", "orders", "--input", invalid, "--format", "json")  # fmt: skip
    assert code == 1
    assert ("additive", "schema.columns[promo_code]") in [
        (f["kind"], f["path"]) for f in json.loads(out)["findings"]
    ]


def test_unknown_entity_is_an_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = floe(monkeypatch, capsys, "-c", str(PROJECT / "config.yml"), "--entity", "nope", "--input", "x.csv")  # fmt: skip
    assert code == 1
    assert err.startswith("Error: ")
