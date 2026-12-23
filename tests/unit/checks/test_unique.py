"""Unique keys within and across files.

The `unique_pii` conformance case is run through the casts, not_null and unique, and the
`__floe_row_index` and `__floe_errors` of both files, plus the unique report samples, are compared
with the recorded `expected/`. It matched Rust 0.7 until a row rejected by another check stopped
claiming its unique key. The case joins the Python pass-list when
the run pipeline lands.
"""

import json
import struct
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from floe.checks.cast import CAST_ERROR_MESSAGE, cast_column
from floe.checks.rows import RowCheck, not_null_check, reject_mask, split_rows
from floe.checks.unique import UniqueTracker, resolve_unique_keys

CASE = Path(__file__).parents[3] / "conformance" / "unique_pii"
COLUMNS = {
    "customer_id": "int64",
    "email": "string",
    "region": "string",
    "order_no": "int64",
    "amount": "number",
}
KEYS = [["customer_id"], ["region", "order_no"]]


def run_case() -> tuple[list[pl.DataFrame], UniqueTracker]:
    tracker = UniqueTracker(KEYS, "reject")
    rejected: list[pl.DataFrame] = []
    for name in ("a.csv", "b.csv"):
        raw = pl.read_csv(CASE / "in" / name, infer_schema=False)
        casts = [cast_column(n, k) for n, k in COLUMNS.items() if k != "string"]
        typed = raw.with_columns(c[0] for c in casts)
        masks = raw.select(c[1] for c in casts)
        checks = [not_null_check(typed, n, "reject") for n in ("customer_id", "amount")]
        checks += [
            RowCheck("cast_error", n, CAST_ERROR_MESSAGE, masks[f"_e_cast_{n}"], "reject")
            for n, k in COLUMNS.items()
            if k != "string"
        ]
        rejected.append(split_rows(typed, checks + tracker.check(typed, reject_mask(checks, typed.height)))[1])
    return rejected, tracker


def test_unique_pii_case_matches_the_recorded_rejected_rows() -> None:
    rejected, _ = run_case()
    for frame, name in zip(rejected, ("part-UUID.csv", "part-UUID-2.csv"), strict=True):
        expected = pl.read_csv(CASE / "expected" / "rejected" / "orders" / name, infer_schema=False)
        assert frame["__floe_errors"].to_list() == expected["__floe_errors"].to_list()
        assert frame["__floe_row_index"].cast(pl.String).to_list() == (expected["__floe_row_index"].to_list())
    assert [f.height for f in rejected] == [4, 6]


def test_unique_pii_case_matches_the_recorded_report_samples() -> None:
    _, tracker = run_case()
    report = json.loads((CASE / "expected/reports/report/spike/run_ID/spike/orders/run.json").read_text())
    got = [
        {
            "columns": r.columns,
            "duplicates_count": r.duplicates_count,
            "samples": [{"values": s.values, "count": s.count} for s in r.samples],
        }
        for r in tracker.results()
    ]
    want = [{k: c[k] for k in ("columns", "duplicates_count", "samples")} for c in report["unique_constraints"]]
    assert got == want


def test_null_keys_are_skipped_and_ties_sort_on_the_typed_key() -> None:
    tracker = UniqueTracker([["k"]], "reject")
    df = pl.DataFrame({"k": [None, None, 10, 10, 2, 2, 1, 1, 1]})
    mask = tracker.check(df)[0].mask.to_list()
    assert mask == [False, False, False, True, False, True, False, True, True]
    [result] = tracker.results()
    assert [(s.values["k"], s.count) for s in result.samples] == [
        ("1", 2),
        ("2", 1),
        ("10", 1),
    ]


def test_resolve_unique_keys_matches_rust() -> None:
    assert resolve_unique_keys(None, [" b", ""]) == [["b", ""]]
    assert resolve_unique_keys([["a", "b"], [" a", "b "], []], ["a", "b"]) == [["a", "b"]]


def test_key_columns_named_like_temporaries_or_selectors_stay_literal() -> None:
    for name in ("*", "^k.*$", "__floe_count", "__floe_seen", "__floe_debug", "k0"):
        tracker = UniqueTracker([[name]], "reject")
        df = pl.DataFrame({name: ["a", "a"], "other": [1, 2]})
        assert tracker.check(df)[0].mask.to_list() == [False, True]
        assert tracker.check(df)[0].mask.to_list() == [True, True]  # next file
        [result] = tracker.results()
        assert [(s.values, s.count) for s in result.samples] == [({name: "a"}, 3)]


def test_float_samples_use_rust_display() -> None:
    nan = float("nan")
    tracker = UniqueTracker([["f"]], "reject")
    tracker.check(pl.DataFrame({"f": [1e-7, 1e-7, 10.0, 10.0, nan, nan]}))
    values = [s.values["f"] for s in tracker.results()[0].samples]
    assert values == ["0.0000001", "10", "NaN"]


def test_float_keys_compare_by_bits() -> None:
    # Rust `UniqueKey::F64` compares `to_bits()`: 0.0 and -0.0 differ, as do NaN payloads
    quiet, payload = (struct.unpack("<d", struct.pack("<Q", bits))[0] for bits in (0x7FF8 << 48, 0x7FF8 << 48 | 1))
    tracker = UniqueTracker([["f"]], "reject")
    df = pl.DataFrame({"f": [0.0, -0.0, quiet, payload, 0.0, quiet]})
    assert tracker.check(df)[0].mask.to_list() == [False] * 4 + [True] * 2
    assert tracker.results()[0].duplicates_count == 2


def test_string_ties_sort_by_code_point() -> None:
    tracker = UniqueTracker([["s"]], "reject")
    keys = ["\x00", "A", "B", "C", "D", "E"]
    tracker.check(pl.DataFrame({"s": keys + keys}))
    assert [s.values["s"] for s in tracker.results()[0].samples] == [
        "\x00",
        "A",
        "B",
        "C",
        "D",
    ]


def test_datetime_samples_print_the_fraction_only_when_not_zero() -> None:
    raw = pl.DataFrame({"t": ["2024-01-01T12:34:56.123"] * 2 + ["2024-01-02T00:00:00"] * 2})
    typed, _ = cast_column("t", "datetime")
    tracker = UniqueTracker([["t"]], "reject")
    tracker.check(raw.with_columns(typed))
    values = [s.values["t"] for s in tracker.results()[0].samples]
    assert values == ["2024-01-01 12:34:56.123", "2024-01-02 00:00:00"]


def test_all_null_files_neither_fail_nor_remember_keys() -> None:
    tracker = UniqueTracker([["k"]], "reject")
    assert tracker.check(pl.DataFrame({"k": [None, None]}))[0].mask.to_list() == [False] * 2
    assert tracker.check(pl.DataFrame({"k": ["a", "a"]}))[0].mask.to_list() == [
        False,
        True,
    ]
    assert tracker.check(pl.DataFrame({"k": [None, None]}))[0].mask.to_list() == [False] * 2


def test_seeded_keys_count_as_target_duplicates() -> None:
    tracker = UniqueTracker([["id"]], "reject")
    tracker.seed(pl.DataFrame({"id": [1, 2, None]}))
    (check,) = tracker.check(pl.DataFrame({"id": [2, 3, 3, 4]}))
    assert check.mask.to_list() == [True, False, True, False]
    (result,) = tracker.results()
    assert (result.duplicates_count, result.target_duplicates_count) == (2, 1)


def test_restore_forgets_the_keys_added_since_the_snapshot() -> None:
    tracker = UniqueTracker([["id"]], "reject")
    tracker.check(pl.DataFrame({"id": [1]}))
    snapshot = tracker.snapshot()
    tracker.check(pl.DataFrame({"id": [1, 2]}))
    tracker.restore(snapshot)
    (check,) = tracker.check(pl.DataFrame({"id": [2]}))
    assert check.mask.to_list() == [False]
    assert tracker.results()[0].duplicates_count == 0


def test_a_skipped_row_neither_duplicates_nor_claims_its_key() -> None:
    """A row another check rejects is not the key's first occurrence: the valid row after it is."""
    tracker = UniqueTracker([["id"]], "reject")
    skip = pl.Series([True, False, False, True, False])
    (check,) = tracker.check(pl.DataFrame({"id": ["A", "A", "B", "B", "A"]}), skip)
    assert check.mask.to_list() == [False, False, False, False, True]
    (check,) = tracker.check(pl.DataFrame({"id": ["B", "C"]}), pl.Series([False, True]))
    assert check.mask.to_list() == [True, False]
    assert tracker.check(pl.DataFrame({"id": ["C"]}))[0].mask.to_list() == [False]


def test_a_row_rejected_by_one_unique_constraint_claims_no_key_in_another() -> None:
    """(A,X) is kept; (A,Y) is a duplicate id, so its Y is free for (B,Y)."""
    tracker = UniqueTracker([["id"], ["code"]], "reject")
    df = pl.DataFrame({"id": ["A", "A", "B"], "code": ["X", "Y", "Y"]})
    by_id, by_code = tracker.check(df)
    assert by_id.mask.to_list() == [False, True, False]
    assert by_code.mask.to_list() == [False, False, False]
    assert tracker.check(pl.DataFrame({"id": ["C"], "code": ["Y"]}))[1].mask.to_list() == [True]


def test_a_later_row_sees_only_the_keys_of_accepted_earlier_rows() -> None:
    """Row 2 loses id A, so row 3's code Y is first; row 4 repeats row 3's code and id C."""
    tracker = UniqueTracker([["id"], ["code"]], "reject")
    df = pl.DataFrame({"id": ["A", "A", "B", "C"], "code": ["X", "Y", "Y", "Y"]})
    by_id, by_code = tracker.check(df)
    assert by_id.mask.to_list() == [False, True, False, False]
    assert by_code.mask.to_list() == [False, False, False, True]


def test_a_rejected_row_is_flagged_by_every_key_an_accepted_earlier_row_holds() -> None:
    """Row 4 repeats id A of row 1 and code Y of row 3, both accepted; chunking changes nothing."""
    rows = {"id": ["A", "A", "B", "A"], "code": ["X", "Y", "Y", "Y"]}
    whole = UniqueTracker([["id"], ["code"]], "reject").check(pl.DataFrame(rows))
    assert [c.mask.to_list() for c in whole] == [[False, True, False, True], [False, False, False, True]]
    split = UniqueTracker([["id"], ["code"]], "reject")
    head = split.check(pl.DataFrame(rows)[:3])
    tail = split.check(pl.DataFrame(rows)[3:])
    assert [h.mask.to_list() + t.mask.to_list() for h, t in zip(head, tail, strict=True)] == [
        c.mask.to_list() for c in whole
    ]


def test_a_chunk_is_never_joined_against_all_seen_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    tracker = UniqueTracker([["a"]], "reject")
    tracker.check(pl.DataFrame({"a": range(1000)}))
    join, sizes = pl.DataFrame.join, list[int]()

    def sized(df: pl.DataFrame, other: pl.DataFrame, *args: Any, **kwargs: Any) -> pl.DataFrame:
        sizes.append(other.height)  # a join hashes its right side
        return join(df, other, *args, **kwargs)

    monkeypatch.setattr(pl.DataFrame, "join", sized)
    (check,) = tracker.check(pl.DataFrame({"a": [5, 2000, 999, 2001]}))
    assert check.mask.to_list() == [True, False, True, False]
    assert max(sizes) <= 4
