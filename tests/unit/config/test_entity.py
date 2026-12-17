"""Messages are the inner text of the recorded `conformance/config/<case>` errors (the `entities[0] (entity.name=orders): ` prefix belongs to the root parser)."""

import copy

import pytest

from floe.config.entity import parse_entity
from floe.config.types import max_level, min_rows_level, rule_level
from floe.errors import FloeConfigError
from floe.pii import PiiColumn

BASE: dict[object, object] = {
    "name": "orders",
    "source": {"format": "csv", "path": "in/orders.csv"},
    "sink": {"accepted": {"format": "parquet", "path": "out/accepted"}},
    "policy": {"severity": "warn"},
    "schema": {
        "columns": [
            {"name": "id", "type": "string"},
            {"name": "amt", "type": "number"},
        ]
    },
}


def entity(**overrides: object) -> dict[object, object]:
    value = copy.deepcopy(BASE)
    for key, new in overrides.items():
        if new is ...:
            del value[key]
        else:
            value[key] = new
    return value


def message(value: object) -> str:
    with pytest.raises(FloeConfigError) as err:
        parse_entity(value)
    return str(err.value)


def test_minimal_entity() -> None:
    parsed = parse_entity(entity())
    assert (parsed.name, parsed.id, parsed.incremental_mode) == (
        "orders",
        "orders",
        "none",
    )
    assert (parsed.source.format, parsed.source.path) == ("csv", "in/orders.csv")
    assert parsed.sink.accepted.path == "out/accepted"
    assert parsed.policy.severity == "warn"
    assert [c.column_type for c in parsed.schema_.columns] == ["string", "number"]
    assert (
        parsed.metadata
        is parsed.state
        is parsed.pii
        is parsed.schema_.schema_evolution
        is None
    )


def test_full_entity() -> None:
    parsed = parse_entity(
        entity(
            metadata={"owner": "me", "tags": ["a", "b"]},
            domain="sales",
            incremental_mode=" File ",  # parse_incremental_mode_case_insensitive
            state={"path": "s"},
            schema={
                "normalize_columns": {"enabled": True, "strategy": "snake_case"},
                "mismatch": {"missing_columns": "fill_nulls"},
                "schema_evolution": {"mode": "Add_Columns"},
                "primary_key": ["id"],
                "unique_keys": [["id", "amt"]],
                "columns": [{"name": "id", "source": "$.id", "type": "uint8"}],
            },
            pii={
                "columns": [
                    {"name": "id", "strategy": " Mask ", "mask_pattern": "{first2}"}
                ]
            },
        )
    )
    assert parsed.incremental_mode == "file"
    assert parsed.domain == "sales"
    assert parsed.metadata is not None
    assert parsed.metadata.tags == ["a", "b"]
    assert parsed.state is not None
    assert parsed.state.path == "s"
    schema = parsed.schema_
    assert schema.normalize_columns is not None
    assert schema.normalize_columns.strategy == "snake_case"
    assert schema.schema_evolution is not None
    assert (schema.schema_evolution.mode, schema.schema_evolution.on_incompatible) == (
        "add_columns",
        "fail",
    )
    assert schema.unique_keys == [["id", "amt"]]
    assert parsed.pii is not None
    assert parsed.pii.columns == [PiiColumn("id", "mask", mask_pattern="{first2}")]


def test_choice_trims_rust_white_space_only() -> None:
    assert (
        parse_entity(entity(incremental_mode="\u00a0file\u3000")).incremental_mode
        == "file"
    )
    # U+001C is not White_Space in Rust, so `trim()` keeps it and the value is rejected
    assert message(entity(incremental_mode="\x1cfile")) == (
        "unsupported value at entity.incremental_mode: \x1cfile (allowed: none, archive, file)"
    )


def test_null_optionals_are_absent() -> None:  # parse_yaml_optional_null_is_absent
    parsed = parse_entity(entity(domain=None, incremental_mode=None))
    assert parsed.domain is None
    assert parsed.incremental_mode == "none"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ([], "expected map at entity"),  # parse_include_entity_file_not_a_map
        (
            entity(name=...),
            "missing required field entity.name",
        ),  # parse_entity_without_name
        (entity(name=5), "expected string at entity.name"),  # parse_yaml_name_is_int
        (
            entity(source=...),
            "missing required field entity.source",
        ),  # parse_missing_entity_source
        (entity(sink=...), "missing required field entity.sink"),
        (entity(policy=...), "missing required field entity.policy"),
        (entity(schema=...), "missing required field entity.schema"),
        (
            entity(domain=5),
            "expected string at entity.domain",
        ),  # parse_include_entity_file_domain_not_string
        (entity(bogus=1), "unknown field entity.bogus"),
        ({1: "x"}, "expected string key at entity"),
        (entity(metadata=None), "expected map at entity.metadata"),
        (entity(metadata={"tags": "a"}), "expected array at entity.metadata.tags"),
        (entity(metadata={"tags": [1]}), "expected string at entity.metadata.tags[0]"),
        (entity(state={"bogus": 1}), "unknown field entity.state.bogus"),
        (entity(state=[]), "expected map at entity.state"),
    ],
)
def test_entity_errors(value: object, expected: str) -> None:
    assert message(value) == expected


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        # parse_incremental_mode_unsupported
        (
            {"incremental_mode": "daily"},
            "unsupported value at entity.incremental_mode: daily (allowed: none, archive, file)",
        ),
        # parse_policy_severity_unsupported / parse_policy_severity_case_sensitive
        (
            {"policy": {"severity": "ignore"}},
            "policy.severity=ignore is unsupported (allowed: warn, reject, abort)",
        ),
        (
            {"policy": {"severity": "Warn"}},
            "policy.severity=Warn is unsupported (allowed: warn, reject, abort)",
        ),
        ({"policy": {}}, "missing required field policy.severity"),
        (
            {"policy": {"severity": "reject", "max_rejection_rate": "x"}},
            "expected number at policy.max_rejection_rate",
        ),
        (
            {"policy": {"severity": "reject", "max_rejection_rate": True}},
            "expected number at policy.max_rejection_rate",
        ),
        (
            {"policy": {"severity": "reject", "max_rejection_rate": 1.5}},
            "expected number between 0 and 1 at policy.max_rejection_rate",
        ),
        (
            {"policy": {"severity": "warn", "max_rejection_rate": 0.1}},
            "policy.max_rejection_rate requires policy.severity=reject (got warn)",
        ),
        ({"policy": {"x": 1}}, "unknown field policy.x"),
        (
            {
                "schema": {
                    "columns": [],
                    "schema_evolution": {
                        "mode": "drop_columns",
                        "on_incompatible": False,
                    },
                }
            },
            "unsupported value at schema.schema_evolution.mode: drop_columns (allowed: strict, add_columns)",
        ),
        # parse_schema_evolution_mode_unsupported / parse_schema_evolution_on_incompatible_unsupported
        (
            {"schema": {"columns": [], "schema_evolution": {"mode": "drop_columns"}}},
            "unsupported value at schema.schema_evolution.mode: drop_columns (allowed: strict, add_columns)",
        ),
        (
            {
                "schema": {
                    "columns": [],
                    "schema_evolution": {"on_incompatible": "skip"},
                }
            },
            "unsupported value at schema.schema_evolution.on_incompatible: skip (allowed: fail)",
        ),
        ({"schema": {}}, "missing required field schema.columns"),
        ({"schema": {"columns": {}}}, "expected array at schema.columns"),
        ({"schema": {"columns": [], "x": 1}}, "unknown field schema.x"),
        (
            {"schema": {"columns": [], "mismatch": {"x": 1}}},
            "unknown field schema.mismatch.x",
        ),
        (
            {"schema": {"columns": [], "normalize_columns": {"enabled": "yes"}}},
            "expected boolean at schema.normalize_columns.enabled",
        ),
        (
            {"schema": {"columns": [], "primary_key": "id"}},
            "expected array at schema.primary_key",
        ),
        (
            {"schema": {"columns": [], "unique_keys": [["a"], "b"]}},
            "expected array at schema.unique_keys[1]",
        ),
        (
            {"schema": {"columns": [], "unique_keys": [["a", 1]]}},
            "expected string at schema.unique_keys[0][1]",
        ),
        # parse_schema_column_wrapper
        (
            {
                "schema": {
                    "columns": [{"name": "id", "type": "string"}, {"name": "amt"}]
                }
            },
            "schema.columns[1]: missing required field schema.columns.type",
        ),
        (  # accepted but never applied, now refused
            {"schema": {"columns": [{"name": "id", "type": "string", "width": 3}]}},
            "schema.columns[0]: schema.columns.width is not supported (see CHANGELOG)",
        ),
        (
            {"schema": {"columns": [{"name": "id", "type": "string", "trim": True}]}},
            "schema.columns[0]: schema.columns.trim is not supported (see CHANGELOG)",
        ),
        (  # replaced by schema.unique_keys
            {"schema": {"columns": [{"name": "id", "type": "string", "unique": True}]}},
            "schema.columns[0]: schema.columns.unique is not supported (see CHANGELOG); use schema.unique_keys",
        ),
        (
            {"incremental_mode": " Row "},
            "incremental_mode=row is not supported (see CHANGELOG)",
        ),
        (
            {"schema": {"columns": [{"name": "id", "type": "string", "x": 1}]}},
            "schema.columns[0]: unknown field schema.columns.x",
        ),
        (
            {"schema": {"columns": [5]}},
            "schema.columns[0]: expected map at schema.columns",
        ),
        # parse_pii_column_wrapper
        (
            {"pii": {"columns": [{"name": "id"}]}},
            "pii.columns[0]: missing required field pii.columns.strategy",
        ),
        # parse_pii_strategy_unsupported (the message echoes the trimmed, lowercased value)
        (
            {"pii": {"columns": [{"name": "id", "strategy": "encrypt"}]}},
            "pii.columns[0]: pii.columns[name=id].strategy=encrypt is unsupported (allowed: hash, drop, nullify, redact, mask)",
        ),
        (
            {"pii": {"columns": [{"name": "id", "strategy": " ENCRYPT "}]}},
            "pii.columns[0]: pii.columns[name=id].strategy=encrypt is unsupported (allowed: hash, drop, nullify, redact, mask)",
        ),
        ({"pii": {"columns": 1}}, "expected array at pii.columns"),
        ({"pii": {}}, "missing required field pii.columns"),
        ({"pii": {"columns": [], "x": 1}}, "unknown field pii.x"),
        (
            {"pii": {"columns": [{"name": "id", "strategy": "hash", "x": 1}]}},
            "pii.columns[0]: unknown field pii.columns.x",
        ),
    ],
)
def test_block_errors(overrides: dict[str, object], expected: str) -> None:
    assert message(entity(**overrides)) == expected


def test_tokenize_is_parsed_and_left_to_validation() -> None:
    parsed = parse_entity(
        entity(pii={"columns": [{"name": "id", "strategy": "tokenize"}]})
    )
    assert parsed.pii is not None
    assert parsed.pii.columns[0].strategy == "tokenize"


def test_schema_evolution_defaults() -> None:  # parse_schema_evolution_strict_fail_ok
    schema: dict[str, object] = {
        "columns": [],
        "schema_evolution": {"mode": "strict", "on_incompatible": "fail"},
    }
    evolution = parse_entity(entity(schema=schema)).schema_.schema_evolution
    assert evolution is not None
    assert (evolution.mode, evolution.on_incompatible) == ("strict", "fail")
    assert (
        parse_entity(
            entity(schema={"columns": [], "schema_evolution": {}})
        ).schema_.schema_evolution
        is not None
    )


def test_source_defaults_and_options_overlay() -> None:
    source = parse_entity(entity()).source
    assert (source.cast_mode, source.options.separator, source.options.header_row) == (
        "strict",
        ";",
        1,
    )
    assert (source.options.header, source.options.null_values) == (True, [""])
    tsv = parse_entity(
        entity(source={"format": "tsv", "path": "p", "options": {"header": False}})
    ).source
    assert (tsv.options.separator, tsv.options.header, tsv.options.encoding) == (
        "\t",
        False,
        "UTF8",
    )
    named = parse_entity(
        entity(
            source={
                "format": "csv",
                "path": "p",
                "filesystem": "lake",
            }
        ),
        "lake",
        "orders",
    ).source
    assert (named.storage, named.source_ref, named.resource) == (
        "lake",
        "lake",
        "orders",
    )


def test_sink_target_blocks_and_defaults() -> None:
    accepted: dict[str, object] = {
        "format": "iceberg",
        "path": "p",
        "options": {"compression": "zstd"},
        "merge": {"scd2": {"valid_to_column": "v"}, "ignore_columns": ["a"]},
        "iceberg": {"table": "t"},
        "partition_by": ["id"],
        "partition_spec": [{"column": "id"}, {"column": "d", "transform": "day"}],
    }
    sink = parse_entity(
        entity(sink={"write_mode": " Merge_SCD2 ", "accepted": accepted, "archive": {}})
    ).sink
    target = sink.accepted
    assert (sink.write_mode, target.write_mode) == ("merge_scd2", "merge_scd2")
    assert target.options is not None and target.options.compression == "zstd"
    assert target.merge is not None and target.merge.scd2 is not None
    assert target.merge.scd2.valid_to_column == "v"
    assert target.iceberg is not None and target.iceberg.table == "t"
    assert target.partition_spec is not None
    assert [f.transform for f in target.partition_spec] == ["identity", "day"]
    assert sink.archive is not None and sink.archive.path == "archive"
    assert sink.rejected is None
    assert parse_entity(entity()).sink.write_mode == "overwrite"
    raw = parse_entity(
        entity(
            sink={
                "accepted": {
                    **_ACCEPTED,
                    "delta": {"catalog": "u", "schema": "s", "table": "t"},
                }
            }
        )
    ).sink.accepted
    assert raw.delta is not None and raw.delta.table == "t"


_ACCEPTED = {"format": "parquet", "path": "p"}


_ERRORS: list[tuple[dict[str, object], str]] = [
    (
        {"source": {"format": "csv", "path": "p", "bogus": 1}},
        "unknown field source.bogus",
    ),
    (
        {
            "source": {
                "format": "csv",
                "path": "p",
                "storage": "a",
                "filesystem": "b",
            }
        },
        "source.storage and source.filesystem are mutually exclusive",
    ),
    (
        {"source": {"format": "csv", "path": "p", "options": {"header_row": -1}}},
        "expected positive integer at source.options.header_row",
    ),
    ({"source": {"format": "csv"}}, "missing required field source.path"),
    (
        {"sink": {"accepted": _ACCEPTED, "write_mode": "upsert"}},
        "unsupported value at sink.write_mode: upsert (allowed: overwrite, append, merge_scd1, merge_scd2)",
    ),
    (
        {"sink": {"accepted": _ACCEPTED, "rejected": {**_ACCEPTED, "options": {}}}},
        "unknown field sink.rejected.options",
    ),
    (
        {
            "sink": {
                "accepted": _ACCEPTED,
                "rejected": {**_ACCEPTED, "storage": "a", "filesystem": "b"},
            }
        },
        "sink.rejected.storage and sink.rejected.filesystem are mutually exclusive",
    ),
    (
        {"sink": {"accepted": {**_ACCEPTED, "duckdb": {"table": "t"}}}},
        """sink.accepted.duckdb is only valid when format is "duckdb" (found format='parquet')""",
    ),
    (
        {"source": {"format": "csv", "path": "p", "source_ref": "x"}},
        "unknown field source.source_ref",
    ),
    (
        {"source": {"format": "csv", "path": "p", "resource": "x"}},
        "unknown field source.resource",
    ),
    (
        {"sink": {"accepted": {**_ACCEPTED, "partition_spec": [{}]}}},
        "missing required field sink.accepted.partition_spec[0].column",
    ),
    (
        {"sink": {"accepted": _ACCEPTED, "archive": {"bogus": 1}}},
        "unknown field sink.archive.bogus",
    ),
    ({"sink": {}}, "missing required field sink.accepted"),
]


@pytest.mark.parametrize(("overrides", "expected"), _ERRORS)
def test_source_and_sink_errors(overrides: dict[str, object], expected: str) -> None:
    assert message(entity(**overrides)) == expected


@pytest.mark.parametrize("severity", ["warn", "reject", "abort"])
def test_rule_level_is_the_policy_severity(severity: str) -> None:
    parsed = parse_entity(entity(policy={"severity": severity}))
    for rule, column in [
        ("not_null", parsed.schema_.columns[0]),
        ("unique", None),
        ("schema_mismatch", None),
    ]:
        assert rule_level(parsed, rule, column) == severity


def _col(**extra: object) -> dict[str, object]:
    return {"columns": [{"name": "id", "type": "string", **extra}]}


def test_rule_severity_parses_on_policy_and_column() -> None:
    parsed = parse_entity(
        entity(
            policy={"severity": "reject", "rule_severity": {"unique": "abort"}},
            schema=_col(rule_severity={"not_null": "warn"}),
        )
    )
    assert parsed.policy.rule_severity == {"unique": "abort"}
    assert parsed.schema_.columns[0].rule_severity == {"not_null": "warn"}
    assert rule_level(parsed, "unique") == "abort"
    assert rule_level(parsed, "not_null", parsed.schema_.columns[0]) == "warn"


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        (
            {"schema": _col(rule_severity={"not_nul": "warn"})},
            "schema.columns[0]: unknown field schema.columns.rule_severity.not_nul",
        ),
        (
            {"schema": _col(rule_severity={"unique": "warn"})},
            "schema.columns[0]: unknown field schema.columns.rule_severity.unique",
        ),
        (
            {"policy": {"severity": "warn", "rule_severity": {"max_rows": "warn"}}},
            "unknown field policy.rule_severity.max_rows",
        ),
        (
            {"schema": _col(rule_severity={"min_rows": "warn"})},
            "schema.columns[0]: unknown field schema.columns.rule_severity.min_rows",
        ),
        (
            {"policy": {"severity": "warn", "rule_severity": {"min_rows": "reject"}}},
            "policy.rule_severity.min_rows=reject is unsupported (allowed: warn, abort)",
        ),
        (
            {"policy": {"severity": "warn", "min_rows": 0}},
            "expected number greater than 0 at policy.min_rows",
        ),
        (
            {"policy": {"severity": "warn", "min_rows": -1}},
            "expected positive integer at policy.min_rows",
        ),
        (
            {"policy": {"severity": "warn", "min_rows": 1.5}},
            "expected integer at policy.min_rows",
        ),
        (
            {"schema": _col(rule_severity={"min_rows_per_file": "warn"})},
            "schema.columns[0]: unknown field schema.columns.rule_severity.min_rows_per_file",
        ),
        (
            {"schema": _col(rule_severity={"not_null": "Warn"})},
            "schema.columns[0]: schema.columns.rule_severity.not_null=Warn is unsupported (allowed: warn, reject, abort)",
        ),
        (
            {"policy": {"severity": "warn", "rule_severity": {"unique": "ignore"}}},
            "policy.rule_severity.unique=ignore is unsupported (allowed: warn, reject, abort)",
        ),
        (
            {"policy": {"severity": "warn", "rule_severity": "warn"}},
            "expected map at policy.rule_severity",
        ),
    ],
)
def test_rule_severity_errors(overrides: dict[str, object], expected: str) -> None:
    assert message(entity(**overrides)) == expected


_PREDICATE = {"name": "end_after_start", "left": "amt", "op": "ge", "right": "id"}


def _checks(*checks: object) -> dict[str, object]:
    return {"columns": [{"name": "id", "type": "string"}], "checks": list(checks)}


def test_schema_checks_parse() -> None:
    when = {"left": "id", "op": "eq", "value": "cancelled"}
    parsed = parse_entity(entity(schema=_checks(_PREDICATE, {"name": "zero_when_cancelled", "left": "amt", "op": "eq", "value": 0, "when": when, "severity": "warn"})))  # fmt: skip
    first, second = parsed.schema_.checks or []
    assert (first.name, first.left, first.op, first.right, first.value, first.when, first.severity) == ("end_after_start", "amt", "ge", "id", None, None, None)  # fmt: skip
    assert (second.value, second.severity) == (0, "warn")
    assert second.when is not None
    assert (second.when.left, second.when.op, second.when.value) == ("id", "eq", "cancelled")  # fmt: skip
    assert parse_entity(entity()).schema_.checks is None


@pytest.mark.parametrize(
    ("check", "expected"),
    [
        (
            {"left": "amt", "op": "not_null"},
            "missing required field schema.checks[0].name",
        ),
        (
            {**_PREDICATE, "op": ">="},
            "schema.checks[name=end_after_start].op=>= is unsupported (allowed: eq, ne, lt, le, gt, ge, is_null, not_null)",
        ),
        (
            {**_PREDICATE, "when": {"left": "id", "op": "=="}},
            "schema.checks[name=end_after_start].when.op=== is unsupported (allowed: eq, ne, lt, le, gt, ge, is_null, not_null)",
        ),
        (
            {**_PREDICATE, "severity": "fail"},
            "schema.checks[name=end_after_start].severity=fail is unsupported (allowed: warn, reject, abort)",
        ),
        (
            {**_PREDICATE, "when": {"left": "id", "op": "not_null", "when": {}}},
            "unknown field schema.checks[0].when.when",
        ),
        (
            {**_PREDICATE, "when": {"left": "id", "op": "not_null", "name": "x"}},
            "unknown field schema.checks[0].when.name",
        ),
        (
            {
                **_PREDICATE,
                "when": {"left": "id", "op": "not_null", "severity": "warn"},
            },
            "unknown field schema.checks[0].when.severity",
        ),
        ({**_PREDICATE, "and": []}, "unknown field schema.checks[0].and"),
        (
            {**_PREDICATE, "value": [1]},
            "expected number or string at schema.checks[0].value",
        ),
        (
            {**_PREDICATE, "value": True},
            "expected number or string at schema.checks[0].value",
        ),
        (
            {"name": "x", "op": "not_null"},
            "missing required field schema.checks[0].left",
        ),
        ("x", "expected map at schema.checks[0]"),
    ],
)
def test_schema_checks_errors(check: object, expected: str) -> None:
    assert message(entity(schema=_checks(check))) == expected


@pytest.mark.parametrize(
    ("policy", "level"),
    [
        ({"severity": "warn"}, "warn"),
        ({"severity": "reject"}, "abort"),
        ({"severity": "abort"}, "abort"),
        ({"severity": "reject", "rule_severity": {"min_rows": "warn"}}, "warn"),
        ({"severity": "warn", "rule_severity": {"min_rows": "abort"}}, "abort"),
    ],
)
def test_min_rows_parses_and_resolves_its_level(
    policy: dict[str, object], level: str
) -> None:
    parsed = parse_entity(entity(policy={**policy, "min_rows": 5})).policy
    assert parsed.min_rows == 5
    assert min_rows_level(parsed.severity, parsed.rule_severity) == level


def test_min_rows_level_maps_a_manifest_reject_to_abort() -> None:
    assert min_rows_level("warn", {"min_rows": "reject"}) == "abort"


def test_max_level_ignores_min_rows() -> None:
    policy = {"severity": "warn", "min_rows": 5, "rule_severity": {"min_rows": "abort"}}
    assert max_level(parse_entity(entity(policy=policy))) == "warn"
    policy["rule_severity"] = {"min_rows": "abort", "unique": "reject"}
    assert max_level(parse_entity(entity(policy=policy))) == "reject"


def test_value_check_keys_parse() -> None:
    column = {"name": "id", "type": "string", "min": 0, "max": "9.5", "allowed_values": ["a", "b"]}  # fmt: skip
    column |= {"pattern": "[a-z]+", "min_length": 1, "max_length": 2}
    parsed = parse_entity(entity(schema={"columns": [column]})).schema_.columns[0]
    assert (parsed.min, parsed.max, parsed.allowed_values) == (0, "9.5", ["a", "b"])
    assert (parsed.pattern, parsed.min_length, parsed.max_length) == ("[a-z]+", 1, 2)
    ints = parse_entity(entity(schema=_col(allowed_values=[1, 2], min=1.5)))
    assert (ints.schema_.columns[0].allowed_values, ints.schema_.columns[0].min) == ([1, 2], 1.5)  # fmt: skip


def test_value_check_rules_are_rule_severity_keys() -> None:
    rules = dict.fromkeys(("out_of_range", "not_allowed", "pattern_mismatch", "length"), "warn")  # fmt: skip
    parsed = parse_entity(
        entity(
            policy={"severity": "reject", "rule_severity": rules},
            schema=_col(rule_severity=rules),
        )
    )
    assert (
        parsed.policy.rule_severity == parsed.schema_.columns[0].rule_severity == rules
    )


_NOT_VALUES = "expected non-empty array of all strings or all integers at schema.columns.allowed_values"  # fmt: skip


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({"min": True}, "expected number or string at schema.columns.min"),
        ({"max": [1]}, "expected number or string at schema.columns.max"),
        ({"allowed_values": []}, _NOT_VALUES),
        ({"allowed_values": ["a", 1]}, _NOT_VALUES),
        ({"allowed_values": [1.5]}, _NOT_VALUES),
        ({"allowed_values": [True]}, _NOT_VALUES),
        ({"allowed_values": "a"}, _NOT_VALUES),
        ({"pattern": 1}, "expected string at schema.columns.pattern"),
        ({"min_length": "1"}, "expected integer at schema.columns.min_length"),
        ({"max_length": -1}, "expected positive integer at schema.columns.max_length"),
    ],
)
def test_value_check_shape_errors(extra: dict[str, object], expected: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        parse_entity(entity(schema=_col(**extra)))
    assert err.value.code == "config_invalid_value"
    assert str(err.value) == f"schema.columns[0]: {expected}"


def test_min_rows_per_file_parses_with_its_rule_severity() -> None:
    parsed = parse_entity(
        entity(
            policy={
                "severity": "warn",
                "min_rows_per_file": 1,
                "rule_severity": {"min_rows_per_file": "reject"},
            }
        )
    )
    assert parsed.policy.min_rows_per_file == 1
    assert rule_level(parsed, "min_rows_per_file") == "reject"
    assert parse_entity(entity()).policy.min_rows_per_file is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (0, "expected number greater than 0 at policy.min_rows_per_file"),
        (-1, "expected positive integer at policy.min_rows_per_file"),
        (1.5, "expected integer at policy.min_rows_per_file"),
        ("1", "expected integer at policy.min_rows_per_file"),
    ],
)
def test_min_rows_per_file_errors(value: object, expected: str) -> None:
    overrides = {"policy": {"severity": "warn", "min_rows_per_file": value}}
    assert message(entity(**overrides)) == expected


@pytest.mark.parametrize("policy", ["skip", "fail", "reprocess"])
def test_on_changed_file_values(policy: str) -> None:
    parsed = parse_entity(
        entity(incremental={"on_changed_file": f" {policy.title()} "})
    )
    assert parsed.incremental.on_changed_file == policy


def test_on_changed_file_defaults_to_skip() -> None:
    assert parse_entity(entity()).incremental.on_changed_file == "skip"
    assert parse_entity(entity(incremental={})).incremental.on_changed_file == "skip"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (
            {"on_changed_file": "retry"},
            "unsupported value at entity.incremental.on_changed_file: retry (allowed: skip, fail, reprocess)",
        ),
        ({"bogus": 1}, "unknown field entity.incremental.bogus"),
        ([], "expected map at entity.incremental"),
    ],
)
def test_on_changed_file_errors(value: object, expected: str) -> None:
    assert message(entity(incremental=value)) == expected
