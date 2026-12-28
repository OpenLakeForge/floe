"""The rules of an entity's columns, keys, value checks and predicates."""

import re

import polars as pl

from floe.checks.cast import column_dtype, decimal_type
from floe.checks.normalize import canonical, output_column_mapping, resolve_strategy, source_names
from floe.checks.values import literal
from floe.config.project import config_version
from floe.config.types import BUILTIN_RULES, ColumnConfig, EntityConfig, PredicateCondition
from floe.config.validate.common import fail, fail_named
from floe.errors import FloeConfigError
from floe.read.json import parse_selector as parse_json_selector
from floe.read.xml import parse_selector

MAX_JSON_COLUMNS = 1024
NORMALIZE_STRATEGIES = ("snake_case", "lower", "camel_case", "none")
MISMATCH_MISSING = ("reject_file", "fill_nulls")
MISMATCH_EXTRA = ("reject_file", "ignore")
# `time` is not supported.
COLUMN_TYPES = ("string", "number", "boolean", "datetime", "date")
_VALUE_KEYS = {"min", "max", "allowed_values", "pattern", "min_length", "max_length"}
# Same normalisation as `checks/cast.py`, so every accepted type casts.
TYPE_NAMES = {
    *("string", "str", "text", "boolean", "bool", "datetime", "timestamp", "date"),
    *("number", "float", "float32", "float64", "double", "int"),
    *("int8", "int16", "int32", "int64", "integer", "long"),
    *("uint8", "uint16", "uint32", "uint64"),
}


def _check_column_rules(entity: EntityConfig) -> None:
    primary = {k.strip() for k in entity.schema_.primary_key or []}
    for column in entity.schema_.columns:
        rules = column.rule_severity or {}
        required = column.nullable is False or column.name in primary
        for rule, bad, why in (
            (
                "cast_error",
                canonical(column.column_type) in ("string", "str", "text"),
                "a string column has no cast check",
            ),
            (
                "not_null",
                not required,
                "the column is not required (set nullable=false or add it to schema.primary_key)",
            ),
            ("out_of_range", column.min is None and column.max is None, "the column has no min or max"),
            ("not_allowed", column.allowed_values is None, "the column has no allowed_values"),
            ("pattern_mismatch", column.pattern is None, "the column has no pattern"),
            (
                "length",
                column.min_length is None and column.max_length is None,
                "the column has no min_length or max_length",
            ),
        ):
            if rule in rules and bad:
                raise fail(
                    entity,
                    f"schema.columns[name={column.name}].rule_severity.{rule} is not applicable: {why}",
                    code="config_conflict",
                )
        check_value_checks(entity.name, column)


def check_value_checks(entity_name: str, c: ColumnConfig) -> None:
    where = f"schema.columns[name={c.name}]"
    keys = {k: v for k, v in c.model_dump(include=_VALUE_KEYS).items() if v is not None}
    if not keys:
        return
    dtype = column_dtype(c.column_type)
    for names, applies, kinds in (
        (("min", "max"), dtype.is_numeric() or dtype.is_temporal(), "int, float, decimal, date or datetime"),
        (("allowed_values",), dtype.is_integer() or dtype == pl.String, "int or string"),
        (("pattern", "min_length", "max_length"), dtype == pl.String, "string"),
    ):
        for key in names:
            if key in keys and not applies:
                raise fail_named(
                    entity_name,
                    f"{where}.{key} is not applicable: column type {c.column_type} is not {kinds}",
                    code="config_conflict",
                )
    values = [(f"allowed_values[{i}]", v) for i, v in enumerate(c.allowed_values or [])]
    typed = {k: pl.lit(keys[k]) for k in ("min_length", "max_length") if k in keys}
    for key, value in [*((k, keys[k]) for k in ("min", "max") if k in keys), *values]:
        try:
            typed[key] = pl.lit(literal(c.column_type, value), dtype)
        except FloeConfigError as err:
            raise fail_named(entity_name, f"{where}.{key}={err}", code="config_invalid_value") from err
    for lo, hi in (("min", "max"), ("min_length", "max_length")):
        if lo in typed and hi in typed and pl.select(typed[lo] > typed[hi]).item():
            raise fail_named(
                entity_name, f"{where}.{lo}={keys[lo]} is greater than {hi}={keys[hi]}", code="config_conflict"
            )
    if c.pattern is not None:
        try:
            pl.select(pl.lit("", pl.String).str.contains(rf"\A(?:{c.pattern})\z"))
        except pl.exceptions.ComputeError as err:
            raise fail_named(entity_name, f"{where}.pattern is invalid: {err}", code="config_invalid_value") from err


_CHECK_NAME = re.compile(r"[a-z][a-z0-9_]*")
_KINDS = {
    "string": "string",
    "str": "string",
    "text": "string",
    "boolean": "boolean",
    "bool": "boolean",
    "date": "date",
    "datetime": "datetime",
    "timestamp": "datetime",
}


def _condition(entity: EntityConfig, c: PredicateCondition, where: str, types: dict[str, str]) -> None:
    for key, column in (("left", c.left), ("right", c.right)):
        if column is not None and column not in types:
            raise fail(
                entity, f"{where}.{key}={column} is not a column in schema.columns", code="config_unknown_reference"
            )
    unary = c.op in ("is_null", "not_null")
    if (c.right is not None) + (c.value is not None) != (0 if unary else 1):
        need = "takes neither right nor value" if unary else "needs exactly one of right or value"
        raise fail(entity, f"{where} {need} for op={c.op}", code="config_conflict")
    kind = _KINDS.get(canonical(types[c.left]), "number")
    other = None if c.right is None else _KINDS.get(canonical(types[c.right]), "number")
    if other is not None and other != kind:
        raise fail(entity, f"{where} compares {c.left} ({kind}) with {c.right} ({other})", code="config_conflict")
    if c.op in ("lt", "le", "gt", "ge") and kind in ("string", "boolean"):
        raise fail(
            entity,
            f"{where}.op={c.op} is not applicable to {kind} column {c.left} (allowed: eq, ne, is_null, not_null)",
            code="config_conflict",
        )
    if c.value is None:
        return
    if kind == "boolean":  # there is no boolean literal: the reader refuses a YAML `true`
        raise fail(
            entity,
            f"{where}.value is not supported for boolean column {c.left} (compare with right, or use is_null or not_null)",
            code="config_invalid_value",
        )
    try:
        literal(types[c.left], c.value)
    except FloeConfigError as err:
        raise fail(entity, f"{where}.value={err}", code="config_invalid_value") from err


def _check_predicates(entity: EntityConfig) -> None:
    types = {c.name: c.column_type for c in entity.schema_.columns}
    seen: set[str] = set()
    for index, p in enumerate(entity.schema_.checks or []):
        where = f"schema.checks[name={p.name}]"
        if not _CHECK_NAME.fullmatch(p.name):
            raise fail(
                entity,
                f"schema.checks[{index}].name={p.name} is invalid (use lower snake_case)",
                code="config_invalid_value",
            )
        if p.name in BUILTIN_RULES:
            raise fail(entity, f"{where}.name is reserved for a built-in rule", code="config_conflict")
        if p.name in seen:
            raise fail(entity, f"schema.checks: check name {p.name} is duplicated", code="config_duplicate")
        seen.add(p.name)
        _condition(entity, p, where, types)
        if p.when is not None:
            _condition(entity, p.when, f"{where}.when", types)


def _check_primary_key(entity: EntityConfig) -> None:
    primary_key = entity.schema_.primary_key
    if primary_key is None:
        return
    if not primary_key:
        raise fail(entity, "schema.primary_key must not be empty", code="config_invalid_value")
    columns = {c.name: c for c in reversed(entity.schema_.columns)}
    seen: set[str] = set()
    for index, name in enumerate(primary_key):
        value = name.strip()
        if not value:
            raise fail(entity, f"schema.primary_key[{index}] must not be empty", code="config_invalid_value")
        if value in seen:
            raise fail(entity, f"schema.primary_key has duplicate column {value}", code="config_duplicate")
        seen.add(value)
        if value not in columns:
            raise fail(
                entity,
                f"schema.primary_key[{index}]={value} references unknown schema column",
                code="config_unknown_reference",
            )
        if columns[value].nullable is True:
            raise fail(
                entity,
                f"schema.primary_key column {value} cannot set nullable=true",
                code="config_conflict",
            )


def _check_unique_keys(entity: EntityConfig) -> None:
    # ponytail: override and dedup warnings are not emitted; they are not errors.
    unique_keys = entity.schema_.unique_keys
    if unique_keys is None:
        return
    if not unique_keys:
        raise fail(entity, "schema.unique_keys must not be empty", code="config_invalid_value")
    names = {c.name for c in entity.schema_.columns}
    for index, key in enumerate(unique_keys):
        where = f"schema.unique_keys[{index}]"
        if not key:
            raise fail(entity, f"{where} must not be empty", code="config_invalid_value")
        seen: set[str] = set()
        for column_index, name in enumerate(key):
            value = name.strip()
            if not value:
                raise fail(entity, f"{where}[{column_index}] must not be empty", code="config_invalid_value")
            if value not in names:
                raise fail(
                    entity,
                    f"{where}[{column_index}]={value} references unknown schema column",
                    code="config_unknown_reference",
                )
            if value in seen:
                raise fail(entity, f"{where} has duplicate column {value}", code="config_duplicate")
            seen.add(value)


def _check_evolution(entity: EntityConfig, version: str) -> None:
    evolution = entity.schema_.schema_evolution
    if evolution is None:
        return
    if config_version(version) < (0, 2):
        raise fail(entity, 'schema.schema_evolution requires root.version >= "0.2"', code="config_version")
    if evolution.mode == "add_columns" and entity.sink.accepted.format != "iceberg":
        raise fail(
            entity,
            "schema.schema_evolution.mode=add_columns requires sink.accepted.format=iceberg",
            code="config_conflict",
        )


def validate_schema(entity: EntityConfig, version: str) -> None:
    schema = entity.schema_
    part = entity.source.partitioning  # derived columns are not read from the file
    derived = {part.date_column, part.batch_column} if part else set[str | None]()
    inputs = [c for c in schema.columns if c.name not in derived]
    if entity.source.format == "json" and len(inputs) > MAX_JSON_COLUMNS:
        raise fail(
            entity,
            f"schema.columns has {len(inputs)} entries which exceeds the JSON selector limit of {MAX_JSON_COLUMNS}",
            code="config_invalid_value",
        )
    strategy = schema.normalize_columns and schema.normalize_columns.strategy
    if strategy is not None and canonical(strategy) not in {canonical(s) for s in NORMALIZE_STRATEGIES}:
        raise fail(
            entity,
            f"schema.normalize_columns.strategy={strategy} is unsupported (allowed: {', '.join(NORMALIZE_STRATEGIES)})",
            code="config_invalid_value",
        )
    try:
        resolved = resolve_strategy(schema)
        source_names(schema.columns, resolved)
        output_column_mapping(schema.columns, resolved)
    except FloeConfigError as err:
        raise FloeConfigError(f"entity.name={entity.name} {err}", code=err.code) from err  # the inner code
    mismatch = schema.mismatch
    if mismatch is not None:
        for field, policy, allowed in (
            ("missing_columns", mismatch.missing_columns, MISMATCH_MISSING),
            ("extra_columns", mismatch.extra_columns, MISMATCH_EXTRA),
        ):
            if policy is not None and policy not in allowed:
                raise fail(
                    entity,
                    f"schema.mismatch.{field}={policy} is unsupported (allowed: {', '.join(allowed)})",
                    code="config_invalid_value",
                )
    for index, column in enumerate(inputs):
        kind = canonical(column.column_type)
        try:
            exact = decimal_type(column.column_type)
        except ValueError as err:
            raise fail(
                entity,
                f"schema.columns[{index}].type: {err}",
                code="config_invalid_value",
            ) from err
        if kind == "decimal":  # Float64 cannot hold exact decimals; scale is required
            raise fail(
                entity,
                f"schema.columns[{index}].type=decimal needs a precision and scale, "
                "e.g. decimal(19,2); use float64 for approximate numbers",
                code="config_invalid_value",
            )
        if exact is None and kind not in TYPE_NAMES:
            raise fail(
                entity,
                f"schema.columns[{index}].type={column.column_type} is unsupported "
                f"for column {column.name} (allowed: {', '.join(COLUMN_TYPES)})",
                code="config_invalid_value",
            )
        parse = {"xml": parse_selector, "json": parse_json_selector}.get(entity.source.format)
        if parse:
            selector = column.source if column.source is not None else column.name
            try:
                parse(selector)
            except ValueError as err:
                raise fail(
                    entity,
                    f"schema.columns[{index}].source={selector} is invalid: {err}",
                    code="config_invalid_value",
                ) from err
    _check_primary_key(entity)
    _check_unique_keys(entity)
    _check_column_rules(entity)
    _check_predicates(entity)
    _check_evolution(entity, version)
