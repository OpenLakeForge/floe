"""Entity validation, ported from `config/validate.rs` (`validate_sink`, `validate_schema` and their helpers)."""

import re
from pathlib import Path
from typing import cast

import polars as pl
from pydantic import BaseModel, SecretStr

from floe._version import __version__
from floe.checks.cast import column_dtype, decimal_type
from floe.checks.normalize import (
    normalize_name,
    output_column_mapping,
    output_names,
    resolve_strategy,
    source_names,
)
from floe.checks.values import literal
from floe.config.project import (
    LineageConfig,
    RootConfig,
    config_version,
    validate_domains,
)
from floe.config.types import (
    BUILTIN_RULES,
    NO_ICEBERG,
    ColumnConfig,
    EntityConfig,
    PredicateCondition,
    WriteMode,
    catalog_ident,
    max_level,
    with_partition_columns,
)
from floe.errors import NOT_SUPPORTED, ErrorCode, FloeConfigError
from floe.extras import require
from floe.pii import token_n
from floe.read.json import parse_selector as parse_json_selector
from floe.read.xml import parse_selector
from floe.storage.resolve import resolve_path

MIN_VERSION = (0, 1)
QUALIFIED_VERSION = (0, 3)
# root.version is the minimum Floe release (major.minor) the config targets.
FLOE_VERSION = config_version(".".join(__version__.split(".")[:2]))
MAX_JSON_COLUMNS = 1024
CAST_MODES = ("strict", "coerce")
SOURCE_FORMATS = ("csv", "tsv", "parquet", "json", "orc", "avro", "xlsx", "xml")
REMOTE_URIS = tuple(f"{s}://" for s in ("s3", "gs", "gcs", "abfs", "abfss", "az"))
STORAGE_TYPES = ("local", "s3", "adls", "gcs")
NORMALIZE_STRATEGIES = ("snake_case", "lower", "camel_case", "none")
MISMATCH_MISSING = ("reject_file", "fill_nulls")
MISMATCH_EXTRA = ("reject_file", "ignore")
# `time` is not supported.
COLUMN_TYPES = ("string", "number", "boolean", "datetime", "date")
SINK_FORMATS = ("parquet", "iceberg", "delta")
PARQUET_COMPRESSIONS = ("snappy", "gzip", "zstd", "uncompressed")
PARTITION_TRANSFORMS = ("identity", "year", "month", "day", "hour", "bucket")
PARTITION_TOKENS = ("yyyy", "MM", "dd", "HH", "batch")
PARTITION_TOKEN = re.compile(r"\{([^{}]*)\}")
UNFILLED = re.compile(r"\{\{[^{}]*\}\}")
# Paths the placeholder check skips. An entity's data values (read options, column checks, pii, metadata) are
# literals; the root's variables, raw `incoming_dir` (templated into `resolved_incoming_dir`) and lineage block
# (a profile's is never templated, and an unexpanded api key counts as absent) are not routes.
_ENTITY_DATA = {"metadata", "schema", "pii", "source.options"}
_ROOT_SKIP = {"metadata", "env", "domains", "lineage", "local", "entities"}
# Iceberg accepts the merge modes; Parquet does not.
SINK_WRITE_MODES: dict[str, tuple[WriteMode, ...]] = {
    "parquet": ("overwrite", "append"),
    "iceberg": ("overwrite", "append", "merge_scd1", "merge_scd2"),
    "delta": ("overwrite", "append"),
}
SCD2_DEFAULTS = {
    "current_flag_column": "__floe_is_current",
    "valid_from_column": "__floe_valid_from",
    "valid_to_column": "__floe_valid_to",
}
_VALUE_KEYS = {"min", "max", "allowed_values", "pattern", "min_length", "max_length"}
# Same normalisation as `checks/cast.py`, so every accepted type casts.
_TYPE_NAMES = {
    *("string", "str", "text", "boolean", "bool", "datetime", "timestamp", "date"),
    *("number", "float", "float32", "float64", "double", "int"),
    *("int8", "int16", "int32", "int64", "integer", "long"),
    *("uint8", "uint16", "uint32", "uint64"),
}


def _canonical(value: str) -> str:
    # no trim; the run-time paths never trimmed.
    return value.lower().replace("-", "").replace("_", "")


def _fail(entity: EntityConfig, message: str, *, code: ErrorCode) -> FloeConfigError:
    return _fail_named(entity.name, message, code=code)


def _fail_named(name: str, message: str, *, code: ErrorCode) -> FloeConfigError:
    return FloeConfigError(f"entity.name={name} {message}", code=code)


def _level_source(entity: EntityConfig, levels: tuple[str, ...]) -> str:
    """What sets a level in `levels`: `policy.severity=<v>`, else the first `rule_severity` entry or predicate `severity` that does."""
    if entity.policy.severity in levels:
        return f"policy.severity={entity.policy.severity}"
    scopes = [("policy.rule_severity", entity.policy.rule_severity)] + [
        (f"schema.columns[name={c.name}].rule_severity", c.rule_severity) for c in entity.schema_.columns
    ]
    scopes += [
        (f"schema.checks[name={p.name}]", {"severity": p.severity}) for p in entity.schema_.checks or [] if p.severity
    ]
    return next(
        f"{where}.{rule}={level}"
        for where, found in scopes
        for rule, level in (found or {}).items()
        if level in levels and rule != "min_rows"
    )


def _check_column_rules(entity: EntityConfig) -> None:
    primary = {k.strip() for k in entity.schema_.primary_key or []}
    for column in entity.schema_.columns:
        rules = column.rule_severity or {}
        required = column.nullable is False or column.name in primary
        for rule, bad, why in (
            (
                "cast_error",
                _canonical(column.column_type) in ("string", "str", "text"),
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
                raise _fail(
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
                raise _fail_named(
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
            raise _fail_named(entity_name, f"{where}.{key}={err}", code="config_invalid_value") from err
    for lo, hi in (("min", "max"), ("min_length", "max_length")):
        if lo in typed and hi in typed and pl.select(typed[lo] > typed[hi]).item():
            raise _fail_named(
                entity_name, f"{where}.{lo}={keys[lo]} is greater than {hi}={keys[hi]}", code="config_conflict"
            )
    if c.pattern is not None:
        try:
            pl.select(pl.lit("", pl.String).str.contains(rf"\A(?:{c.pattern})\z"))
        except pl.exceptions.ComputeError as err:
            raise _fail_named(entity_name, f"{where}.pattern is invalid: {err}", code="config_invalid_value") from err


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
            raise _fail(
                entity, f"{where}.{key}={column} is not a column in schema.columns", code="config_unknown_reference"
            )
    unary = c.op in ("is_null", "not_null")
    if (c.right is not None) + (c.value is not None) != (0 if unary else 1):
        need = "takes neither right nor value" if unary else "needs exactly one of right or value"
        raise _fail(entity, f"{where} {need} for op={c.op}", code="config_conflict")
    kind = _KINDS.get(_canonical(types[c.left]), "number")
    other = None if c.right is None else _KINDS.get(_canonical(types[c.right]), "number")
    if other is not None and other != kind:
        raise _fail(entity, f"{where} compares {c.left} ({kind}) with {c.right} ({other})", code="config_conflict")
    if c.op in ("lt", "le", "gt", "ge") and kind in ("string", "boolean"):
        raise _fail(
            entity,
            f"{where}.op={c.op} is not applicable to {kind} column {c.left} (allowed: eq, ne, is_null, not_null)",
            code="config_conflict",
        )
    if c.value is None:
        return
    if kind == "boolean":  # there is no boolean literal: the reader refuses a YAML `true`
        raise _fail(
            entity,
            f"{where}.value is not supported for boolean column {c.left} (compare with right, or use is_null or not_null)",
            code="config_invalid_value",
        )
    try:
        literal(types[c.left], c.value)
    except FloeConfigError as err:
        raise _fail(entity, f"{where}.value={err}", code="config_invalid_value") from err


def _check_predicates(entity: EntityConfig) -> None:
    types = {c.name: c.column_type for c in entity.schema_.columns}
    seen: set[str] = set()
    for index, p in enumerate(entity.schema_.checks or []):
        where = f"schema.checks[name={p.name}]"
        if not _CHECK_NAME.fullmatch(p.name):
            raise _fail(
                entity,
                f"schema.checks[{index}].name={p.name} is invalid (use lower snake_case)",
                code="config_invalid_value",
            )
        if p.name in BUILTIN_RULES:
            raise _fail(entity, f"{where}.name is reserved for a built-in rule", code="config_conflict")
        if p.name in seen:
            raise _fail(entity, f"schema.checks: check name {p.name} is duplicated", code="config_duplicate")
        seen.add(p.name)
        _condition(entity, p, where, types)
        if p.when is not None:
            _condition(entity, p.when, f"{where}.when", types)


def _check_primary_key(entity: EntityConfig) -> None:
    primary_key = entity.schema_.primary_key
    if primary_key is None:
        return
    if not primary_key:
        raise _fail(entity, "schema.primary_key must not be empty", code="config_invalid_value")
    columns = {c.name: c for c in reversed(entity.schema_.columns)}
    seen: set[str] = set()
    for index, name in enumerate(primary_key):
        value = name.strip()
        if not value:
            raise _fail(entity, f"schema.primary_key[{index}] must not be empty", code="config_invalid_value")
        if value in seen:
            raise _fail(entity, f"schema.primary_key has duplicate column {value}", code="config_duplicate")
        seen.add(value)
        if value not in columns:
            raise _fail(
                entity,
                f"schema.primary_key[{index}]={value} references unknown schema column",
                code="config_unknown_reference",
            )
        if columns[value].nullable is True:
            raise _fail(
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
        raise _fail(entity, "schema.unique_keys must not be empty", code="config_invalid_value")
    names = {c.name for c in entity.schema_.columns}
    for index, key in enumerate(unique_keys):
        where = f"schema.unique_keys[{index}]"
        if not key:
            raise _fail(entity, f"{where} must not be empty", code="config_invalid_value")
        seen: set[str] = set()
        for column_index, name in enumerate(key):
            value = name.strip()
            if not value:
                raise _fail(entity, f"{where}[{column_index}] must not be empty", code="config_invalid_value")
            if value not in names:
                raise _fail(
                    entity,
                    f"{where}[{column_index}]={value} references unknown schema column",
                    code="config_unknown_reference",
                )
            if value in seen:
                raise _fail(entity, f"{where} has duplicate column {value}", code="config_duplicate")
            seen.add(value)


def _check_evolution(entity: EntityConfig, version: str) -> None:
    evolution = entity.schema_.schema_evolution
    if evolution is None:
        return
    if config_version(version) < (0, 2):
        raise _fail(entity, 'schema.schema_evolution requires root.version >= "0.2"', code="config_version")
    if evolution.mode == "add_columns" and entity.sink.accepted.format != "iceberg":
        raise _fail(
            entity,
            "schema.schema_evolution.mode=add_columns requires sink.accepted.format=iceberg",
            code="config_conflict",
        )


def _merge_list(entity: EntityConfig, field: str, values: list[str]) -> None:
    names = {c.name for c in entity.schema_.columns}
    primary_key = {c.strip() for c in entity.schema_.primary_key or []}
    where = f"sink.accepted.merge.{field}"
    seen: set[str] = set()
    for index, raw in enumerate(values):
        value = raw.strip()
        if not value:
            raise _fail(entity, f"{where}[{index}] must not be empty", code="config_invalid_value")
        if value not in names:
            raise _fail(
                entity,
                f"{where}[{index}]={value} references unknown schema column",
                code="config_unknown_reference",
            )
        if value in seen:
            raise _fail(entity, f"{where} has duplicate column {value}", code="config_duplicate")
        seen.add(value)
    for index, raw in enumerate(values):
        if raw.strip() in primary_key:
            raise _fail(
                entity,
                f"{where}[{index}]={raw.strip()} cannot reference schema.primary_key column",
                code="config_conflict",
            )


def _check_merge(entity: EntityConfig) -> None:
    merge = entity.sink.accepted.merge
    if merge is None:
        return
    mode = entity.sink.write_mode
    if not any(m.startswith("merge") for m in SINK_WRITE_MODES[entity.sink.accepted.format]):
        raise _fail(entity, "sink.accepted.merge requires sink.accepted.format=iceberg", code="config_conflict")
    if mode not in ("merge_scd1", "merge_scd2"):
        raise _fail(
            entity,
            "sink.accepted.merge is only supported with sink.write_mode=merge_scd1 or merge_scd2",
            code="config_conflict",
        )
    if mode == "merge_scd1" and merge.compare_columns is not None:
        raise _fail(
            entity,
            f"sink.accepted.merge.compare_columns with sink.write_mode=merge_scd1 {NOT_SUPPORTED}",
            code="config_not_supported",
        )
    for field in ("ignore_columns", "compare_columns"):
        values = getattr(merge, field)
        if values is not None:
            _merge_list(entity, field, values)
    if merge.scd2 is None:
        return
    if mode != "merge_scd2":
        raise _fail(
            entity,
            "sink.accepted.merge.scd2 is only supported with sink.write_mode=merge_scd2",
            code="config_conflict",
        )
    nc = entity.schema_.normalize_columns  # raw strategy: an unsupported one is validate_schema's error
    strategy = (nc.strategy or "snake_case") if nc and nc.enabled else None
    names = set(output_names(entity.schema_.columns, strategy))
    resolved = {
        field: (default if (v := getattr(merge.scd2, field)) is None else v).strip()
        for field, default in SCD2_DEFAULTS.items()
    }
    for field, value in resolved.items():
        if not value:
            raise _fail(entity, f"sink.accepted.merge.scd2.{field} must not be empty", code="config_invalid_value")
        if value in names:
            raise _fail(
                entity,
                f"sink.accepted.merge.scd2.{field}={value} collides with schema column name",
                code="config_conflict",
            )
    if len(set(resolved.values())) != len(resolved):
        raise _fail(entity, "sink.accepted.merge.scd2 column names must be unique", code="config_duplicate")


def _check_write_mode(entity: EntityConfig) -> None:
    mode, fmt = entity.sink.write_mode, entity.sink.accepted.format
    if mode not in SINK_WRITE_MODES[fmt]:
        raise _fail(
            entity,
            f"sink.write_mode={mode} is not supported by sink.accepted.format={fmt}",
            code="config_not_supported",
        )
    if mode in ("merge_scd1", "merge_scd2"):
        require("merge", "duckdb", f"entity.name={entity.name} sink.write_mode={mode}")
        primary_key = entity.schema_.primary_key
        if primary_key is None:
            raise _fail(entity, f"sink.write_mode={mode} requires schema.primary_key", code="config_missing_key")
        if not primary_key:
            raise _fail(
                entity,
                f"sink.write_mode={mode} requires non-empty schema.primary_key",
                code="config_missing_key",
            )
    _check_merge(entity)


def _check_partitioning(entity: EntityConfig) -> None:  # noqa: C901 -- older than the limit, see #1679
    accepted = entity.sink.accepted
    if accepted.partition_by is not None and accepted.partition_spec is not None:
        raise _fail(
            entity,
            "sink.accepted.partition_by and sink.accepted.partition_spec are mutually exclusive",
            code="config_conflict",
        )
    if accepted.partition_by is not None and accepted.format == "delta":
        names = {c.name for c in entity.schema_.columns}
        for index, column in enumerate(accepted.partition_by):
            if column not in names:
                raise _fail(
                    entity,
                    f"sink.accepted.partition_by[{index}]={column} references unknown schema column",
                    code="config_unknown_reference",
                )
            if accepted.partition_by.count(column) > 1:
                raise _fail(
                    entity, f"sink.accepted.partition_by has duplicate column {column}", code="config_duplicate"
                )
    elif accepted.partition_by is not None:
        raise _fail(
            entity,
            "sink.accepted.partition_by is not supported in 0.8; "
            "use sink.accepted.partition_spec with sink.accepted.format=iceberg",
            code="config_not_supported",
        )
    spec = accepted.partition_spec
    if spec is None:
        return
    where = "sink.accepted.partition_spec"
    if accepted.format != "iceberg":
        raise _fail(
            entity,
            f"{where} is only supported for sink.accepted.format=iceberg",
            code="config_conflict",
        )
    if not spec:
        raise _fail(entity, f"{where} must not be empty", code="config_invalid_value")
    names = {c.name for c in entity.schema_.columns}
    seen: set[tuple[str, str]] = set()
    for index, field in enumerate(spec):
        column = field.column.strip()
        if not column:
            raise _fail(entity, f"{where}[{index}].column must not be empty", code="config_invalid_value")
        if column not in names:
            raise _fail(
                entity,
                f"{where}[{index}].column={column} references unknown schema column",
                code="config_unknown_reference",
            )
        transform = field.transform.strip().lower()
        if transform not in PARTITION_TRANSFORMS:
            raise _fail(
                entity,
                f"{where}[{index}].transform={field.transform} is unsupported "
                f"(allowed: {', '.join(PARTITION_TRANSFORMS)})",
                code="config_invalid_value",
            )
        if transform == "bucket" and field.num_buckets is None:
            raise _fail(
                entity,
                f"{where}[{index}].num_buckets is required for transform=bucket",
                code="config_missing_key",
            )
        if transform != "bucket" and field.num_buckets is not None:
            raise _fail(
                entity,
                f"{where}[{index}].num_buckets is only supported with transform=bucket",
                code="config_conflict",
            )
        if field.num_buckets == 0:
            raise _fail(entity, f"{where}[{index}].num_buckets must be greater than 0", code="config_invalid_value")
        if (column, transform) in seen:
            raise _fail(entity, f"{where} has duplicate entry ({column}, {transform})", code="config_duplicate")
        seen.add((column, transform))


def _storage_ref(
    config: RootConfig,
    name: str | None,
    field: str,
    who: str,
) -> str:
    """`resolve_name` then `validate_reference`; `who` is the `entity.name=X ` prefix, empty for the report."""
    storages = config.storages
    if name is None:
        name = (storages and storages.default) or "local"
    if storages is None and name != "local":
        raise FloeConfigError(
            f"{who}{field} references unknown storage {name} (no storages block)",
            code="config_unknown_reference",
        )
    if storages and name not in {d.name for d in storages.definitions}:
        raise FloeConfigError(f"{who}{field} references unknown storage {name}", code="config_unknown_reference")
    return name


def _storage_type(config: RootConfig, name: str) -> str:
    definitions = config.storages.definitions if config.storages else []
    return next((d.type for d in definitions if d.name == name), "local")


def _check_iceberg(entity: EntityConfig, config: RootConfig, storage: str, kind: str = "accepted") -> None:
    """The catalog binding of `sink.<kind>`; a rejected Iceberg sink needs one even without an `iceberg` block."""
    target = getattr(entity.sink, kind)
    iceberg = target.iceberg
    if iceberg is None and kind == "rejected" and target.format == "iceberg":
        iceberg = NO_ICEBERG
    if iceberg is None:
        return
    if target.format != "iceberg":
        raise _fail(
            entity,
            f"sink.{kind}.iceberg is only supported for sink.{kind}.format=iceberg",
            code="config_conflict",
        )
    require("iceberg", "pyiceberg", f"entity.name={entity.name} sink.{kind}.format=iceberg")
    catalogs = config.catalogs
    name = iceberg.catalog if iceberg.catalog is not None else catalogs and catalogs.default
    if name is None:
        raise _fail(
            entity,
            f"sink.{kind}.iceberg.catalog is required (or set catalogs.default)",
            code="config_missing_key",
        )
    definitions = catalogs.definitions if catalogs else []
    definition = next((c for c in definitions if c.name == name), None)
    if definition is None:
        raise _fail(
            entity,
            f"sink.{kind}.iceberg.catalog references unknown catalog {name}",
            code="config_unknown_reference",
        )
    if definition.type == "unity":
        raise _fail(
            entity,
            f"sink.{kind}.iceberg.catalog={name} is a unity catalog, which only sink.accepted.format=delta supports",
            code="config_conflict",
        )
    if (
        definition.type == "glue"
        and "{domain}" in (definition.database or "")
        and not (iceberg.namespace or entity.domain)
    ):
        raise _fail(
            entity,
            f"sink.{kind}.iceberg.namespace or domain is required for catalog {name} database containing {{domain}}",
            code="config_missing_key",
        )
    # the registry checked `warehouse_storage`
    if kind == "accepted" and definition.type == "glue" and entity.sink.write_mode.startswith("merge"):
        # ponytail: merges run through DuckDB, attached to REST catalogs only; attach Glue when a merge needs it
        raise _fail(
            entity,
            f"sink.write_mode={entity.sink.write_mode} requires a rest catalog (glue supports overwrite and append)",
            code="config_not_supported",
        )
    if definition.warehouse_storage is None:
        type_ = _storage_type(config, storage)
        if type_ not in ("s3", "gcs", "adls"):
            raise _fail(
                entity,
                f"sink.{kind}.iceberg.catalog requires sink.{kind} storage type s3, gcs or adls (got {type_})",
                code="config_conflict",
            )
    # one string names one place only in one storage
    if (
        kind == "rejected"
        and iceberg.location is not None
        and definition.warehouse_storage in (None, storage)
        and iceberg.location.rstrip("/") == target.path.rstrip("/")
    ):
        raise _fail(
            entity,
            "sink.rejected.iceberg.location must differ from sink.rejected.path (raw file copies are written to the path)",
            code="config_conflict",
        )
    if kind == "rejected" and entity.sink.accepted.format == "iceberg":
        other = entity.sink.accepted.iceberg or NO_ICEBERG
        mine = (
            name,
            catalog_ident(iceberg.namespace or entity.domain or ""),
            catalog_ident(iceberg.table or f"{entity.name}_rejected"),
        )
        if mine == (
            other.catalog or (catalogs and catalogs.default),
            catalog_ident(other.namespace or entity.domain or ""),
            catalog_ident(other.table or entity.name),
        ):
            raise _fail(entity, "sink.rejected.iceberg must not write to the accepted table", code="config_conflict")


def _check_delta(entity: EntityConfig, config: RootConfig, storage: str) -> None:
    """The Unity binding of `sink.accepted.delta`; registering the table is done by `floe.delta.unity`."""
    accepted = entity.sink.accepted
    delta = accepted.delta
    if delta is None:
        return
    if accepted.format != "delta":
        raise _fail(
            entity, "sink.accepted.delta is only supported for sink.accepted.format=delta", code="config_conflict"
        )
    name = delta.catalog or (config.catalogs and config.catalogs.default)
    if name is None:
        raise _fail(
            entity, "sink.accepted.delta.catalog is required when no catalogs.default is set", code="config_missing_key"
        )
    for key, value in (("schema", delta.schema_), ("table", delta.table)):
        if value is None:
            raise _fail(entity, f"sink.accepted.delta.{key} is required", code="config_missing_key")
    definitions = config.catalogs.definitions if config.catalogs else []
    definition = next((c for c in definitions if c.name == name), None)
    if definition is None:
        raise _fail(
            entity, f"sink.accepted.delta.catalog references unknown catalog {name}", code="config_unknown_reference"
        )
    if definition.type != "unity":
        raise _fail(
            entity,
            f"sink.accepted.delta.catalog={name} must be a unity catalog (got {definition.type})",
            code="config_conflict",
        )
    if _storage_type(config, storage) != "s3":  # adls and gcs were refused above
        raise _fail(
            entity,
            f"sink.accepted.delta requires s3 storage (got {_storage_type(config, storage)})",
            code="config_not_supported",
        )


def _check_sink(entity: EntityConfig, config: RootConfig) -> None:  # noqa: C901 -- older than the limit, see #1679
    sink, accepted = entity.sink, entity.sink.accepted
    if accepted.format == "duckdb":  # reported first
        raise _fail(
            entity,
            f"sink.accepted.format={accepted.format} is not supported in 0.8",
            code="config_not_supported",
        )
    if accepted.format == "delta":
        require("delta", "deltalake", f"entity.name={entity.name} sink.accepted.format=delta")
    if accepted.format not in SINK_FORMATS:
        raise _fail(entity, f"sink.accepted.format={accepted.format} is unsupported", code="config_invalid_value")
    options = accepted.options
    if options is not None and accepted.format == "parquet":
        if options.compression not in (None, *PARQUET_COMPRESSIONS):
            raise _fail(
                entity,
                f"sink.accepted.options.compression={options.compression} is unsupported "
                f"(allowed: {', '.join(PARQUET_COMPRESSIONS)})",
                code="config_invalid_value",
            )
        for field in ("row_group_size", "max_size_per_file"):
            if getattr(options, field) == 0:
                raise _fail(
                    entity,
                    f"sink.accepted.options.{field} must be greater than 0",
                    code="config_invalid_value",
                )
    # abort writes the failing file to sink.rejected too
    if max_level(entity) in ("reject", "abort") and sink.rejected is None:
        raise _fail(
            entity,
            f"sink.rejected is required when {_level_source(entity, ('reject', 'abort'))}",
            code="config_missing_key",
        )
    if sink.rejected is not None and sink.rejected.format not in ("csv", "parquet", "iceberg"):
        raise _fail(
            entity,
            f"sink.rejected.format={sink.rejected.format} is unsupported",
            code="config_invalid_value",
        )
    if sink.rejected is not None:  # the rejected output appends its own __floe_* columns
        nc, columns = entity.schema_.normalize_columns, entity.schema_.columns
        strategy = (nc.strategy or "snake_case") if nc and nc.enabled else None
        for index, (column, out) in enumerate(zip(columns, output_names(columns, strategy), strict=True)):
            if out.startswith("__floe_"):  # the output name, after normalize_columns
                shown = column.name if out == column.name else f"{column.name} normalizes to {out}, which"
                raise _fail(
                    entity,
                    f"schema.columns[{index}].name={shown} is reserved (names starting with __floe_ are reserved when sink.rejected is set)",
                    code="config_invalid_value",
                )
    who = f"entity.name={entity.name} "
    accepted_storage = _storage_ref(config, accepted.storage, "sink.accepted.storage", who)
    _check_iceberg(entity, config, accepted_storage)
    if sink.rejected is not None:
        _check_iceberg(
            entity, config, _storage_ref(config, sink.rejected.storage, "sink.rejected.storage", who), "rejected"
        )
    if accepted.format == "delta" and _storage_type(config, accepted_storage) in (
        "adls",
        "gcs",
    ):
        raise _fail(
            entity,
            f"sink.accepted.format=delta is not supported on {_storage_type(config, accepted_storage)} storage yet",
            code="config_not_supported",
        )
    _check_delta(entity, config, accepted_storage)
    _check_partitioning(entity)
    _check_write_mode(entity)
    archive = sink.archive
    source = _storage_ref(config, entity.source.storage, "source.storage", who)
    if entity.state and entity.state.storage:
        _storage_ref(config, entity.state.storage, "state.storage", who)
    if archive is not None and archive.storage not in (None, source):
        raise _fail(
            entity,
            f"sink.archive.storage must match source.storage ({source})",
            code="config_conflict",
        )


def validate_schema(entity: EntityConfig, version: str) -> None:
    schema = entity.schema_
    part = entity.source.partitioning  # derived columns are not read from the file
    derived = {part.date_column, part.batch_column} if part else set[str | None]()
    inputs = [c for c in schema.columns if c.name not in derived]
    if entity.source.format == "json" and len(inputs) > MAX_JSON_COLUMNS:
        raise _fail(
            entity,
            f"schema.columns has {len(inputs)} entries which exceeds the JSON selector limit of {MAX_JSON_COLUMNS}",
            code="config_invalid_value",
        )
    strategy = schema.normalize_columns and schema.normalize_columns.strategy
    if strategy is not None and _canonical(strategy) not in {_canonical(s) for s in NORMALIZE_STRATEGIES}:
        raise _fail(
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
                raise _fail(
                    entity,
                    f"schema.mismatch.{field}={policy} is unsupported (allowed: {', '.join(allowed)})",
                    code="config_invalid_value",
                )
    for index, column in enumerate(inputs):
        kind = _canonical(column.column_type)
        try:
            exact = decimal_type(column.column_type)
        except ValueError as err:
            raise _fail(
                entity,
                f"schema.columns[{index}].type: {err}",
                code="config_invalid_value",
            ) from err
        if kind == "decimal":  # Float64 cannot hold exact decimals; scale is required
            raise _fail(
                entity,
                f"schema.columns[{index}].type=decimal needs a precision and scale, "
                "e.g. decimal(19,2); use float64 for approximate numbers",
                code="config_invalid_value",
            )
        if exact is None and kind not in _TYPE_NAMES:
            raise _fail(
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
                raise _fail(
                    entity,
                    f"schema.columns[{index}].source={selector} is invalid: {err}",
                    code="config_invalid_value",
                ) from err
    _check_primary_key(entity)
    _check_unique_keys(entity)
    _check_column_rules(entity)
    _check_predicates(entity)
    _check_evolution(entity, version)


def _check_source(entity: EntityConfig, config: RootConfig) -> None:  # noqa: C901 -- older than the limit, see #1679
    source = entity.source
    if source.format == "fixed":  # fixed-width is dropped
        raise _fail(entity, f"source.format={source.format} is not supported in 0.8", code="config_not_supported")
    if source.format not in SOURCE_FORMATS:
        raise _fail(entity, f"source.format={source.format} is unsupported", code="config_invalid_value")
    if source.cast_mode not in CAST_MODES:
        raise _fail(
            entity,
            f"source.cast_mode={source.cast_mode} is unsupported (allowed: {', '.join(CAST_MODES)})",
            code="config_invalid_value",
        )
    who = f"entity.name={entity.name} "
    _storage_ref(config, source.storage, "source.storage", who)
    options = source.options
    mode = options.json_mode or "array"
    if source.format == "json" and mode not in ("array", "ndjson"):
        raise _fail(
            entity,
            f"source.options.json_mode={mode} is unsupported (allowed: array, ndjson)",
            code="config_invalid_value",
        )
    if source.format == "xlsx":
        require("xlsx", "fastexcel", f"entity.name={entity.name} source.format=xlsx")
        sheet, header_row = options.sheet, options.header_row
        if sheet is not None and not sheet.strip():
            raise _fail(entity, "source.options.sheet must not be empty", code="config_invalid_value")
        header_row = 1 if header_row is None else header_row
        if header_row == 0:
            raise _fail(entity, "source.options.header_row must be greater than 0", code="config_invalid_value")
        data_row = header_row + 1 if options.data_row is None else options.data_row
        if data_row <= header_row:
            raise _fail(
                entity,
                "source.options.data_row must be greater than source.options.header_row",
                code="config_invalid_value",
            )
    if source.format == "xml":
        if not (options.row_tag or "").strip():
            raise _fail(entity, "source.options.row_tag is required for xml input", code="config_missing_key")
        for field in ("namespace", "value_tag"):
            value = getattr(options, field)
            if value is not None and not value.strip():
                raise _fail(entity, f"source.options.{field} must not be empty", code="config_invalid_value")
    # rejected at validate time, not when the reader opens the file.
    if source.format in ("csv", "tsv"):
        separator, encoding = options.separator or "", options.encoding or "utf8"
        if len(separator.encode()) != 1:
            raise _fail(entity, f"separator must be a single byte, got {separator!r}", code="config_invalid_value")
        if _canonical(encoding) not in ("utf8", "lossyutf8"):
            raise _fail(entity, f"unsupported encoding: {encoding}", code="config_invalid_value")


def _check_source_partitioning(entity: EntityConfig) -> None:
    p = entity.source.partitioning
    if p is None:
        return
    where, pattern = "source.partitioning", f"source.partitioning.pattern={p.pattern}"
    tokens = PARTITION_TOKEN.findall(p.pattern)
    if unknown := [t for t in tokens if t not in PARTITION_TOKENS]:
        allowed = ", ".join(f"{{{t}}}" for t in PARTITION_TOKENS)
        raise _fail(
            entity, f"{pattern} has unknown token {{{unknown[0]}}} (allowed: {allowed})", code="config_invalid_value"
        )
    if set("{}") & set(PARTITION_TOKEN.sub("", p.pattern)):
        raise _fail(entity, f"{pattern} has an unmatched brace", code="config_invalid_value")
    if repeated := [t for t in PARTITION_TOKENS if tokens.count(t) > 1]:
        raise _fail(entity, f"{pattern} repeats token {{{repeated[0]}}}", code="config_duplicate")
    if not {"yyyy", "MM", "dd"} <= set(tokens):
        raise _fail(entity, f"{pattern} must contain {{yyyy}}, {{MM}} and {{dd}}", code="config_invalid_value")
    # also the names after normalize_columns (the input names and the output names)
    nc, columns = entity.schema_.normalize_columns, entity.schema_.columns
    strategy = (nc.strategy or "snake_case") if nc and nc.enabled else None
    names = {c.name for c in columns} | set(output_names(columns, strategy))
    inputs = {normalize_name(c.source or c.name, strategy) for c in columns}
    for field, name in (("date_column", p.date_column), ("batch_column", p.batch_column)):
        if name is None:
            continue
        if not name.strip():
            raise _fail(entity, f"{where}.{field} must not be empty", code="config_invalid_value")
        if name in names or normalize_name(name, strategy) in inputs:
            raise _fail(entity, f"{where}.{field}={name} is already a column in schema.columns", code="config_conflict")
    if p.batch_column is not None and "batch" not in tokens:
        raise _fail(entity, f"{where}.batch_column requires {{batch}} in {where}.pattern", code="config_conflict")
    if p.batch_column == p.date_column:
        raise _fail(
            entity,
            f"{where}.batch_column={p.batch_column} must differ from {where}.date_column",
            code="config_conflict",
        )


def _check_state(entity: EntityConfig) -> None:
    state, archive = entity.state, entity.sink.archive
    if state and state.path is not None and not state.path.strip():
        raise _fail(entity, "entity.state.path must not be empty", code="config_invalid_value")
    mode = entity.incremental_mode
    if mode == "archive" and archive is None:
        raise _fail(entity, "incremental_mode=archive requires sink.archive", code="config_missing_key")
    # ponytail: no deprecation warning for `sink.archive` without a mode.
    if archive is not None and mode == "file":
        raise _fail(
            entity,
            f"sink.archive conflicts with incremental_mode={mode}; use incremental_mode=archive or remove sink.archive",
            code="config_conflict",
        )
    check_on_changed_file(entity)


def check_on_changed_file(entity: EntityConfig) -> None:
    """Also run on a manifest, which skips validation."""
    # Floe never deletes the old rows, so only an operator who removed them may re-queue an append (`floe state forget`)
    if entity.incremental.on_changed_file == "reprocess" and entity.sink.write_mode == "append":
        raise _fail(
            entity,
            "incremental.on_changed_file=reprocess conflicts with sink.write_mode=append: "
            "the old rows would stay; remove them and run `floe state forget` instead",
            code="config_conflict",
        )


def _pii_error(entity: EntityConfig, name: str, message: str, *, code: ErrorCode) -> FloeConfigError:
    return _fail(entity, f"pii.columns[name={name}]{message}", code=code)


def _check_pii(entity: EntityConfig) -> None:  # noqa: C901 -- older than the limit, see #1679
    pii = entity.pii
    if pii is None:
        return
    if max_level(entity) == "abort":
        raise _fail(
            entity,
            f"pii: masking is not applied when {_level_source(entity, ('abort',))} because the raw "
            "file is written to sink.rejected without DataFrame processing",
            code="config_conflict",
        )
    schema = entity.schema_
    mismatch = schema.mismatch
    for field, policy, fix in (
        ("missing_columns", mismatch and mismatch.missing_columns, "fill_nulls"),
        ("extra_columns", mismatch and mismatch.extra_columns, "ignore"),
    ):
        if policy == "reject_file":
            raise _fail(
                entity,
                f"pii: schema.mismatch.{field}=reject_file writes the raw unmasked file "
                "to sink.rejected before PII masking can be applied; "
                f"use {field}={fix} instead",
                code="config_conflict",
            )
    columns = {c.name: c for c in schema.columns}
    primary_key = set(schema.primary_key or [])
    mode = entity.sink.write_mode
    unique = primary_key | {c for key in schema.unique_keys or [] for c in key}
    seen: set[str] = set()
    for col in pii.columns:
        name, strategy = col.name, col.strategy
        if name in seen:
            raise _fail(entity, f"pii.columns: column name {name} is duplicated", code="config_duplicate")
        seen.add(name)
        if name not in columns:
            raise _fail(entity, f"pii.columns: {name} is not a schema column", code="config_unknown_reference")
        if strategy == "tokenize":
            raise _pii_error(
                entity,
                name,
                ".strategy=tokenize is not yet supported",
                code="config_not_supported",
            )
        declared = columns[name]
        if strategy in ("hash", "redact", "mask") and _canonical(declared.column_type) not in ("string", "str", "text"):
            raise _pii_error(
                entity,
                name,
                f".strategy={strategy} can only be applied to string columns "
                f"(declared type={declared.column_type}); "
                "use strategy=nullify or strategy=drop instead",
                code="config_invalid_value",
            )
        if strategy == "nullify" and declared.nullable is False:
            raise _pii_error(
                entity,
                name,
                ".strategy=nullify cannot be applied to a nullable=false column",
                code="config_conflict",
            )
        if strategy == "drop" and name in primary_key:
            raise _pii_error(
                entity,
                name,
                ".strategy=drop cannot be applied to a primary_key column",
                code="config_conflict",
            )
        if name in primary_key and mode in ("merge_scd1", "merge_scd2"):
            raise _pii_error(
                entity,
                name,
                f": PII strategy cannot be applied to a primary_key column with write_mode={mode}: "
                "masking the merge key corrupts the merge predicate",
                code="config_conflict",
            )
        if name in unique and strategy in ("drop", "nullify", "redact", "mask"):
            raise _pii_error(
                entity,
                name,
                f".strategy={strategy} cannot be applied to a unique-key column: the strategy "
                "collapses or removes values, violating uniqueness constraints",
                code="config_conflict",
            )
        if name in unique and strategy == "hash":
            raise _pii_error(
                entity,
                name,
                ".strategy=hash cannot be applied to a unique-key column: uniqueness checks "
                "record raw values in the run report before masking, leaking unmasked PII",
                code="config_conflict",
            )
        # ponytail: no warning for an unkeyed `hash`.
        fmt = entity.sink.accepted.format
        rejected = entity.sink.rejected
        refused = (
            f"format={fmt}"
            if fmt in ("iceberg", "delta")
            else "sink.rejected.format=iceberg"
            if rejected and rejected.format == "iceberg"
            else None
        )
        if strategy == "drop" and refused:
            raise _pii_error(
                entity,
                name,
                f".strategy=drop is not supported with {refused} because the sink enforces the full declared schema",
                code="config_not_supported",
            )
        if strategy == "mask":
            pattern = col.mask_pattern
            if pattern is None:
                raise _pii_error(
                    entity,
                    name,
                    ".strategy=mask requires mask_pattern",
                    code="config_missing_key",
                )
            if not (token_n(pattern, "{last") or token_n(pattern, "{first")):
                raise _pii_error(
                    entity,
                    name,
                    ".mask_pattern must contain at least one token ({firstN} or {lastN})",
                    code="config_invalid_value",
                )


def _unfilled(value: object, field: str, skip: set[str]) -> tuple[str, str | None] | None:
    """The first field under `value` that still holds a `{{VAR}}` after the template pass, and the placeholder."""
    if isinstance(value, SecretStr):  # a secret's text, placeholder included, never reaches an error
        return (field, None) if UNFILLED.search(value.get_secret_value()) else None
    if isinstance(value, str):
        return (field, found[0]) if (found := UNFILLED.search(value)) else None
    dot = "." if field else ""
    items: list[tuple[str, object]] = []
    if isinstance(value, BaseModel):
        fields = type(value).model_fields
        items = [(f"{field}{dot}{info.alias or name}", getattr(value, name)) for name, info in fields.items()]
    elif isinstance(value, dict):
        items = [(f"{field}{dot}{k}", v) for k, v in cast(dict[object, object], value).items()]
    elif isinstance(value, list):
        for i, v in enumerate(cast(list[object], value)):
            name: object = getattr(v, "name", None)
            items.append((f"{field}[name={name}]" if isinstance(name, str) else f"{field}[{i}]", v))
    for sub, item in items:
        if sub not in skip and (found := _unfilled(item, sub, skip)):
            return found
    return None


def _check_placeholders(config: RootConfig) -> None:
    """A `{{VAR}}` left in a field the template pass does not fill would route to its literal text."""
    for entity in [*config.entities, None]:
        found = _unfilled(entity, "", _ENTITY_DATA) if entity else _unfilled(config, "", _ROOT_SKIP)
        if found:
            placeholder = f"unfilled placeholder {found[1]}" if found[1] else "an unfilled placeholder"
            message = f"{found[0]} has {placeholder} ({{{{VAR}}}} is filled only in the fields listed in docs/guides/variables.md)"
            raise (
                _fail(entity, message, code="config_invalid_value")
                if entity
                else FloeConfigError(message, code="config_invalid_value")
            )


def _check_storages(config: RootConfig) -> None:  # noqa: C901 -- older than the limit, see #1679
    storages, catalogs = config.storages, config.catalogs
    names: set[str] = set()
    if storages is not None:
        if not storages.definitions:
            raise FloeConfigError("storages.definitions must not be empty", code="config_invalid_value")
        for d in storages.definitions:
            if d.type not in STORAGE_TYPES:
                raise FloeConfigError(
                    f"storages.definitions name={d.name} type={d.type} is unsupported "
                    f"(allowed: {', '.join(STORAGE_TYPES)})",
                    code="config_invalid_value",
                )
            if d.type == "local" and d.prefix is not None:
                raise FloeConfigError(
                    f"storages.definitions name={d.name} prefix is not supported on local storage; put it in the path",
                    code="config_invalid_value",
                )
            if d.type == "s3":
                require("s3", "boto3", f"storages.definitions name={d.name} type=s3")
            if d.type == "s3" and (d.bucket is None or d.region is None):
                missing = "bucket" if d.bucket is None else "region"
                raise FloeConfigError(
                    f"storages.definitions name={d.name} requires {missing} for type s3",
                    code="config_missing_key",
                )
            if d.type == "adls":
                require("adls", "obstore", f"storages.definitions name={d.name} type=adls")
                for field in ("account", "container"):
                    if getattr(d, field) is None:
                        raise FloeConfigError(
                            f"storages.definitions name={d.name} requires {field} for type adls",
                            code="config_missing_key",
                        )
            if d.type == "gcs":
                require("gcs", "obstore", f"storages.definitions name={d.name} type=gcs")
                if d.bucket is None:
                    raise FloeConfigError(
                        f"storages.definitions name={d.name} requires bucket for type gcs", code="config_missing_key"
                    )
            if d.name in names:
                raise FloeConfigError(
                    f"storages.definitions name={d.name} is duplicated",
                    code="config_duplicate",
                )
            names.add(d.name)
        if storages.default is None:
            raise FloeConfigError("storages.default is required when storages is set", code="config_missing_key")
        if storages.default not in names:
            raise FloeConfigError(
                f"storages.default={storages.default} does not match any definition",
                code="config_unknown_reference",
            )
    if catalogs is None:
        return
    if not catalogs.definitions:
        raise FloeConfigError("catalogs.definitions must not be empty", code="config_invalid_value")
    seen: set[str] = set()
    for c in catalogs.definitions:
        wh = c.warehouse_storage
        if wh is not None:
            if wh not in names:
                raise FloeConfigError(
                    f"catalogs.definitions name={c.name} warehouse_storage references unknown storage {wh}",
                    code="config_unknown_reference",
                )
            kind = _storage_type(config, wh)
            if c.type == "glue" and kind != "s3":
                raise FloeConfigError(
                    f"catalogs.definitions name={c.name} warehouse_storage must "
                    f"reference s3 storage for glue catalog (got {kind})",
                    code="config_conflict",
                )
            if kind not in ("s3", "gcs", "adls"):
                raise FloeConfigError(
                    f"catalogs.definitions name={c.name} warehouse_storage must "
                    f"reference s3, gcs or adls storage for rest catalog (got {kind})",
                    code="config_conflict",
                )
        if c.name in seen:
            raise FloeConfigError(f"catalogs.definitions name={c.name} is duplicated", code="config_duplicate")
        seen.add(c.name)
    if catalogs.default is not None and catalogs.default not in seen:
        raise FloeConfigError(
            f"catalogs.default={catalogs.default} does not match any definition",
            code="config_unknown_reference",
        )


def check_lineage(lineage: LineageConfig, ctx: str) -> None:
    if not lineage.url.strip():
        raise FloeConfigError(f"{ctx}.url must not be empty", code="config_invalid_value")
    if not lineage.namespace.strip():
        raise FloeConfigError(f"{ctx}.namespace must not be empty", code="config_invalid_value")
    if lineage.max_failures == 0:
        raise FloeConfigError(f"{ctx}.max_failures must be at least 1", code="config_invalid_value")


def _check_report_lineage(config: RootConfig) -> None:
    report, lineage = config.report, config.lineage
    name = _storage_ref(config, report.storage, "report.storage", "")
    if _storage_type(config, name) == "local" and report.path.startswith(REMOTE_URIS):
        raise FloeConfigError(f"report.path must be a local path (got {report.path})", code="config_invalid_value")
    # an unknown formatter is rejected at validate time, not when a run starts.
    if report.formatter not in (None, "json", "csv", "text"):
        raise FloeConfigError(f"unsupported report.formatter: {report.formatter}", code="config_invalid_value")
    if lineage is not None:
        check_lineage(lineage, "lineage")


def _check_paths(config: RootConfig) -> None:
    """Each path lies in its storage, by the run's own resolver; the config's directory does not matter here."""
    report = config.report
    resolve_path(config.storages, Path(), report.storage, report.path, "report.storage")
    for e in config.entities:
        sink = e.sink
        for field, storage, path in (
            ("source", e.source.storage, e.source.path),
            ("sink.accepted", sink.accepted.storage, sink.accepted.path),
            *([("sink.rejected", sink.rejected.storage, sink.rejected.path)] if sink.rejected else []),
            *([("sink.archive", e.source.storage, sink.archive.path)] if sink.archive else []),
        ):
            resolve_path(config.storages, Path(), storage, path, f"entity.name={e.name} {field}.storage")


def validate_entities(config: RootConfig) -> None:
    version = config_version(config.version)
    if version < MIN_VERSION:
        raise FloeConfigError(
            f"root.version={config.version} is unsupported "
            f"(minimum supported version: {MIN_VERSION[0]}.{MIN_VERSION[1]})",
            code="config_version",
        )
    if version > FLOE_VERSION:
        raise FloeConfigError(
            f"root.version={config.version} is unsupported (newer than Floe {FLOE_VERSION[0]}.{FLOE_VERSION[1]})",
            code="config_version",
        )
    if not config.entities:
        raise FloeConfigError(
            "entities list is empty (at least one entity is required)",
            code="config_missing_key",
        )
    _check_storages(config)
    _check_report_lineage(config)
    ids: dict[str, int] = {}
    for index, entity in enumerate(config.entities):
        _check_source(entity, config)
        _check_source_partitioning(entity)
        entity = with_partition_columns(entity)
        _check_state(entity)
        _check_sink(entity, config)
        validate_schema(entity, config.version)
        _check_pii(entity)
        for field, value in (("name", entity.name), ("domain", entity.domain)):
            if version >= QUALIFIED_VERSION and value is not None and (not value or any(c in value for c in "./\\")):
                raise _fail(
                    entity,
                    f"entity.{field} must be non-empty without '.', '/' or '\\' when root.version >= \"0.3\"",
                    code="config_invalid_value",
                )
        if entity.id in ids:
            raise FloeConfigError(
                f"entity.name={entity.id} is duplicated in config (entities[{ids[entity.id]}] and entities[{index}])",
                code="config_duplicate",
            )
        ids[entity.id] = index
    # catalog-less Iceberg tables are dropped; checked last so
    # configs rejected earlier keep their message. `_check_iceberg` resolved the catalog.
    for entity in config.entities:
        if entity.sink.accepted.format == "iceberg" and entity.sink.accepted.iceberg is None:
            raise _fail(
                entity,
                "sink.accepted.format=iceberg requires sink.accepted.iceberg with a catalog in 0.8",
                code="config_missing_key",
            )
    _check_paths(config)


def validate_config(config: RootConfig) -> None:
    """Validate the whole config."""
    _check_placeholders(config)
    validate_domains(config)
    validate_entities(config)
