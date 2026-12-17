"""Entity parsing, ported from `config/parse.rs` (`parse_entity` and the entity-level blocks)."""

import string
from collections.abc import Callable
from typing import TypeVar, cast, get_args

from pydantic import BaseModel

from floe.config.types import (
    ArchiveTarget,
    ColumnConfig,
    DeltaSinkOptions,
    EntityConfig,
    EntityMetadata,
    EntityStateConfig,
    IcebergPartitionField,
    IcebergSinkOptions,
    IncrementalConfig,
    IncrementalMode,
    MergeOptions,
    MergeScd2Options,
    NormalizeColumnsConfig,
    OnChangedFile,
    PiiConfig,
    PolicyConfig,
    PolicySeverity,
    PredicateCheck,
    PredicateCondition,
    PredicateOp,
    SchemaConfig,
    SchemaEvolutionConfig,
    SchemaEvolutionIncompatibleAction,
    SchemaEvolutionMode,
    SchemaMismatchConfig,
    SinkConfig,
    SinkOptions,
    SinkTarget,
    SourceConfig,
    SourceOptions,
    SourcePartitioning,
    WriteMode,
)
from floe.config.yaml import (
    get_array,
    get_string,
    get_value,
    opt_bool,
    opt_string,
    opt_u32,
    opt_u64,
    opt_vec_string,
    opt_vec_vec_string,
    validate_known_keys,
    yaml_array,
    yaml_hash,
)
from floe.errors import NOT_SUPPORTED, FloeConfigError, FloeError
from floe.pii import PiiColumn, Strategy

_T = TypeVar("_T", bound=str)
_R = TypeVar("_R")
_M = TypeVar("_M", bound=BaseModel)
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)
# Trimming strips Unicode White_Space only; `str.strip()` would also strip U+001C to U+001F
WHITE_SPACE = "\t\n\v\f\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"


def _or(value: _R | None, default: _R) -> _R:
    return default if value is None else value


def _pick(value: str, allowed: tuple[_T, ...]) -> _T | None:
    return next((option for option in allowed if option == value), None)


def _norm(value: str) -> str:
    return value.strip(WHITE_SPACE).translate(_ASCII_LOWER)


def _choice(value: str, allowed: tuple[_T, ...], ctx: str) -> _T:
    picked = _pick(_norm(value), allowed)
    if picked is None:
        raise FloeConfigError(
            f"unsupported value at {ctx}: {value} (allowed: {', '.join(allowed)})",
            code="config_invalid_value",
        )
    return picked


def _each(items: list[object], prefix: str, parse: Callable[[object], _R]) -> list[_R]:
    out: list[_R] = []
    for index, item in enumerate(items):
        try:
            out.append(parse(item))
        except FloeError as e:
            raise FloeConfigError(f"{prefix}[{index}]: {e}", code=e.code) from e
    return out


def _metadata(value: object) -> EntityMetadata:
    h = yaml_hash(value, "entity.metadata")
    return EntityMetadata(
        data_product=opt_string(h, "data_product", "entity.metadata"),
        domain=opt_string(h, "domain", "entity.metadata"),
        owner=opt_string(h, "owner", "entity.metadata"),
        description=opt_string(h, "description", "entity.metadata"),
        tags=opt_vec_string(h, "tags", "entity.metadata"),
    )


def _state(value: object) -> EntityStateConfig:
    h = yaml_hash(value, "entity.state")
    validate_known_keys(h, "entity.state", ("path",))
    return EntityStateConfig(path=opt_string(h, "path", "entity.state"))


def _incremental(value: object) -> IncrementalConfig:
    h = yaml_hash(value, "entity.incremental")
    validate_known_keys(h, "entity.incremental", ("on_changed_file",))
    policy = _or(opt_string(h, "on_changed_file", "entity.incremental"), "skip")
    return IncrementalConfig(on_changed_file=_choice(policy, get_args(OnChangedFile), "entity.incremental.on_changed_file"))  # fmt: skip


def _rate(h: dict[object, object], key: str, ctx: str) -> float | None:
    value = h.get(key)
    if value is None:
        return None
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise FloeConfigError(
            f"expected number at {ctx}.{key}", code="config_invalid_value"
        )
    if not 0 <= value <= 1:
        raise FloeConfigError(
            f"expected number between 0 and 1 at {ctx}.{key}",
            code="config_invalid_value",
        )
    return float(value)


def _rule_severity(
    h: dict[object, object], ctx: str, allowed: tuple[str, ...]
) -> dict[str, PolicySeverity] | None:
    """A `rule_severity` map (rule to level) under `ctx`; `None` when absent."""
    if "rule_severity" not in h:
        return None
    ctx = f"{ctx}.rule_severity"
    levels = yaml_hash(h["rule_severity"], ctx)
    validate_known_keys(levels, ctx, allowed)
    out: dict[str, PolicySeverity] = {}
    for rule in levels:
        value = get_string(levels, str(rule), ctx)
        picked = _pick(value, get_args(PolicySeverity))
        if picked is None:
            raise FloeConfigError(
                f"{ctx}.{rule}={value} is unsupported (allowed: warn, reject, abort)",
                code="config_invalid_value",
            )
        out[str(rule)] = picked
    return out


# ponytail: `unique` is one rule for every `unique_keys` entry and the primary key; severity per key
# is not expressible. Upgrade path: an object form of `unique_keys` entries (`{columns, severity}`), additive.
_COLUMN_RULES = ("not_null", "cast_error", "out_of_range", "not_allowed", "pattern_mismatch", "length")  # fmt: skip
_VALUE_KEYS = ("min", "max", "allowed_values", "pattern", "min_length", "max_length")


def _policy(value: object) -> PolicyConfig:
    h = yaml_hash(value, "policy")
    validate_known_keys(
        h,
        "policy",
        (
            "severity",
            "max_rejection_rate",
            "min_rows",
            "min_rows_per_file",
            "rule_severity",
        ),
    )
    severity = get_string(h, "severity", "policy")
    picked = _pick(severity, get_args(PolicySeverity))
    if picked is None:
        raise FloeConfigError(
            f"policy.severity={severity} is unsupported (allowed: warn, reject, abort)",
            code="config_invalid_value",
        )
    rate = _rate(h, "max_rejection_rate", "policy")
    if rate is not None and picked != "reject":
        raise FloeConfigError(
            f"policy.max_rejection_rate requires policy.severity=reject (got {picked})",
            code="config_conflict",
        )
    min_rows = opt_u64(h, "min_rows", "policy")
    min_rows_per_file = opt_u64(h, "min_rows_per_file", "policy")
    for key, threshold in (
        ("min_rows", min_rows),
        ("min_rows_per_file", min_rows_per_file),
    ):
        if threshold == 0:
            raise FloeConfigError(
                f"expected number greater than 0 at policy.{key}",
                code="config_invalid_value",
            )
    rules = _rule_severity(h, "policy", (*_COLUMN_RULES, "unique", "schema_mismatch", "min_rows", "min_rows_per_file"))  # fmt: skip
    if rules and rules.get("min_rows") == "reject":
        raise FloeConfigError(
            "policy.rule_severity.min_rows=reject is unsupported (allowed: warn, abort)",
            code="config_invalid_value",
        )
    return PolicyConfig(
        severity=picked,
        max_rejection_rate=rate,
        min_rows=min_rows,
        min_rows_per_file=min_rows_per_file,
        rule_severity=rules,
    )


def _normalize_columns(value: object) -> NormalizeColumnsConfig:
    ctx = "schema.normalize_columns"
    h = yaml_hash(value, ctx)
    validate_known_keys(h, ctx, ("enabled", "strategy"))
    return NormalizeColumnsConfig(
        enabled=opt_bool(h, "enabled", ctx), strategy=opt_string(h, "strategy", ctx)
    )


def _mismatch(value: object) -> SchemaMismatchConfig:
    h = yaml_hash(value, "schema.mismatch")
    validate_known_keys(h, "schema.mismatch", ("missing_columns", "extra_columns"))
    return SchemaMismatchConfig(
        missing_columns=opt_string(h, "missing_columns", "schema.mismatch"),
        extra_columns=opt_string(h, "extra_columns", "schema.mismatch"),
    )


def _schema_evolution(value: object) -> SchemaEvolutionConfig:
    ctx = "schema.schema_evolution"
    h = yaml_hash(value, ctx)
    validate_known_keys(h, ctx, ("mode", "on_incompatible"))
    mode = opt_string(h, "mode", ctx)
    mode_value: SchemaEvolutionMode = (
        "strict"
        if mode is None
        else _choice(mode, get_args(SchemaEvolutionMode), f"{ctx}.mode")
    )
    action = opt_string(h, "on_incompatible", ctx)
    return SchemaEvolutionConfig(
        mode=mode_value,
        on_incompatible="fail"
        if action is None
        else _choice(
            action,
            get_args(SchemaEvolutionIncompatibleAction),
            f"{ctx}.on_incompatible",
        ),
    )


def _column(value: object) -> ColumnConfig:
    ctx = "schema.columns"
    h = yaml_hash(value, ctx)
    for key in ("width", "trim"):
        if key in h:
            raise FloeConfigError(
                f"{ctx}.{key} {NOT_SUPPORTED}", code="config_not_supported"
            )
    if "unique" in h:
        raise FloeConfigError(
            f"{ctx}.unique {NOT_SUPPORTED}; use schema.unique_keys",
            code="config_not_supported",
        )
    validate_known_keys(h, ctx, ("name", "source", "type", "nullable", "rule_severity", *_VALUE_KEYS))  # fmt: skip
    return ColumnConfig(
        name=get_string(h, "name", ctx),
        source=opt_string(h, "source", ctx),
        column_type=get_string(h, "type", ctx),
        nullable=opt_bool(h, "nullable", ctx),
        rule_severity=_rule_severity(h, ctx, _COLUMN_RULES),
        min=_bound(h, "min", ctx),
        max=_bound(h, "max", ctx),
        allowed_values=_allowed_values(h, ctx),
        pattern=opt_string(h, "pattern", ctx),
        min_length=opt_u64(h, "min_length", ctx),
        max_length=opt_u64(h, "max_length", ctx),
    )


def _bound(h: dict[object, object], key: str, ctx: str) -> int | float | str | None:
    value = h.get(key)
    if value is None or (isinstance(value, int | float | str) and not isinstance(value, bool)):  # fmt: skip
        return value
    raise FloeConfigError(f"expected number or string at {ctx}.{key}", code="config_invalid_value")  # fmt: skip


def _allowed_values(h: dict[object, object], ctx: str) -> list[int] | list[str] | None:
    value = h.get("allowed_values")
    if value is None:
        return None
    items = cast("list[object]", value) if isinstance(value, list) else []
    kinds = {type(v) for v in items}
    if kinds == {str} or kinds == {int}:
        return cast("list[int] | list[str]", items)
    raise FloeConfigError(
        f"expected non-empty array of all strings or all integers at {ctx}.allowed_values",
        code="config_invalid_value",
    )


_CONDITION_KEYS = ("left", "op", "right", "value")


def _condition(h: dict[object, object], ctx: str, where: str) -> PredicateCondition:
    """`left, op, right | value`: shape errors name the index (`ctx`), value errors the check name (`where`)."""
    op = get_string(h, "op", ctx)
    picked = _pick(op, get_args(PredicateOp))
    if picked is None:
        raise FloeConfigError(
            f"{where}.op={op} is unsupported (allowed: {', '.join(get_args(PredicateOp))})",
            code="config_invalid_value",
        )
    value = h.get("value")
    if isinstance(value, bool) or not isinstance(value, (int, float, str, type(None))):
        raise FloeConfigError(
            f"expected number or string at {ctx}.value", code="config_invalid_value"
        )
    left, right = get_string(h, "left", ctx), opt_string(h, "right", ctx)
    return PredicateCondition(left=left, op=picked, right=right, value=value)


def _check(value: object, index: int) -> PredicateCheck:
    # not `_each`: its `schema.checks[0]: ` prefix would repeat the context the messages already name
    ctx = f"schema.checks[{index}]"
    h = yaml_hash(value, ctx)
    validate_known_keys(h, ctx, ("name", *_CONDITION_KEYS, "when", "severity"))
    name = get_string(h, "name", ctx)
    where = f"schema.checks[name={name}]"
    condition, when = _condition(h, ctx, where).model_dump(), None
    if h.get("when") is not None:
        w = yaml_hash(h["when"], f"{ctx}.when")
        validate_known_keys(w, f"{ctx}.when", _CONDITION_KEYS)
        when = _condition(w, f"{ctx}.when", f"{where}.when")
    severity = opt_string(h, "severity", ctx)
    level = None if severity is None else _pick(severity, get_args(PolicySeverity))
    if severity is not None and level is None:
        raise FloeConfigError(
            f"{where}.severity={severity} is unsupported (allowed: warn, reject, abort)",
            code="config_invalid_value",
        )
    return PredicateCheck(name=name, when=when, severity=level, **condition)


def _schema(value: object) -> SchemaConfig:
    h = yaml_hash(value, "schema")
    validate_known_keys(
        h,
        "schema",
        (
            "normalize_columns",
            "mismatch",
            "schema_evolution",
            "primary_key",
            "unique_keys",
            "columns",
            "checks",
        ),
    )
    normalize = (
        _normalize_columns(h["normalize_columns"]) if "normalize_columns" in h else None
    )
    mismatch = _mismatch(h["mismatch"]) if "mismatch" in h else None
    evolution = (
        _schema_evolution(h["schema_evolution"]) if "schema_evolution" in h else None
    )
    primary_key = opt_vec_string(h, "primary_key", "schema")
    unique_keys = opt_vec_vec_string(h, "unique_keys", "schema")
    columns = _each(get_array(h, "columns", "schema"), "schema.columns", _column)
    checks = None if h.get("checks") is None else get_array(h, "checks", "schema")
    return SchemaConfig(
        normalize_columns=normalize,
        mismatch=mismatch,
        schema_evolution=evolution,
        primary_key=primary_key,
        unique_keys=unique_keys,
        columns=columns,
        checks=None if checks is None else [_check(v, i) for i, v in enumerate(checks)],
    )


def _pii_column(value: object) -> PiiColumn:
    ctx = "pii.columns"
    h = yaml_hash(value, ctx)
    validate_known_keys(
        h, ctx, ("name", "strategy", "mask_pattern", "redact_value", "key")
    )
    name = get_string(h, "name", ctx)
    key = _norm(get_string(h, "strategy", ctx))
    strategy = _pick(key, get_args(Strategy))
    if strategy is None:
        raise FloeConfigError(
            f"pii.columns[name={name}].strategy={key} is unsupported "
            "(allowed: hash, drop, nullify, redact, mask)",
            code="config_invalid_value",
        )
    return PiiColumn(
        name=name,
        strategy=strategy,
        mask_pattern=opt_string(h, "mask_pattern", ctx),
        redact_value=opt_string(h, "redact_value", ctx),
        key=opt_string(h, "key", ctx),
    )


def _pii(value: object) -> PiiConfig:
    h = yaml_hash(value, "pii")
    validate_known_keys(h, "pii", ("columns",))
    return PiiConfig(
        columns=_each(get_array(h, "columns", "pii"), "pii.columns", _pii_column)
    )


def _source_options(value: object, defaults: SourceOptions) -> SourceOptions:
    ctx = "source.options"
    h = yaml_hash(value, ctx)
    validate_known_keys(h, ctx, tuple(SourceOptions.model_fields))
    readers: dict[str, Callable[[dict[object, object], str, str], object]] = {
        **dict.fromkeys(("header", "recursive"), opt_bool),
        **dict.fromkeys(("header_row", "data_row"), opt_u64),
        "null_values": opt_vec_string,
    }
    read = {
        k: readers.get(k, opt_string)(h, k, ctx) for k in SourceOptions.model_fields
    }
    # a null or absent key keeps the format default
    return defaults.model_copy(update={k: v for k, v in read.items() if v is not None})


def _storage(h: dict[object, object], ctx: str) -> str | None:
    storage = opt_string(h, "storage", ctx)
    filesystem = opt_string(h, "filesystem", ctx)
    if storage is not None and filesystem is not None:
        raise FloeConfigError(
            f"{ctx}.storage and {ctx}.filesystem are mutually exclusive",
            code="config_conflict",
        )
    return _or(storage, filesystem)


def _partitioning(value: object) -> SourcePartitioning:
    ctx = "source.partitioning"
    h = yaml_hash(value, ctx)
    validate_known_keys(h, ctx, tuple(SourcePartitioning.model_fields))
    return SourcePartitioning(
        pattern=get_string(h, "pattern", ctx),
        date_column=get_string(h, "date_column", ctx),
        batch_column=opt_string(h, "batch_column", ctx),
        lookback_days=_or(opt_u32(h, "lookback_days", ctx), 1),
    )


def _source(value: object, ref: str | None, resource: str | None) -> SourceConfig:
    h = yaml_hash(value, "source")
    validate_known_keys(
        h,
        "source",
        (
            "format",
            "path",
            "storage",
            "filesystem",
            "options",
            "cast_mode",
            "partitioning",
        ),
    )
    fmt = get_string(h, "format", "source")
    defaults = SourceOptions(separator="\t") if fmt == "tsv" else SourceOptions()
    options = _source_options(h["options"], defaults) if "options" in h else defaults
    return SourceConfig(
        format=fmt,
        storage=_storage(h, "source"),
        path=get_string(h, "path", "source"),
        options=options,
        cast_mode=_or(opt_string(h, "cast_mode", "source"), "strict"),
        source_ref=ref,
        resource=resource,
        partitioning=_partitioning(h["partitioning"]) if "partitioning" in h else None,
    )


def _sink_options(value: object, ctx: str) -> SinkOptions:
    h = yaml_hash(value, ctx)
    validate_known_keys(h, ctx, tuple(SinkOptions.model_fields))
    return SinkOptions(
        compression=opt_string(h, "compression", ctx),
        row_group_size=opt_u64(h, "row_group_size", ctx),
        max_size_per_file=opt_u64(h, "max_size_per_file", ctx),
    )


def _strings_only(
    model: type[_M], parent: dict[object, object], key: str, ctx: str
) -> _M | None:
    if key not in parent:
        return None
    ctx = f"{ctx}.{key}"
    h = yaml_hash(parent[key], ctx)
    validate_known_keys(h, ctx, tuple(model.model_fields))
    return model(**{key: opt_string(h, key, ctx) for key in model.model_fields})


def _delta(parent: dict[object, object], ctx: str) -> DeltaSinkOptions | None:
    if "delta" not in parent:
        return None
    ctx = f"{ctx}.delta"
    h = yaml_hash(parent["delta"], ctx)
    validate_known_keys(h, ctx, ("catalog", "schema", "table"))
    return DeltaSinkOptions(
        catalog=opt_string(h, "catalog", ctx),
        schema=opt_string(h, "schema", ctx),  # pyright: ignore[reportCallIssue] -- the field is `schema_`, set by its alias
        table=opt_string(h, "table", ctx),
    )


def _merge(value: object, ctx: str) -> MergeOptions:
    h = yaml_hash(value, ctx)
    validate_known_keys(h, ctx, tuple(MergeOptions.model_fields))
    return MergeOptions(
        ignore_columns=opt_vec_string(h, "ignore_columns", ctx),
        compare_columns=opt_vec_string(h, "compare_columns", ctx),
        scd2=_strings_only(MergeScd2Options, h, "scd2", ctx),
    )


def _partition_spec(
    parent: dict[object, object], ctx: str
) -> list[IcebergPartitionField] | None:
    if "partition_spec" not in parent:
        return None
    ctx = f"{ctx}.partition_spec"
    out: list[IcebergPartitionField] = []
    for index, item in enumerate(yaml_array(parent["partition_spec"], ctx)):
        item_ctx = f"{ctx}[{index}]"
        h = yaml_hash(item, item_ctx)
        validate_known_keys(h, item_ctx, ("column", "transform", "num_buckets"))
        out.append(
            IcebergPartitionField(
                column=get_string(h, "column", item_ctx),
                transform=_or(opt_string(h, "transform", item_ctx), "identity"),
                num_buckets=opt_u32(h, "num_buckets", item_ctx),
            )
        )
    return out


def _sink_target(
    value: object, ctx: str, allow_options: bool, write_mode: WriteMode
) -> SinkTarget:
    h = yaml_hash(value, ctx)
    allowed = ("format", "path", "storage", "filesystem", "iceberg")
    if allow_options:
        allowed += ("options", "merge", "delta", "duckdb")
        allowed += ("partition_by", "partition_spec")
    validate_known_keys(h, ctx, allowed)
    storage = _storage(h, ctx)
    options = _sink_options(h["options"], f"{ctx}.options") if "options" in h else None
    merge = _merge(h["merge"], f"{ctx}.merge") if "merge" in h else None
    partition_by = opt_vec_string(h, "partition_by", ctx)
    iceberg = _strings_only(IcebergSinkOptions, h, "iceberg", ctx)
    fmt = get_string(h, "format", ctx)
    if "duckdb" in h and fmt != "duckdb":
        raise FloeConfigError(
            f'{ctx}.duckdb is only valid when format is "duckdb" (found format={fmt!r})',
            code="config_conflict",
        )
    spec = _partition_spec(h, ctx)
    return SinkTarget(
        format=fmt,
        # a MotherDuck sink has no path; validation rejects duckdb
        path=opt_string(h, "path", ctx) or ""
        if fmt == "duckdb"
        else get_string(h, "path", ctx),
        storage=storage,
        options=options,
        merge=merge,
        iceberg=iceberg,
        delta=_delta(h, ctx),
        duckdb=h.get("duckdb"),
        partition_by=partition_by,
        partition_spec=spec,
        write_mode=write_mode,
    )


def _archive(value: object) -> ArchiveTarget:
    h = yaml_hash(value, "sink.archive")
    validate_known_keys(h, "sink.archive", ("path", "storage"))
    return ArchiveTarget(
        path=_or(opt_string(h, "path", "sink.archive"), "archive"),
        storage=opt_string(h, "storage", "sink.archive"),
    )


def _sink(value: object) -> SinkConfig:
    h = yaml_hash(value, "sink")
    validate_known_keys(h, "sink", ("write_mode", "accepted", "rejected", "archive"))
    mode = _or(opt_string(h, "write_mode", "sink"), "overwrite")
    write_mode = _choice(mode, get_args(WriteMode), "sink.write_mode")
    rejected = (
        _sink_target(h["rejected"], "sink.rejected", False, write_mode)
        if "rejected" in h
        else None
    )
    archive = _archive(h["archive"]) if "archive" in h else None
    accepted = _sink_target(
        get_value(h, "accepted", "sink"), "sink.accepted", True, write_mode
    )
    return SinkConfig(
        write_mode=write_mode, accepted=accepted, rejected=rejected, archive=archive
    )


def parse_entity(
    value: object, source_ref: str | None = None, resource: str | None = None
) -> EntityConfig:
    h = yaml_hash(value, "entity")
    validate_known_keys(
        h,
        "entity",
        (
            "name",
            "metadata",
            "domain",
            "runner",
            "incremental_mode",
            "incremental",
            "state",
            "source",
            "sink",
            "policy",
            "schema",
            "pii",
        ),
    )
    name = get_string(h, "name", "entity")
    metadata = _metadata(h["metadata"]) if "metadata" in h else None
    domain = opt_string(h, "domain", "entity")
    mode = opt_string(h, "incremental_mode", "entity")
    if mode is not None and _norm(mode) == "row":
        raise FloeConfigError(
            f"incremental_mode=row {NOT_SUPPORTED}", code="config_not_supported"
        )
    incremental_mode: IncrementalMode = (
        "none"
        if mode is None
        else _choice(mode, get_args(IncrementalMode), "entity.incremental_mode")
    )
    incremental = (
        _incremental(h["incremental"]) if "incremental" in h else IncrementalConfig()
    )
    state = _state(h["state"]) if "state" in h else None
    source = _source(get_value(h, "source", "entity"), source_ref, resource)
    sink = _sink(get_value(h, "sink", "entity"))
    policy = _policy(get_value(h, "policy", "entity"))
    schema = _schema(get_value(h, "schema", "entity"))
    pii = _pii(h["pii"]) if "pii" in h else None
    return EntityConfig(
        name=name,
        id=name,
        metadata=metadata,
        domain=domain,
        runner=opt_string(h, "runner", "entity"),
        incremental_mode=incremental_mode,
        incremental=incremental,
        state=state,
        source=source,
        sink=sink,
        policy=policy,
        schema=schema,
        pii=pii,
    )
