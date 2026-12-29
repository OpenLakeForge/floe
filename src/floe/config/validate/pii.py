"""The rules of an entity's `pii` block."""

from floe.checks.normalize import canonical
from floe.config.types import ColumnConfig, EntityConfig, max_level
from floe.config.validate.common import fail, level_source
from floe.errors import ErrorCode, FloeConfigError
from floe.pii import PiiColumn, token_n


def _pii_error(entity: EntityConfig, name: str, message: str, *, code: ErrorCode) -> FloeConfigError:
    return fail(entity, f"pii.columns[name={name}]{message}", code=code)


def _check_pii_column(entity: EntityConfig, col: PiiColumn, declared: ColumnConfig) -> None:
    name, strategy = col.name, col.strategy
    primary_key = set(entity.schema_.primary_key or [])
    mode = entity.sink.write_mode
    unique = primary_key | {c for key in entity.schema_.unique_keys or [] for c in key}
    if strategy == "tokenize":
        raise _pii_error(
            entity,
            name,
            ".strategy=tokenize is not yet supported",
            code="config_not_supported",
        )
    if strategy in ("hash", "redact", "mask") and canonical(declared.column_type) not in ("string", "str", "text"):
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


def check_pii(entity: EntityConfig) -> None:
    pii = entity.pii
    if pii is None:
        return
    if max_level(entity) == "abort":
        raise fail(
            entity,
            f"pii: masking is not applied when {level_source(entity, ('abort',))} because the raw "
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
            raise fail(
                entity,
                f"pii: schema.mismatch.{field}=reject_file writes the raw unmasked file "
                "to sink.rejected before PII masking can be applied; "
                f"use {field}={fix} instead",
                code="config_conflict",
            )
    columns = {c.name: c for c in schema.columns}
    seen: set[str] = set()
    for col in pii.columns:
        name = col.name
        if name in seen:
            raise fail(entity, f"pii.columns: column name {name} is duplicated", code="config_duplicate")
        seen.add(name)
        if name not in columns:
            raise fail(entity, f"pii.columns: {name} is not a schema column", code="config_unknown_reference")
        _check_pii_column(entity, col, columns[name])
