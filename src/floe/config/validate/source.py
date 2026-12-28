"""The rules of an entity's source, its partitioning and its state."""

import re

from floe.checks.normalize import canonical, normalize_name, output_names, written_strategy
from floe.config.project import RootConfig
from floe.config.types import EntityConfig
from floe.config.validate.common import fail, storage_ref
from floe.extras import require

CAST_MODES = ("strict", "coerce")
SOURCE_FORMATS = ("csv", "tsv", "parquet", "json", "orc", "avro", "xlsx", "xml")
PARTITION_TOKENS = ("yyyy", "MM", "dd", "HH", "batch")
PARTITION_TOKEN = re.compile(r"\{([^{}]*)\}")


def _check_json(entity: EntityConfig) -> None:
    mode = entity.source.options.json_mode or "array"
    if mode not in ("array", "ndjson"):
        raise fail(
            entity,
            f"source.options.json_mode={mode} is unsupported (allowed: array, ndjson)",
            code="config_invalid_value",
        )


def _check_xlsx(entity: EntityConfig) -> None:
    require("xlsx", "fastexcel", f"entity.name={entity.name} source.format=xlsx")
    options = entity.source.options
    sheet, header_row = options.sheet, options.header_row
    if sheet is not None and not sheet.strip():
        raise fail(entity, "source.options.sheet must not be empty", code="config_invalid_value")
    header_row = 1 if header_row is None else header_row
    if header_row == 0:
        raise fail(entity, "source.options.header_row must be greater than 0", code="config_invalid_value")
    data_row = header_row + 1 if options.data_row is None else options.data_row
    if data_row <= header_row:
        raise fail(
            entity,
            "source.options.data_row must be greater than source.options.header_row",
            code="config_invalid_value",
        )


def _check_xml(entity: EntityConfig) -> None:
    options = entity.source.options
    if not (options.row_tag or "").strip():
        raise fail(entity, "source.options.row_tag is required for xml input", code="config_missing_key")
    for field in ("namespace", "value_tag"):
        value = getattr(options, field)
        if value is not None and not value.strip():
            raise fail(entity, f"source.options.{field} must not be empty", code="config_invalid_value")


def _check_csv(entity: EntityConfig) -> None:
    """Rejected at validate time, not when the reader opens the file."""
    options = entity.source.options
    separator, encoding = options.separator or "", options.encoding or "utf8"
    if len(separator.encode()) != 1:
        raise fail(entity, f"separator must be a single byte, got {separator!r}", code="config_invalid_value")
    if canonical(encoding) not in ("utf8", "lossyutf8"):
        raise fail(entity, f"unsupported encoding: {encoding}", code="config_invalid_value")


def check_source(entity: EntityConfig, config: RootConfig) -> None:
    source = entity.source
    if source.format == "fixed":  # fixed-width is dropped
        raise fail(entity, f"source.format={source.format} is not supported in 0.8", code="config_not_supported")
    if source.format not in SOURCE_FORMATS:
        raise fail(entity, f"source.format={source.format} is unsupported", code="config_invalid_value")
    if source.cast_mode not in CAST_MODES:
        raise fail(
            entity,
            f"source.cast_mode={source.cast_mode} is unsupported (allowed: {', '.join(CAST_MODES)})",
            code="config_invalid_value",
        )
    who = f"entity.name={entity.name} "
    storage_ref(config, source.storage, "source.storage", who)
    if source.format == "json":
        _check_json(entity)
    elif source.format == "xlsx":
        _check_xlsx(entity)
    elif source.format == "xml":
        _check_xml(entity)
    elif source.format in ("csv", "tsv"):
        _check_csv(entity)


def check_source_partitioning(entity: EntityConfig) -> None:
    p = entity.source.partitioning
    if p is None:
        return
    where, pattern = "source.partitioning", f"source.partitioning.pattern={p.pattern}"
    tokens = PARTITION_TOKEN.findall(p.pattern)
    if unknown := [t for t in tokens if t not in PARTITION_TOKENS]:
        allowed = ", ".join(f"{{{t}}}" for t in PARTITION_TOKENS)
        raise fail(
            entity, f"{pattern} has unknown token {{{unknown[0]}}} (allowed: {allowed})", code="config_invalid_value"
        )
    if set("{}") & set(PARTITION_TOKEN.sub("", p.pattern)):
        raise fail(entity, f"{pattern} has an unmatched brace", code="config_invalid_value")
    if repeated := [t for t in PARTITION_TOKENS if tokens.count(t) > 1]:
        raise fail(entity, f"{pattern} repeats token {{{repeated[0]}}}", code="config_duplicate")
    if not {"yyyy", "MM", "dd"} <= set(tokens):
        raise fail(entity, f"{pattern} must contain {{yyyy}}, {{MM}} and {{dd}}", code="config_invalid_value")
    # also the names after normalize_columns (the input names and the output names)
    columns, strategy = entity.schema_.columns, written_strategy(entity.schema_)
    names = {c.name for c in columns} | set(output_names(columns, strategy))
    inputs = {normalize_name(c.source or c.name, strategy) for c in columns}
    for field, name in (("date_column", p.date_column), ("batch_column", p.batch_column)):
        if name is None:
            continue
        if not name.strip():
            raise fail(entity, f"{where}.{field} must not be empty", code="config_invalid_value")
        if name in names or normalize_name(name, strategy) in inputs:
            raise fail(entity, f"{where}.{field}={name} is already a column in schema.columns", code="config_conflict")
    if p.batch_column is not None and "batch" not in tokens:
        raise fail(entity, f"{where}.batch_column requires {{batch}} in {where}.pattern", code="config_conflict")
    if p.batch_column == p.date_column:
        raise fail(
            entity,
            f"{where}.batch_column={p.batch_column} must differ from {where}.date_column",
            code="config_conflict",
        )


def check_state(entity: EntityConfig) -> None:
    state, archive = entity.state, entity.sink.archive
    if state and state.path is not None and not state.path.strip():
        raise fail(entity, "entity.state.path must not be empty", code="config_invalid_value")
    mode = entity.incremental_mode
    if mode == "archive" and archive is None:
        raise fail(entity, "incremental_mode=archive requires sink.archive", code="config_missing_key")
    # ponytail: no deprecation warning for `sink.archive` without a mode.
    if archive is not None and mode == "file":
        raise fail(
            entity,
            f"sink.archive conflicts with incremental_mode={mode}; use incremental_mode=archive or remove sink.archive",
            code="config_conflict",
        )
    check_on_changed_file(entity)


def check_on_changed_file(entity: EntityConfig) -> None:
    """Also run on a manifest, which skips validation."""
    # Floe never deletes the old rows, so only an operator who removed them may re-queue an append (`floe state forget`)
    if entity.incremental.on_changed_file == "reprocess" and entity.sink.write_mode == "append":
        raise fail(
            entity,
            "incremental.on_changed_file=reprocess conflicts with sink.write_mode=append: "
            "the old rows would stay; remove them and run `floe state forget` instead",
            code="config_conflict",
        )
