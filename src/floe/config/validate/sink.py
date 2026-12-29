"""The rules of an entity's sinks: write modes, merges, partitions and catalogs."""

from floe.checks.normalize import output_names, written_strategy
from floe.config.project import RootConfig
from floe.config.types import NO_ICEBERG, EntityConfig, WriteMode, catalog_ident, max_level
from floe.config.validate.common import fail, level_source, storage_ref, storage_type
from floe.errors import NOT_SUPPORTED
from floe.extras import require

SINK_FORMATS = ("parquet", "iceberg", "delta")
PARQUET_COMPRESSIONS = ("snappy", "gzip", "zstd", "uncompressed")
PARTITION_TRANSFORMS = ("identity", "year", "month", "day", "hour", "bucket")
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


def _merge_list(entity: EntityConfig, field: str, values: list[str]) -> None:
    names = {c.name for c in entity.schema_.columns}
    primary_key = {c.strip() for c in entity.schema_.primary_key or []}
    where = f"sink.accepted.merge.{field}"
    seen: set[str] = set()
    for index, raw in enumerate(values):
        value = raw.strip()
        if not value:
            raise fail(entity, f"{where}[{index}] must not be empty", code="config_invalid_value")
        if value not in names:
            raise fail(
                entity,
                f"{where}[{index}]={value} references unknown schema column",
                code="config_unknown_reference",
            )
        if value in seen:
            raise fail(entity, f"{where} has duplicate column {value}", code="config_duplicate")
        seen.add(value)
    for index, raw in enumerate(values):
        if raw.strip() in primary_key:
            raise fail(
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
        raise fail(entity, "sink.accepted.merge requires sink.accepted.format=iceberg", code="config_conflict")
    if mode not in ("merge_scd1", "merge_scd2"):
        raise fail(
            entity,
            "sink.accepted.merge is only supported with sink.write_mode=merge_scd1 or merge_scd2",
            code="config_conflict",
        )
    if mode == "merge_scd1" and merge.compare_columns is not None:
        raise fail(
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
        raise fail(
            entity,
            "sink.accepted.merge.scd2 is only supported with sink.write_mode=merge_scd2",
            code="config_conflict",
        )
    # as written: an unsupported strategy is validate_schema's error
    names = set(output_names(entity.schema_.columns, written_strategy(entity.schema_)))
    resolved = {
        field: (default if (v := getattr(merge.scd2, field)) is None else v).strip()
        for field, default in SCD2_DEFAULTS.items()
    }
    for field, value in resolved.items():
        if not value:
            raise fail(entity, f"sink.accepted.merge.scd2.{field} must not be empty", code="config_invalid_value")
        if value in names:
            raise fail(
                entity,
                f"sink.accepted.merge.scd2.{field}={value} collides with schema column name",
                code="config_conflict",
            )
    if len(set(resolved.values())) != len(resolved):
        raise fail(entity, "sink.accepted.merge.scd2 column names must be unique", code="config_duplicate")


def _check_write_mode(entity: EntityConfig) -> None:
    mode, fmt = entity.sink.write_mode, entity.sink.accepted.format
    if mode not in SINK_WRITE_MODES[fmt]:
        raise fail(
            entity,
            f"sink.write_mode={mode} is not supported by sink.accepted.format={fmt}",
            code="config_not_supported",
        )
    if mode in ("merge_scd1", "merge_scd2"):
        require("merge", "duckdb", f"entity.name={entity.name} sink.write_mode={mode}")
        primary_key = entity.schema_.primary_key
        if primary_key is None:
            raise fail(entity, f"sink.write_mode={mode} requires schema.primary_key", code="config_missing_key")
        if not primary_key:
            raise fail(
                entity,
                f"sink.write_mode={mode} requires non-empty schema.primary_key",
                code="config_missing_key",
            )
    _check_merge(entity)


def _check_partition_by(entity: EntityConfig) -> None:
    accepted = entity.sink.accepted
    if accepted.partition_by is not None and accepted.format == "delta":
        names = {c.name for c in entity.schema_.columns}
        for index, column in enumerate(accepted.partition_by):
            if column not in names:
                raise fail(
                    entity,
                    f"sink.accepted.partition_by[{index}]={column} references unknown schema column",
                    code="config_unknown_reference",
                )
            if accepted.partition_by.count(column) > 1:
                raise fail(entity, f"sink.accepted.partition_by has duplicate column {column}", code="config_duplicate")
    elif accepted.partition_by is not None:
        raise fail(
            entity,
            "sink.accepted.partition_by is not supported in 0.8; "
            "use sink.accepted.partition_spec with sink.accepted.format=iceberg",
            code="config_not_supported",
        )


def _check_partition_spec(entity: EntityConfig) -> None:
    accepted = entity.sink.accepted
    spec = accepted.partition_spec
    if spec is None:
        return
    where = "sink.accepted.partition_spec"
    if accepted.format != "iceberg":
        raise fail(
            entity,
            f"{where} is only supported for sink.accepted.format=iceberg",
            code="config_conflict",
        )
    if not spec:
        raise fail(entity, f"{where} must not be empty", code="config_invalid_value")
    names = {c.name for c in entity.schema_.columns}
    seen: set[tuple[str, str]] = set()
    for index, field in enumerate(spec):
        column = field.column.strip()
        if not column:
            raise fail(entity, f"{where}[{index}].column must not be empty", code="config_invalid_value")
        if column not in names:
            raise fail(
                entity,
                f"{where}[{index}].column={column} references unknown schema column",
                code="config_unknown_reference",
            )
        transform = field.transform.strip().lower()
        if transform not in PARTITION_TRANSFORMS:
            raise fail(
                entity,
                f"{where}[{index}].transform={field.transform} is unsupported "
                f"(allowed: {', '.join(PARTITION_TRANSFORMS)})",
                code="config_invalid_value",
            )
        if transform == "bucket" and field.num_buckets is None:
            raise fail(
                entity,
                f"{where}[{index}].num_buckets is required for transform=bucket",
                code="config_missing_key",
            )
        if transform != "bucket" and field.num_buckets is not None:
            raise fail(
                entity,
                f"{where}[{index}].num_buckets is only supported with transform=bucket",
                code="config_conflict",
            )
        if field.num_buckets == 0:
            raise fail(entity, f"{where}[{index}].num_buckets must be greater than 0", code="config_invalid_value")
        if (column, transform) in seen:
            raise fail(entity, f"{where} has duplicate entry ({column}, {transform})", code="config_duplicate")
        seen.add((column, transform))


def _check_partitioning(entity: EntityConfig) -> None:
    accepted = entity.sink.accepted
    if accepted.partition_by is not None and accepted.partition_spec is not None:
        raise fail(
            entity,
            "sink.accepted.partition_by and sink.accepted.partition_spec are mutually exclusive",
            code="config_conflict",
        )
    _check_partition_by(entity)
    _check_partition_spec(entity)


def _check_iceberg(entity: EntityConfig, config: RootConfig, storage: str, kind: str = "accepted") -> None:
    """The catalog binding of `sink.<kind>`; a rejected Iceberg sink needs one even without an `iceberg` block."""
    target = getattr(entity.sink, kind)
    iceberg = target.iceberg
    if iceberg is None and kind == "rejected" and target.format == "iceberg":
        iceberg = NO_ICEBERG
    if iceberg is None:
        return
    if target.format != "iceberg":
        raise fail(
            entity,
            f"sink.{kind}.iceberg is only supported for sink.{kind}.format=iceberg",
            code="config_conflict",
        )
    require("iceberg", "pyiceberg", f"entity.name={entity.name} sink.{kind}.format=iceberg")
    catalogs = config.catalogs
    name = iceberg.catalog if iceberg.catalog is not None else catalogs and catalogs.default
    if name is None:
        raise fail(
            entity,
            f"sink.{kind}.iceberg.catalog is required (or set catalogs.default)",
            code="config_missing_key",
        )
    definitions = catalogs.definitions if catalogs else []
    definition = next((c for c in definitions if c.name == name), None)
    if definition is None:
        raise fail(
            entity,
            f"sink.{kind}.iceberg.catalog references unknown catalog {name}",
            code="config_unknown_reference",
        )
    if definition.type == "unity":
        raise fail(
            entity,
            f"sink.{kind}.iceberg.catalog={name} is a unity catalog, which only sink.accepted.format=delta supports",
            code="config_conflict",
        )
    if (
        definition.type == "glue"
        and "{domain}" in (definition.database or "")
        and not (iceberg.namespace or entity.domain)
    ):
        raise fail(
            entity,
            f"sink.{kind}.iceberg.namespace or domain is required for catalog {name} database containing {{domain}}",
            code="config_missing_key",
        )
    # the registry checked `warehouse_storage`
    if kind == "accepted" and definition.type == "glue" and entity.sink.write_mode.startswith("merge"):
        # ponytail: merges run through DuckDB, attached to REST catalogs only; attach Glue when a merge needs it
        raise fail(
            entity,
            f"sink.write_mode={entity.sink.write_mode} requires a rest catalog (glue supports overwrite and append)",
            code="config_not_supported",
        )
    if definition.warehouse_storage is None:
        type_ = storage_type(config, storage)
        if type_ not in ("s3", "gcs", "adls"):
            raise fail(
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
        raise fail(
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
            raise fail(entity, "sink.rejected.iceberg must not write to the accepted table", code="config_conflict")


def _check_delta(entity: EntityConfig, config: RootConfig, storage: str) -> None:
    """The Unity binding of `sink.accepted.delta`; registering the table is done by `floe.delta.unity`."""
    accepted = entity.sink.accepted
    delta = accepted.delta
    if delta is None:
        return
    if accepted.format != "delta":
        raise fail(
            entity, "sink.accepted.delta is only supported for sink.accepted.format=delta", code="config_conflict"
        )
    name = delta.catalog or (config.catalogs and config.catalogs.default)
    if name is None:
        raise fail(
            entity, "sink.accepted.delta.catalog is required when no catalogs.default is set", code="config_missing_key"
        )
    for key, value in (("schema", delta.schema_), ("table", delta.table)):
        if value is None:
            raise fail(entity, f"sink.accepted.delta.{key} is required", code="config_missing_key")
    definitions = config.catalogs.definitions if config.catalogs else []
    definition = next((c for c in definitions if c.name == name), None)
    if definition is None:
        raise fail(
            entity, f"sink.accepted.delta.catalog references unknown catalog {name}", code="config_unknown_reference"
        )
    if definition.type != "unity":
        raise fail(
            entity,
            f"sink.accepted.delta.catalog={name} must be a unity catalog (got {definition.type})",
            code="config_conflict",
        )
    if storage_type(config, storage) != "s3":  # adls and gcs were refused above
        raise fail(
            entity,
            f"sink.accepted.delta requires s3 storage (got {storage_type(config, storage)})",
            code="config_not_supported",
        )


def _check_accepted_options(entity: EntityConfig) -> None:
    accepted = entity.sink.accepted
    options = accepted.options
    if options is not None and accepted.format == "parquet":
        if options.compression not in (None, *PARQUET_COMPRESSIONS):
            raise fail(
                entity,
                f"sink.accepted.options.compression={options.compression} is unsupported "
                f"(allowed: {', '.join(PARQUET_COMPRESSIONS)})",
                code="config_invalid_value",
            )
        for field in ("row_group_size", "max_size_per_file"):
            if getattr(options, field) == 0:
                raise fail(
                    entity,
                    f"sink.accepted.options.{field} must be greater than 0",
                    code="config_invalid_value",
                )


def _check_rejected(entity: EntityConfig) -> None:
    sink = entity.sink
    # abort writes the failing file to sink.rejected too
    if max_level(entity) in ("reject", "abort") and sink.rejected is None:
        raise fail(
            entity,
            f"sink.rejected is required when {level_source(entity, ('reject', 'abort'))}",
            code="config_missing_key",
        )
    if sink.rejected is not None and sink.rejected.format not in ("csv", "parquet", "iceberg"):
        raise fail(
            entity,
            f"sink.rejected.format={sink.rejected.format} is unsupported",
            code="config_invalid_value",
        )
    if sink.rejected is not None:  # the rejected output appends its own __floe_* columns
        columns, strategy = entity.schema_.columns, written_strategy(entity.schema_)
        for index, (column, out) in enumerate(zip(columns, output_names(columns, strategy), strict=True)):
            if out.startswith("__floe_"):  # the output name, after normalize_columns
                shown = column.name if out == column.name else f"{column.name} normalizes to {out}, which"
                raise fail(
                    entity,
                    f"schema.columns[{index}].name={shown} is reserved (names starting with __floe_ are reserved when sink.rejected is set)",
                    code="config_invalid_value",
                )


def _check_sink_storages(entity: EntityConfig, config: RootConfig) -> None:
    """The storages of both outputs, and what binds each to a catalog."""
    sink, accepted = entity.sink, entity.sink.accepted
    who = f"entity.name={entity.name} "
    accepted_storage = storage_ref(config, accepted.storage, "sink.accepted.storage", who)
    _check_iceberg(entity, config, accepted_storage)
    if sink.rejected is not None:
        _check_iceberg(
            entity, config, storage_ref(config, sink.rejected.storage, "sink.rejected.storage", who), "rejected"
        )
    if accepted.format == "delta" and storage_type(config, accepted_storage) in (
        "adls",
        "gcs",
    ):
        raise fail(
            entity,
            f"sink.accepted.format=delta is not supported on {storage_type(config, accepted_storage)} storage yet",
            code="config_not_supported",
        )
    _check_delta(entity, config, accepted_storage)


def check_sink(entity: EntityConfig, config: RootConfig) -> None:
    sink, accepted = entity.sink, entity.sink.accepted
    if accepted.format == "duckdb":  # reported first
        raise fail(
            entity,
            f"sink.accepted.format={accepted.format} is not supported in 0.8",
            code="config_not_supported",
        )
    if accepted.format == "delta":
        require("delta", "deltalake", f"entity.name={entity.name} sink.accepted.format=delta")
    if accepted.format not in SINK_FORMATS:
        raise fail(entity, f"sink.accepted.format={accepted.format} is unsupported", code="config_invalid_value")
    _check_accepted_options(entity)
    _check_rejected(entity)
    _check_sink_storages(entity, config)
    _check_partitioning(entity)
    _check_write_mode(entity)
    who, archive = f"entity.name={entity.name} ", sink.archive
    source = storage_ref(config, entity.source.storage, "source.storage", who)
    if entity.state and entity.state.storage:
        storage_ref(config, entity.state.storage, "state.storage", who)
    if archive is not None and archive.storage not in (None, source):
        raise fail(
            entity,
            f"sink.archive.storage must match source.storage ({source})",
            code="config_conflict",
        )
