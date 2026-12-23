"""The run's Iceberg accepted sink: catalog target, table and one commit."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from itertools import chain
from pathlib import Path
from typing import Any, Literal

import polars as pl
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
from pyiceberg.schema import Schema, assign_fresh_schema_ids
from pyiceberg.table import Table

from floe.checks.rows import ERRORS, ROW_INDEX
from floe.checks.unique import resolve_unique_keys
from floe.config.storage import (
    CatalogDefinition,
    CatalogsConfig,
    StorageDefinition,
    StoragesConfig,
)
from floe.config.types import NO_ICEBERG, EntityConfig, WriteMode, catalog_ident
from floe.config.validate import SCD2_DEFAULTS
from floe.errors import FloeConfigError, FloeRunError
from floe.extras import require
from floe.iceberg.catalog import (
    PartitionFields,
    ensure_table,
    open_catalog,
    open_duckdb,
    run_error,
)
from floe.iceberg.write import (
    SMALL_FILE_THRESHOLD_BYTES,
    IcebergWriteResult,
    find_committed,
    parquet_properties,
    write_result,
    write_table,
)
from floe.storage.resolve import resolve_path


@dataclass(frozen=True)
class IcebergTarget:
    catalog: CatalogDefinition
    storage: StorageDefinition | None  # the table location's storage
    namespace: str
    table: str
    location: str
    accepted_uri: str  # `sink.accepted.path` resolved


def resolve_target(
    storages: StoragesConfig | None,
    catalogs: CatalogsConfig | None,
    config_dir: Path,
    entity: EntityConfig,
    kind: Literal["accepted", "rejected"] = "accepted",
) -> IcebergTarget:
    """Resolve the Iceberg target; the catalog reference is validated. A rejected sink's table defaults to `<entity>_rejected`."""
    sink = entity.sink.accepted if kind == "accepted" else entity.sink.rejected
    assert sink is not None  # the caller checked `format`
    # a rejected sink needs no `iceberg` block, only a default catalog
    options = sink.iceberg or (NO_ICEBERG if kind == "rejected" else None)
    if options is None:
        # ponytail: catalog-less filesystem tables are unsupported; PyIceberg has no such catalog without sqlalchemy
        raise FloeRunError(
            f"entity.name={entity.name} sink.accepted.format=iceberg requires sink.accepted.iceberg with a catalog in 0.8",
            code="run_invalid_setup",
        )
    name = options.catalog or (catalogs and catalogs.default)
    catalog = next((c for c in (catalogs.definitions if catalogs else []) if c.name == name), None)
    if catalog is None:  # validated; kept for callers that skip validation
        raise FloeConfigError(
            f"entity.name={entity.name} sink.{kind}.iceberg.catalog references unknown catalog {name}",
            code="config_unknown_reference",
        )
    # what `{domain}` in the database stands for (validated: set when the database has the token)
    scope = options.namespace or entity.domain
    database = catalog.database
    if database is not None:
        database = database.replace("{domain}", catalog_ident(scope or ""))
    namespace = catalog_ident(scope or database or "default")
    table = catalog_ident(options.table or (entity.name if kind == "accepted" else f"{entity.name}_rejected"))
    field = f"entity.name={entity.name} sink.{kind}.storage"
    accepted_uri, storage = resolve_path(storages, config_dir, sink.storage, sink.path, field)
    where = catalog.warehouse_storage or sink.storage
    if options.location is not None:
        location, storage = resolve_path(storages, config_dir, where, options.location, field)
    elif catalog.warehouse_storage is not None or catalog.warehouse_prefix is not None:
        parts = ((catalog.warehouse_prefix or "").strip("/"), namespace, table)
        location, storage = resolve_path(storages, config_dir, where, "/".join(p for p in parts if p), field)
    else:
        # a rejected table sits below `path`: raw file copies (mismatch, abort) stay outside it, safe from orphan cleanup
        location = accepted_uri if kind == "accepted" else f"{accepted_uri.rstrip('/')}/table"
    # the Glue database holds the table; the namespace only names its location
    if database is not None:
        namespace = database
    return IcebergTarget(catalog, storage, namespace, table, location, accepted_uri)


def existing_table(target: IcebergTarget) -> Table | None:
    catalog = open_catalog(target.catalog, target.storage)
    identifier = (target.namespace, target.table)
    with run_error("rest catalog table_exists check failed"):
        if not catalog.table_exists(identifier):
            return None
    with run_error("rest catalog load_table failed"):
        return catalog.load_table(identifier)


_WIDER: dict[pl.DataType, pl.DataType] = {pl.UInt8(): pl.Int32(), pl.UInt16(): pl.Int32(), pl.UInt32(): pl.Int64()}


def _reader(entity: EntityConfig, frames: Iterator[pl.DataFrame], names: list[str]) -> pa.RecordBatchReader:
    """Output columns in schema order, from at least one frame; `nullable: false` columns are required."""
    columns = entity.schema_.columns

    def arrow(df: pl.DataFrame) -> pa.Table:  # Iceberg has no unsigned types
        types = df.schema  # built on each access, so not once per column
        return df.select(pl.col(n).cast(_WIDER.get(types[n], types[n])) for n in names).to_arrow()

    def checked(df: pl.DataFrame) -> pl.DataFrame:
        for name, c in zip(names, columns, strict=True):
            if c.nullable is False and df[name].null_count():
                raise FloeRunError(
                    f"iceberg write rejected nulls for non-nullable column {name}", code="run_invalid_input"
                )
        return df

    first = checked(next(frames))  # a violation in the first chunk fails before the table is created
    types = first.schema
    for n in names:  # no Iceberg integer holds its range: PyIceberg would write a `long` until a value overflows
        if types[n] == pl.UInt64:
            raise FloeRunError(
                f"entity.name={entity.name} sink.accepted.format=iceberg cannot store the uint64 column {n}: Iceberg has no unsigned integers",
                code="run_not_supported",
            )
    fields = zip(arrow(first.head(0)).schema, columns, strict=True)
    schema = pa.schema([f.with_nullable(c.nullable is not False) for f, c in fields])
    frames = chain([first], frames)  # `batches` must not keep `first` alive

    def batches() -> Iterator[pa.RecordBatch]:
        for df in frames:
            yield from arrow(checked(df)).cast(schema).to_batches()

    return pa.RecordBatchReader.from_batches(schema, batches())


def partition_fields(entity: EntityConfig) -> PartitionFields | None:
    """`partition_spec` as `ensure_table` takes it; a bucket is PyIceberg's `bucket[N]`."""
    spec = entity.sink.accepted.partition_spec
    if spec is None:
        return None
    return [(f.column, f.transform if f.num_buckets is None else f"bucket[{f.num_buckets}]") for f in spec]


def write_iceberg(
    entity: EntityConfig,
    target: IcebergTarget,
    frames: Iterator[pl.DataFrame],
    names: list[str],
    mode: WriteMode,
    run_id: str,
    digest: Callable[[], str],
    checked: Table | None,
) -> tuple[IcebergWriteResult, dict[str, Any], dict[str, Any] | None, list[str]]:
    """`frames` (at least one) hold the output columns `names` and are read while the data files are written; an append was checked against `checked`, the table as `existing_table` loaded it; returns the result, its `accepted_output` table and merge fields, and the columns `add_columns` added."""
    reader = _reader(entity, frames, names)
    options = entity.sink.accepted.merge
    scd2 = options.scd2 if options else None
    # (is_current, valid_from, valid_to)
    system = [(d if (v := getattr(scd2, f, None)) is None else v).strip() for f, d in SCD2_DEFAULTS.items()]
    table_schema = reader.schema
    if mode == "merge_scd2":  # the table also holds the system columns
        for name, kind, nullable in zip(
            system, (pa.bool_(), pa.timestamp("us"), pa.timestamp("us")), (False, False, True), strict=True
        ):
            table_schema = table_schema.append(pa.field(name, kind, nullable=nullable))
    arrow_schema = Catalog._convert_schema_if_needed(table_schema)  # pyright: ignore[reportPrivateUsage] -- PyIceberg's own pyarrow -> Iceberg conversion
    schema: Schema = assign_fresh_schema_ids(arrow_schema)
    evolution = entity.schema_.schema_evolution
    catalog = open_catalog(target.catalog, target.storage)
    output = {c.name: n for c, n in zip(entity.schema_.columns, names, strict=True)}
    primary_key = entity.schema_.primary_key or []  # validated non-empty for merges
    key = [output.get(k.strip(), k.strip()) for k in primary_key]
    identifier = (target.namespace, target.table)
    # the configured mode: a refreshed merge writes as overwrite and keeps the key guard
    if entity.sink.write_mode in ("merge_scd1", "merge_scd2"):
        with run_error("rest catalog load_table failed"):
            try:
                existing = set(catalog.load_table(identifier).schema().column_names)
            except (NoSuchTableError, NoSuchNamespaceError):
                existing = None
        if existing is not None and (added := [k for k in key if k not in existing]):
            raise FloeRunError(
                f"entity.name={entity.name} iceberg schema evolution failed: merge key columns cannot be added: {', '.join(added)}",
                code="run_schema_evolution",
            )
    table, added = ensure_table(
        catalog,
        target.namespace,
        target.table,
        schema,
        entity.name,
        target.location.removeprefix("local://"),
        partition_fields(entity),
        evolution.mode if evolution else "strict",
        target.catalog.create_database_if_missing,
    )
    merge: dict[str, Any] | None = None
    if mode in ("merge_scd1", "merge_scd2"):
        ignore = {output.get(c.strip(), c.strip()) for c in (options.ignore_columns or [])} if options else set()
        started = time.monotonic()
        # a manifest run skips validation: name the missing extra before the import fails
        require("merge", "duckdb", f"entity.name={entity.name} sink.write_mode={mode}")
        from floe.iceberg.merge import (  # lazy: DuckDB is the optional merge extra
            merge_scd1,
            merge_scd2,
        )

        with open_duckdb(target.catalog, target.storage) as con:
            if mode == "merge_scd1":
                merged = merge_scd1(con, table, reader, key, ignore)
            else:
                compare = options and options.compare_columns
                compare = (
                    list(dict.fromkeys(output.get(c.strip(), c.strip()) for c in compare if c.strip()))
                    if compare
                    else None
                )
                merged = merge_scd2(con, table, reader, key, compare, ignore, system)
        result = merged.write
        merge = {
            "merge_key": primary_key,  # the report carries the configured key
            "inserted_count": merged.inserted_count,
            "updated_count": merged.updated_count,
        }
        if mode == "merge_scd2":  # the report omits these for SCD1
            merge |= {"closed_count": merged.closed_count, "unchanged_count": merged.unchanged_count}
        merge["merge_elapsed_ms"] = int((time.monotonic() - started) * 1000)
    else:
        options = entity.sink.accepted.options
        size = options.max_size_per_file if options else None
        threshold = SMALL_FILE_THRESHOLD_BYTES if size is None else max(1, size // 2)
        append = "overwrite" if mode == "overwrite" else "append"
        unique = [
            [output.get(c, c) for c in k]
            for k in resolve_unique_keys(entity.schema_.unique_keys, entity.schema_.primary_key)
        ]
        base = checked and checked.metadata.current_snapshot_id
        result = write_table(
            table,
            reader,
            append,
            run_id,
            digest,
            threshold,
            unique_keys=unique,
            parquet=parquet_properties(options and options.compression, options and options.row_group_size),
            base=-1 if base is None else base,
        )
    ids = {"table_version": result.metadata_version, "snapshot_id": result.snapshot_id}
    fields = {k: v for k, v in ids.items() if v is not None} | {
        "iceberg_catalog_name": target.catalog.name,
        "iceberg_namespace": target.namespace,
        "iceberg_table": target.table,
    }
    return result, fields, merge, added


def write_rejected_iceberg(
    entity: EntityConfig,
    target: IcebergTarget,
    frames: Iterator[pl.DataFrame],
    names: list[str],
    run_id: str,
    digest: str,
) -> IcebergWriteResult:
    """Append `frames` (at least one: `names`, then the `__floe_*` columns) to the rejected table in one commit.

    Every declared column is a string, so the table never drifts with the Silver types. Append-only; a snapshot
    already stamped with `digest` (a retry that rejects the same rows of the same files) skips the append.
    """
    fields = [*names, ROW_INDEX, ERRORS, "__floe_run_id", "__floe_source_uri"]
    schema = pa.schema([pa.field(n, pa.int64() if n == ROW_INDEX else pa.large_string()) for n in fields])
    iceberg: Schema = assign_fresh_schema_ids(Catalog._convert_schema_if_needed(schema))  # pyright: ignore[reportPrivateUsage] -- as `write_iceberg`
    evolution = entity.schema_.schema_evolution
    catalog = open_catalog(target.catalog, target.storage)
    table, _ = ensure_table(
        catalog,
        target.namespace,
        target.table,
        iceberg,
        entity.name,
        target.location.removeprefix("local://"),
        None,
        evolution.mode if evolution else "strict",
        target.catalog.create_database_if_missing,
    )
    if find_committed(table, digest):
        return replace(write_result(table, []), already_committed=True)

    def batches() -> Iterator[pa.RecordBatch]:
        for df in frames:
            cast = df.select(pl.col(n).cast(pl.Int64 if n == ROW_INDEX else pl.String) for n in fields)
            yield from cast.to_arrow().cast(schema).to_batches()

    return write_table(table, pa.RecordBatchReader.from_batches(schema, batches()), "append", run_id, digest)
