"""What an entity run resolves and refuses before it lists its inputs."""

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from floe.checks.normalize import normalize_name, output_column_mapping, resolve_strategy, source_names
from floe.checks.rows import Formatter
from floe.checks.unique import UniqueTracker, resolve_unique_keys
from floe.config.storage import CatalogsConfig, StorageDefinition, StoragesConfig
from floe.config.types import EntityConfig, max_level, rule_level, with_partition_columns
from floe.errors import FloeConfigError, FloeRunError
from floe.extras import require
from floe.run.file import Plan, Progress
from floe.run.sources import archive_location, resolve_source
from floe.storage.inputs import InputFile
from floe.storage.partitioning import source_root
from floe.storage.resolve import resolve_path, storage_client
from floe.storage.types import StorageClient

if TYPE_CHECKING:
    from floe.iceberg.sink import IcebergTarget


@dataclass(frozen=True)
class Prepared:
    plan: Plan
    progress: Progress
    configured: EntityConfig  # the write mode as configured: the sink still checks a refreshed merge's key
    source_uri: str
    client: StorageClient  # the source's
    target: "IcebergTarget | None"  # an Iceberg `sink.accepted`
    base: str  # `sink.accepted.path` resolved
    accepted: StorageDefinition | None
    accepted_client: StorageClient
    unique_keys: list[list[str]]  # as configured
    runtime: dict[str, str]  # schema column -> source name


def _refuse_unsupported(entity: EntityConfig) -> None:
    sink, who = entity.sink, f"entity.name={entity.name}"
    if sink.accepted.format not in ("parquet", "iceberg", "delta"):
        raise FloeRunError(f"{who} unsupported sink format: {sink.accepted.format}", code="run_not_supported")
    if sink.accepted.format == "delta":
        # a manifest run skips validation: name the missing extra before the import fails
        require("delta", "deltalake", f"{who} sink.accepted.format=delta")
        from floe.delta.sink import check_supported  # lazy: deltalake is the optional delta extra

        check_supported(entity)
    # as on Delta: an abort commits only the files before it, while the retry guard rebuilds a dead run's batch from all its claims
    if sink.accepted.format == "iceberg" and sink.write_mode == "append" and max_level(entity) == "abort":
        cause = "policy.severity=abort" if entity.policy.severity == "abort" else "a rule_severity of abort"
        raise FloeRunError(
            f"{who} {cause} on an iceberg append is not supported yet: the retry guard cannot cover it",
            code="run_not_supported",
        )


def _iceberg_targets(
    entity: EntityConfig, config_dir: Path, storages: StoragesConfig | None, catalogs: CatalogsConfig | None
) -> tuple["IcebergTarget | None", "IcebergTarget | None"]:
    """The accepted and the rejected Iceberg table; None for a sink in another format."""
    sink, who = entity.sink, f"entity.name={entity.name}"
    iceberg = sink.accepted.format == "iceberg"
    rejected_iceberg = bool(sink.rejected and sink.rejected.format == "iceberg")
    if not (iceberg or rejected_iceberg):
        return None, None
    # a manifest run skips validation: name the missing extra before the import fails
    require("iceberg", "pyiceberg", f"{who} sink.{'accepted' if iceberg else 'rejected'}.format=iceberg")
    # lazy: PyIceberg is the optional iceberg extra
    from floe.iceberg.sink import resolve_target

    target = resolve_target(storages, catalogs, config_dir, entity) if iceberg else None
    rejected = resolve_target(storages, catalogs, config_dir, entity, "rejected") if rejected_iceberg else None
    if (
        target
        and rejected
        and (target.catalog, target.namespace, target.table) == (rejected.catalog, rejected.namespace, rejected.table)
    ):
        raise FloeConfigError(
            f"{who} sink.rejected.iceberg must not write to the accepted table", code="config_conflict"
        )
    return target, rejected


def prepare(
    entity: EntityConfig,
    config_dir: Path,
    formatter: Formatter,
    storages: StoragesConfig | None,
    catalogs: CatalogsConfig | None,
    run_id: str,
    full_refresh: bool,
    sinks: dict[str, str] | None,
) -> Prepared:
    """Nothing is listed or claimed yet, so a refusal here leaves nothing to release."""
    configured = entity = with_partition_columns(entity)  # derived columns are schema columns
    # a full refresh rebuilds a merge_scd1 table from every input in one commit
    if full_refresh and entity.sink.write_mode == "merge_scd1":
        entity = entity.model_copy(update={"sink": entity.sink.model_copy(update={"write_mode": "overwrite"})})
    sink, who = entity.sink, f"entity.name={entity.name}"
    _refuse_unsupported(entity)
    source_uri, client = resolve_source(entity, config_dir, storages)
    target, rejected_table = _iceberg_targets(entity, config_dir, storages, catalogs)
    # PyIceberg writes an Iceberg table's files, not Floe's storage clients
    base, accepted = resolve_path(
        storages, config_dir, sink.accepted.storage, sink.accepted.path, f"{who} sink.accepted.storage"
    )
    rejected = sink.rejected and resolve_path(
        storages, config_dir, sink.rejected.storage, sink.rejected.path, f"{who} sink.rejected.storage"
    )
    strategy = resolve_strategy(entity.schema_)
    columns = entity.schema_.columns
    names = source_names(columns, strategy)
    named = list(zip(names, columns, strict=True))
    runtime = {c.name: n for n, c in named}
    keys = resolve_unique_keys(entity.schema_.unique_keys, entity.schema_.primary_key)
    primary = [runtime.get(k.strip(), k.strip()) for k in entity.schema_.primary_key or []]
    merge_key = primary if configured.sink.write_mode in ("merge_scd1", "merge_scd2") else []
    out_map = output_column_mapping(columns, strategy)
    rejected_client = rejected and (rejected[0], storage_client(rejected[1]))
    location = archive_location(entity, config_dir, storages)
    archived = location if entity.incremental_mode in ("none", "archive") else None
    archive = archived and (archived[0], storage_client(archived[1]))
    accepted_client = storage_client(accepted)
    table = None
    if sink.write_mode == "append" and target is not None:
        from floe.iceberg.sink import existing_table

        table = existing_table(target)  # seeds the unique tracker, and the retry guard
    plan = Plan(
        entity=entity,
        config_dir=config_dir,
        formatter=formatter,
        strategy=strategy,
        names=names,
        out_map=out_map,
        sources={n: c.source for n, c in named if c.source},
        required=[n for n, c in named if c.nullable is False or n in primary],
        pii_map={
            c.name: n for c in columns if (n := c.name if c.source else normalize_name(c.name, strategy)) != c.name
        },
        run_id=run_id,
        rejected=rejected_client,
        rejected_table=rejected_table,
        archive=archive,
        root=source_root(source_uri) if archive and entity.source.partitioning else None,
        merge_key=(merge_key[0] if len(merge_key) == 1 else f"[{','.join(merge_key)}]") if merge_key else None,
        # a `nullable: false` key column keeps the Iceberg writer's refusal of its null, rather than dropping the row
        merge_columns=[n for n, c in named if n in merge_key and c.nullable is not False],
        required_columns=[n for n, c in named if merge_key and c.nullable is False],
        table=table,
    )
    tracker = UniqueTracker([[runtime.get(k, k) for k in key] for key in keys], rule_level(entity, "unique"))
    return Prepared(
        plan=plan,
        progress=Progress(tracker, sinks or {"rejected": "not_started", "accepted": "not_started"}),
        configured=configured,
        source_uri=source_uri,
        client=client,
        target=target,
        base=base,
        accepted=accepted,
        accepted_client=accepted_client,
        unique_keys=keys,
        runtime=runtime,
    )


def _real(uri: str) -> str:
    """A local path through a symlink is judged by where it lands."""
    return Path(uri.removeprefix("local://")).resolve().as_posix() if uri.startswith("local://") else uri


def _refuse_overlap(who: str, sink: str, inputs: list[InputFile], what: str = "sink.accepted.path") -> None:
    """An input under a Parquet sink (accepted, or a Parquet rejected sink) would be deleted or re-read as one of its parts."""
    root = _real(sink).rstrip("/") + "/"
    for f in inputs:
        if _real(f.source_uri).startswith(root):
            raise FloeConfigError(
                f"{who} source file {f.source_uri} lies under {what} {sink}; the sink would overwrite or re-read it",
                code="config_conflict",
            )


def refuse_overlaps(prepared: Prepared, inputs: list[InputFile]) -> None:
    """Refuse an input or a sink that lies in a sink directory; only in the same store, as a bucket name repeats across endpoints."""
    plan, client, accepted_client = prepared.plan, prepared.client, prepared.accepted_client
    who, rejected = f"entity.name={plan.entity.name}", plan.entity.sink.rejected
    if prepared.target is None and client.endpoint == accepted_client.endpoint:
        _refuse_overlap(who, prepared.base, inputs)
    if plan.rejected and rejected:
        parquet = rejected.format == "parquet"
        rows = f"{plan.rejected[0].rstrip('/')}/rows"
        if parquet and client.endpoint == plan.rejected[1].endpoint:
            _refuse_overlap(who, rows, inputs, "sink.rejected.path")
        # accepted parts are `part-*.parquet`: in the rejected directory they would overwrite its raw file copies (any rejected format), in `rows/` its row parts
        shared = {_real(d).rstrip("/") for d in (plan.rejected[0], *([rows] if parquet else []))}
        if (
            prepared.target is None
            and accepted_client.endpoint == plan.rejected[1].endpoint
            and _real(prepared.base).rstrip("/") in shared
        ):
            raise FloeConfigError(
                f"{who} sink.accepted.path must differ from sink.rejected.path"
                + (f" and its rows directory {rows}" if parquet else ""),
                code="config_conflict",
            )
