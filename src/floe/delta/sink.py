"""The run's Delta accepted sink: table location, storage options and the Arrow stream of one commit."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownParameterType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs

import os
from collections.abc import Iterator
from typing import Any

import polars as pl
from deltalake import DeltaTable
from deltalake.exceptions import DeltaError, TableNotFoundError

from floe.config.storage import CatalogsConfig, StorageDefinition
from floe.config.types import EntityConfig, WriteMode
from floe.delta.unity import register
from floe.delta.write import named, write_table
from floe.errors import FloeRunError
from floe.storage.resolve import storage_client
from floe.storage.s3 import S3Client
from floe.write.arrow import record_batches
from floe.write.outputs import AcceptedWrite


def storage_options(storage: StorageDefinition | None) -> dict[str, str]:
    """delta-rs options for an S3 storage; never log them, they can hold keys.

    delta-rs finds and renews the credentials itself, but with a custom endpoint it does not read the AWS files: it goes
    on to the instance metadata service. The keys of a profile are then passed on, from the run's own S3 client.

    `path_style_access` isn't passed on: delta-rs always puts the bucket in the path. Its virtual-hosted option leaves the
    bucket out of every request to a custom endpoint, which can also come from the environment.
    """
    if storage is None or storage.type == "local":
        return {}
    options = {k: v for k, v in (("AWS_REGION", storage.region), ("AWS_ENDPOINT_URL", storage.endpoint)) if v}
    if storage.endpoint and storage.endpoint.startswith("http://"):
        options["AWS_ALLOW_HTTP"] = "true"
    if storage.endpoint or os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT"):
        client = storage_client(storage)
        if isinstance(client, S3Client):
            options |= client.profile_keys()
    return options


def existing_table(entity: EntityConfig, uri: str, storage: StorageDefinition | None) -> DeltaTable | None:
    """The table at `uri`, None before the first write; the retry guard reads its `txn` actions."""
    try:
        # delta-rs takes a plain path for local storage
        return DeltaTable(uri.removeprefix("local://"), storage_options=storage_options(storage))
    except TableNotFoundError:
        return None
    except (DeltaError, OSError) as err:
        raise named(f"entity.name={entity.name}", uri, err) from err


def holds_rows(entity: EntityConfig, uri: str, storage: StorageDefinition | None) -> bool:
    """From the log; a file without statistics (`num_records` None) counts as holding rows."""
    table = existing_table(entity, uri, storage)
    return table is not None and any(n != 0 for n in table.get_add_actions().column("num_records").to_pylist())


def write_delta(
    entity: EntityConfig,
    uri: str,
    storage: StorageDefinition | None,
    frames: Iterator[pl.DataFrame],
    names: list[str],
    mode: WriteMode,
    run_id: str,
    input_hash: str | None,
    table: DeltaTable | None,
    claimed_ms: int | None = None,
) -> tuple[AcceptedWrite, dict[str, Any], bool]:
    """`frames` (at least one) hold the output columns `names`, `table` is the snapshot the retry guard checked; returns the commit's files, the `accepted_output` table fields and whether a rival had committed this batch."""
    reader = record_batches(entity, frames, names, "Delta")  # delta-rs rejects a null in a required column
    path = uri.removeprefix("local://")  # delta-rs takes a plain path for local storage
    # `partition_by` names config columns; the table has the output names
    out = dict(zip((c.name for c in entity.schema_.columns), names, strict=True))
    by = [out[c] for c in entity.sink.accepted.partition_by] if entity.sink.accepted.partition_by else None
    written, version, raced = write_table(
        f"entity.name={entity.name}",
        path,
        storage_options(storage),
        reader,
        mode,
        run_id,
        input_hash,
        table,
        by,
        claimed_ms,
    )
    return written, {"table_version": version}, raced


def register_unity(
    entity: EntityConfig, catalogs: CatalogsConfig | None, uri: str, storage: StorageDefinition | None
) -> dict[str, str]:
    """After the commit, on every run: registers the table in Unity Catalog; returns the report fields (none without a `delta:` block or a table)."""
    delta = entity.sink.accepted.delta
    table = existing_table(entity, uri, storage) if delta else None
    if delta is None or table is None:  # no table when no run ever had a row to write
        return {}
    name = delta.catalog or (catalogs.default if catalogs else None)
    definition = next(c for c in catalogs.definitions if c.name == name) if catalogs else None  # validation checked it
    if definition is None or delta.schema_ is None or delta.table is None:
        raise FloeRunError(
            f"entity.name={entity.name} sink.accepted.delta does not name a unity catalog, schema and table",
            code="run_invalid_setup",
        )
    register(definition, delta.schema_, delta.table, uri, table)
    return {
        "delta_catalog_name": definition.name,
        "delta_schema": delta.schema_,
        "delta_table": delta.table,
    }
