"""`floe run --local <dir>`: the selected entities rewritten to read local inputs and write only under `<dir>` (#1512)."""

from collections.abc import Sequence
from pathlib import Path

from floe.config.project import RootConfig
from floe.config.types import (
    EntityConfig,
    EntityStateConfig,
    IncrementalMode,
    WriteMode,
)
from floe.config.validate import PARQUET_COMPRESSIONS
from floe.errors import FloeConfigError
from floe.run import select_entities


def localize(root: RootConfig, selectors: Sequence[str], out: Path, sample: Path | None) -> RootConfig:
    """`root` with only the selected entities, no storage, catalog or lineage, and every output, state and report under `out` (absolute); `root.local` lists what was dropped."""
    selected = select_entities(root, selectors)
    if sample is not None and len(selected) != 1:
        raise FloeConfigError(
            f"--input needs exactly one selected entity (got {len(selected)}); pick it with --entities",
            code="config_conflict",
        )
    dropped: list[str] = []
    if root.storages:
        dropped.append(f"storages dropped: every path is local, outputs under {out}")
    if root.lineage:
        dropped.append("lineage dropped: no lineage event is posted")
    folders = [_inside(out, e.id) for e in selected]
    for a in folders:  # two ids naming one folder, or one inside the other, would share outputs and state
        if folders.count(a) > 1 or any(b != a and b.is_relative_to(a) for b in folders):
            raise FloeConfigError(
                f"entities cannot run together with --local: their ids give overlapping folders under {out}",
                code="config_conflict",
            )
    # a symlink already in `out` (say `orders/accepted -> /elsewhere`) would take the writes out of it
    for path in [out / "report", *(f / name for f in folders for name in ("accepted", "rejected", "state.json"))]:
        if not path.resolve().is_relative_to(out.resolve()):
            raise FloeConfigError(
                f"cannot run with --local: {path} is a symlink that leaves {out}", code="config_conflict"
            )
    entities = [_entity(e, folder, sample, dropped) for e, folder in zip(selected, folders, strict=True)]
    report = root.report.model_copy(update={"path": str(out / "report"), "storage": None})
    return root.model_copy(
        update={
            "storages": None,
            "catalogs": None,
            "lineage": None,
            "entities": entities,
            "report": report,
            "local": dropped,
        }
    )


def _inside(out: Path, entity_id: str) -> Path:
    """`out / entity_id`, refused if the id (a 0.2 name may hold `/`, `..` or be absolute) leaves `out`."""
    target = (out / entity_id).resolve()
    if target == out.resolve() or not target.is_relative_to(out.resolve()):
        raise FloeConfigError(
            f"entity {entity_id!r} cannot run with --local: its id is not a folder name inside {out}",
            code="config_conflict",
        )
    return target


def _entity(e: EntityConfig, out: Path, sample: Path | None, dropped: list[str]) -> EntityConfig:
    def drop(setting: str) -> None:
        dropped.append(f"{e.id}: {setting}")

    sink, accepted, rejected = e.sink, e.sink.accepted, e.sink.rejected
    mode: WriteMode = sink.write_mode
    if mode in ("merge_scd1", "merge_scd2"):
        drop(f"{mode} → overwrite: merge behaviour not tested")
        mode = "overwrite"
    if accepted.format != "parquet":
        drop(f"sink.accepted.format {accepted.format} → parquet")
    for key in ("iceberg", "delta", "merge", "partition_by", "partition_spec"):
        if getattr(accepted, key) is not None:
            drop(f"sink.accepted.{key} dropped")
    options = accepted.options
    if options and options.compression not in (None, *PARQUET_COMPRESSIONS):
        drop(f"sink.accepted.options.compression={options.compression} dropped: Parquet does not support it")
        options = options.model_copy(update={"compression": None})
    none = dict.fromkeys(("storage", "iceberg", "delta", "merge", "partition_by", "partition_spec"))
    accepted = accepted.model_copy(
        update={**none, "format": "parquet", "path": str(out / "accepted"), "options": options, "write_mode": mode}
    )
    if rejected is not None:
        if rejected.format != "csv":
            drop(f"sink.rejected.format {rejected.format} → csv")
        rejected = rejected.model_copy(
            update={**none, "format": "csv", "path": str(out / "rejected"), "write_mode": mode}
        )
    incremental: IncrementalMode = e.incremental_mode
    if sink.archive is not None:
        drop("sink.archive dropped: inputs are not archived")
        incremental = "none" if incremental == "archive" else incremental
    schema = e.schema_
    if schema.schema_evolution is not None:
        drop("schema.schema_evolution dropped: schema evolution not tested")
        schema = schema.model_copy(update={"schema_evolution": None})
    # a remote archive (a URI, as `resolve_path` tells them) cannot sit under the local source
    skip = sink.archive and "://" not in sink.archive.path and sink.archive.path or None
    source = e.source.model_copy(update={"storage": None, "exclude": skip})
    if sample is not None:
        listing = source.options.model_copy(update={"glob": None})
        source = source.model_copy(update={"path": str(sample), "options": listing})
    return e.model_copy(
        update={
            "source": source,
            "schema_": schema,
            "incremental_mode": incremental,
            "state": EntityStateConfig(path=str(out / "state.json")),
            "sink": sink.model_copy(
                update={"write_mode": mode, "accepted": accepted, "rejected": rejected, "archive": None}
            ),
        }
    )
