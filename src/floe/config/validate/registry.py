"""The root's rules: placeholders, storages, catalogs, report, lineage and paths."""

import re
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import cast

from pydantic import BaseModel, SecretStr

from floe.config.project import LineageConfig, RootConfig
from floe.config.storage import CatalogDefinition, CatalogsConfig, StorageDefinition, StoragesConfig
from floe.config.validate.common import fail, storage_ref, storage_type
from floe.errors import FloeConfigError
from floe.extras import require
from floe.storage.paths import REMOTE_URIS
from floe.storage.resolve import resolve_path

# the fields each storage type requires
STORAGE_FIELDS = {"local": (), "s3": ("bucket", "region"), "adls": ("account", "container"), "gcs": ("bucket",)}
UNFILLED = re.compile(r"\{\{[^{}]*\}\}")
# Paths the placeholder check skips. An entity's data values (read options, column checks, pii, metadata) are
# literals; the root's variables, raw `incoming_dir` (templated into `resolved_incoming_dir`) and lineage block
# (a profile's is never templated, and an unexpanded api key counts as absent) are not routes.
_ENTITY_DATA = {"metadata", "schema", "pii", "source.options"}
_ROOT_SKIP = {"metadata", "env", "domains", "lineage", "local", "entities"}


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


def check_placeholders(config: RootConfig) -> None:
    """A `{{VAR}}` left in a field the template pass does not fill would route to its literal text."""
    for entity in [*config.entities, None]:
        found = _unfilled(entity, "", _ENTITY_DATA) if entity else _unfilled(config, "", _ROOT_SKIP)
        if found:
            placeholder = f"unfilled placeholder {found[1]}" if found[1] else "an unfilled placeholder"
            message = f"{found[0]} has {placeholder} ({{{{VAR}}}} is filled only in the fields listed in docs/guides/variables.md)"
            raise (
                fail(entity, message, code="config_invalid_value")
                if entity
                else FloeConfigError(message, code="config_invalid_value")
            )


def _add_name(name: str, names: set[str], ctx: str) -> None:
    if name in names:
        raise FloeConfigError(f"{ctx}.definitions name={name} is duplicated", code="config_duplicate")
    names.add(name)


def _check_default(default: str | None, names: set[str], ctx: str) -> None:
    if not names:
        raise FloeConfigError(f"{ctx}.definitions must not be empty", code="config_invalid_value")
    if default is not None and default not in names:
        raise FloeConfigError(f"{ctx}.default={default} does not match any definition", code="config_unknown_reference")


def check_catalogs(catalogs: CatalogsConfig, ctx: str, check: Callable[[CatalogDefinition], None]) -> None:
    """The rules a config and a profile share; `ctx` starts the messages and `check` adds the caller's own."""
    names: set[str] = set()
    for c in catalogs.definitions:
        check(c)
        _add_name(c.name, names, ctx)
    _check_default(catalogs.default, names, ctx)


def check_storages(storages: StoragesConfig, ctx: str, check: Callable[[StorageDefinition], None]) -> None:
    """The rules a config and a profile share; `ctx` starts the messages and `check` adds the caller's own."""
    names: set[str] = set()
    for d in storages.definitions:
        who = f"{ctx}.definitions name={d.name}"
        if d.type not in STORAGE_FIELDS:
            raise FloeConfigError(
                f"{who} type={d.type} is unsupported (allowed: {', '.join(STORAGE_FIELDS)})",
                code="config_invalid_value",
            )
        if d.type == "local" and d.prefix is not None:
            raise FloeConfigError(
                f"{who} prefix is not supported on local storage; put it in the path", code="config_invalid_value"
            )
        check(d)
        for field in STORAGE_FIELDS[d.type]:
            if getattr(d, field) is None:
                raise FloeConfigError(f"{who} requires {field} for type {d.type}", code="config_missing_key")
        _add_name(d.name, names, ctx)
    _check_default(storages.default, names, ctx)
    if storages.default is None:
        raise FloeConfigError(f"{ctx}.default is required when storages is set", code="config_missing_key")


def _check_storage_extra(d: StorageDefinition) -> None:
    if d.type != "local":
        module = "boto3" if d.type == "s3" else "obstore"
        require(d.type, module, f"storages.definitions name={d.name} type={d.type}")


def _check_warehouse(config: RootConfig, c: CatalogDefinition) -> None:
    storage, who = c.warehouse_storage, f"catalogs.definitions name={c.name} warehouse_storage"
    if storage is None:
        return
    if storage not in {d.name for d in (config.storages.definitions if config.storages else [])}:
        raise FloeConfigError(f"{who} references unknown storage {storage}", code="config_unknown_reference")
    kind = storage_type(config, storage)
    if c.type == "glue" and kind != "s3":
        raise FloeConfigError(f"{who} must reference s3 storage for glue catalog (got {kind})", code="config_conflict")
    if kind not in ("s3", "gcs", "adls"):
        raise FloeConfigError(
            f"{who} must reference s3, gcs or adls storage for rest catalog (got {kind})", code="config_conflict"
        )


def check_registries(config: RootConfig) -> None:
    if config.storages is not None:
        check_storages(config.storages, "storages", _check_storage_extra)
    if config.catalogs is not None:
        check_catalogs(config.catalogs, "catalogs", partial(_check_warehouse, config))


def check_lineage(lineage: LineageConfig, ctx: str) -> None:
    if not lineage.url.strip():
        raise FloeConfigError(f"{ctx}.url must not be empty", code="config_invalid_value")
    if not lineage.namespace.strip():
        raise FloeConfigError(f"{ctx}.namespace must not be empty", code="config_invalid_value")
    if lineage.max_failures == 0:
        raise FloeConfigError(f"{ctx}.max_failures must be at least 1", code="config_invalid_value")


def check_report_lineage(config: RootConfig) -> None:
    report, lineage = config.report, config.lineage
    name = storage_ref(config, report.storage, "report.storage", "")
    if storage_type(config, name) == "local" and report.path.startswith(REMOTE_URIS):
        raise FloeConfigError(f"report.path must be a local path (got {report.path})", code="config_invalid_value")
    # an unknown formatter is rejected at validate time, not when a run starts.
    if report.formatter not in (None, "json", "csv", "text"):
        raise FloeConfigError(f"unsupported report.formatter: {report.formatter}", code="config_invalid_value")
    if lineage is not None:
        check_lineage(lineage, "lineage")


def check_paths(config: RootConfig) -> None:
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
