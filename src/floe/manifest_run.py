"""Rebuild the `RootConfig` a run needs from a manifest.

The manifest was validated and resolved when it was generated: the config rules are not checked again here.
A malformed block, an unknown key in an option block, and a `write_mode`, `policy_severity` or `incremental_mode` outside its values, fail closed.
"""

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any, TypeVar, cast, get_args

from pydantic import BaseModel, ValidationError

from floe.config.profile import entity_workers
from floe.config.project import (
    LineageConfig,
    ProjectMetadata,
    ReportConfig,
    RootConfig,
    config_version,
)
from floe.config.storage import CatalogsConfig, StorageDefinition, StoragesConfig
from floe.config.types import (
    DeltaSinkOptions,
    EntityConfig,
    EntityMetadata,
    IcebergPartitionField,
    IcebergSinkOptions,
    MergeOptions,
    NormalizeColumnsConfig,
    PiiConfig,
    SchemaEvolutionConfig,
    SchemaMismatchConfig,
    SinkOptions,
    SinkTarget,
    SourceConfig,
    SourceOptions,
    SourcePartitioning,
)
from floe.config.validate import FLOE_VERSION, check_on_changed_file
from floe.config.yaml import validate_known_keys
from floe.errors import NOT_SUPPORTED, FloeConfigError, FloeIoError
from floe.storage.paths import normalize_local_path, parse_s3_uri, split_uri
from floe.storage.resolve import read_object

Json = dict[str, Any]
_M = TypeVar("_M", bound=BaseModel)
_CLOUD = ("s3://", "gs://", "gcs://", "az://", "abfss://", "abfs://")
_WRITE_MODES = ("overwrite", "append", "merge_scd1", "merge_scd2")
_SEVERITIES = ("warn", "reject", "abort")
_INCREMENTAL_MODES = ("none", "archive", "file")
_ON_CHANGED_FILE = ("skip", "fail", "reprocess")
_ABSENT = object()  # an omitted field keeps its default; an explicit `null` is refused


def _omitted_as_none(model: type[BaseModel], value: object, at: str | None = None) -> object:  # fmt: skip
    """An omitted nullable field is `None`, in nested blocks too; with `at`, the block's place, an unknown key is refused."""
    if not isinstance(value, dict):
        return value
    if at:
        known = [f.alias or n for n, f in model.model_fields.items()]
        validate_known_keys(cast("dict[object, object]", value), at, known)
    filled = dict(cast(Json, value))
    for name, field in model.model_fields.items():
        args = get_args(field.annotation)
        nested = next((a for a in args if isinstance(a, type) and issubclass(a, BaseModel)), None)  # fmt: skip
        if name in filled and nested:
            filled[name] = _omitted_as_none(nested, filled[name], at and f"{at}.{name}")  # fmt: skip
        elif name not in filled and field.is_required() and type(None) in args:
            filled[name] = None
    return filled


def _pick(value: object, allowed: tuple[str, ...], default: str, entity: str, field: str) -> str:  # fmt: skip
    """An absent value is the default; a present one, `null` included, must be one of `allowed`, exactly."""
    if value is _ABSENT:
        return default
    if value not in allowed:
        shown = value if isinstance(value, str) else json.dumps(value)
        raise FloeConfigError(
            f"manifest entity.name={entity}: unsupported value at {field}: {shown} (allowed: {', '.join(allowed)})",
            code="config_invalid_value",
        )
    return cast(str, value)


def _pii(m: Json) -> PiiConfig | None:
    try:
        return None if m.get("pii") is None else PiiConfig.model_validate(m["pii"])
    except ValidationError as e:
        errors = e.errors(include_input=False, include_url=False)
    # without the input values, and raised outside `except` so no traceback chains the pydantic error:
    # a column carries its hash key, which a hand-edited manifest may hold as a literal secret
    why = "; ".join(f"{'.'.join(map(str, err['loc']))}: {err['msg']}" for err in errors)  # fmt: skip
    raise FloeConfigError(
        f"manifest entity.name={m['name']} pii block is malformed: {why}",
        code="config_invalid_value",
    )


def _storage(name: str, named_local: bool) -> str | None:
    """`local` is the implicit storage, unless a definition is named so."""
    return None if name == "local" and not named_local else name


def _sink(t: Json, write_mode: str, named_local: bool, entity: str, target: str) -> Json:  # fmt: skip
    at = f"entities[{entity}].sinks.{target}"
    merge = _omitted_as_none(MergeOptions, t.get("merge"), f"{at}.merge")
    if write_mode == "merge_scd1" and isinstance(merge, dict) and cast(Json, merge).get("compare_columns") is not None:  # fmt: skip
        raise FloeConfigError(
            f"sink.accepted.merge.compare_columns with sink.write_mode=merge_scd1 {NOT_SUPPORTED}",
            code="config_not_supported",
        )
    return {
        "format": t["format"],
        "path": t["path"],
        "storage": _storage(t["storage"], named_local),
        "options": _omitted_as_none(SinkOptions, t.get("options"), f"{at}.options"),
        "merge": merge,
        "iceberg": _omitted_as_none(
            IcebergSinkOptions, t.get("iceberg"), f"{at}.iceberg"
        ),
        "delta": (d := t.get("delta"))
        and _omitted_as_none(DeltaSinkOptions, d, f"{at}.delta"),
        "partition_by": t.get("partition_by"),
        # `num_buckets` may be omitted
        "partition_spec": (spec := t.get("partition_spec"))
        and [
            _omitted_as_none(IcebergPartitionField, f, f"{at}.partition_spec[{i}]")
            for i, f in enumerate(spec)
        ],
        "write_mode": _pick(
            t.get("write_mode", _ABSENT),
            _WRITE_MODES,
            write_mode,
            entity,
            f"sinks.{target}.write_mode",
        ),
    }


def _schema(s: Json, at: str) -> Json:
    keys = ("source", "nullable", "rule_severity", "min", "max", "allowed_values",
            "pattern", "min_length", "max_length")  # fmt: skip
    for c in s["columns"]:
        for key in ("width", "trim"):
            if c.get(key) is not None:
                raise FloeConfigError(
                    f"schema.columns.{key} {NOT_SUPPORTED}", code="config_not_supported"
                )
        if c.get("unique") is not None:
            raise FloeConfigError(
                f"schema.columns.unique {NOT_SUPPORTED}; use schema.unique_keys",
                code="config_not_supported",
            )
    return {
        "columns": [
            {"name": c["name"], "column_type": c["column_type"]}
            | {k: c.get(k) for k in keys}
            for c in s["columns"]
        ],
        "primary_key": s["primary_key"] or None,
        "unique_keys": s["unique_keys"] or None,
        "normalize_columns": _omitted_as_none(
            NormalizeColumnsConfig,
            s.get("normalize_columns"),
            f"{at}.normalize_columns",
        ),
        "mismatch": _omitted_as_none(
            SchemaMismatchConfig, s.get("mismatch"), f"{at}.mismatch"
        ),
        "schema_evolution": _omitted_as_none(
            SchemaEvolutionConfig, s.get("schema_evolution"), f"{at}.schema_evolution"
        ),
        "checks": s.get("checks"),
    }


def _entity_metadata(m: Json) -> Json | None:
    """`tags` holds `data_product`, `domain` and `owner`; `description` and `tag_list` ride beside it."""
    fields: Json = cast(Json, m.get("tags") or {}) | {"description": m.get("description"), "tags": m.get("tag_list")}  # fmt: skip
    if all(v is None for v in fields.values()):
        return None
    return {k: fields.get(k) for k in EntityMetadata.model_fields}


def _state(m: Json) -> Json | None:
    return {"path": m["state_path"], "storage": m.get("state_storage")} if m.get("state_path") else None  # fmt: skip


def _entity(m: Json, named_local: bool) -> EntityConfig:
    src, sinks = m["source"], m["sinks"]
    name = m["name"]
    write_mode = _pick(
        m.get("write_mode", _ABSENT), _WRITE_MODES, "overwrite", name, "write_mode"
    )
    rejected, archive = sinks.get("rejected"), sinks.get("archive")
    source = {
        "format": src["format"],
        "path": src["path"],
        "storage": _storage(src["storage"], named_local),
        "options": SourceOptions()
        if src.get("options") is None
        else _omitted_as_none(
            SourceOptions, src["options"], f"entities[{name}].source.options"
        ),
        "cast_mode": src.get("cast_mode") or "strict",
        "source_ref": src.get("ref"),
        "resource": src.get("resource"),
        "partitioning": _omitted_as_none(
            SourcePartitioning,
            src.get("partitioning"),
            f"entities[{name}].source.partitioning",
        ),
    }
    sink = {
        "write_mode": write_mode,
        "accepted": _sink(sinks["accepted"], write_mode, named_local, name, "accepted"),
        "rejected": rejected
        and _sink(rejected, write_mode, named_local, name, "rejected"),
        "archive": archive
        and {
            "path": archive["path"],
            "storage": _storage(archive["storage"], named_local),
        },
    }
    if m.get("incremental_mode") == "row":
        raise FloeConfigError(
            f"entity.name={m['name']} incremental_mode=row {NOT_SUPPORTED}",
            code="config_not_supported",
        )
    incremental = _pick(
        m.get("incremental_mode", _ABSENT),
        _INCREMENTAL_MODES,
        "none",
        name,
        "incremental_mode",
    )
    # an older manifest has no policy: `skip`, as before it existed
    on_changed = _pick(m.get("on_changed_file", _ABSENT), _ON_CHANGED_FILE, "skip", name, "on_changed_file")  # fmt: skip
    entity = EntityConfig.model_validate(
        {
            "id": m["name"],
            "name": (m.get("asset_key") or [m["name"]])[-1],
            "metadata": _entity_metadata(m),
            "domain": m.get("domain"),
            "incremental_mode": incremental,
            "incremental": {"on_changed_file": on_changed},
            "state": _state(m),
            "source": source,
            "sink": sink,
            "policy": {
                "severity": _pick(
                    m.get("policy_severity", _ABSENT),
                    _SEVERITIES,
                    "warn",
                    name,
                    "policy_severity",
                ),
                "max_rejection_rate": m.get("policy_max_rejection_rate"),
                "min_rows": m.get("policy_min_rows"),
                "min_rows_per_file": m.get("policy_min_rows_per_file"),
                "rule_severity": m.get("policy_rule_severity"),
            },
            "schema": _schema(m["schema"], f"entities[{name}].schema"),
            "pii": _pii(m),
        }
    )
    check_on_changed_file(entity)  # before any write, as `floe validate` would
    return entity


def _section(
    model: type[_M], m: Json, name: str, shape: Callable[[Json], Json] | None = None
) -> _M | None:
    """An embedded block, back in config shape; a malformed one is an error."""
    value = m.get(name)
    try:
        if value is not None and shape:
            value = value | {"definitions": [shape(d) for d in value["definitions"]]}
        return None if value is None else model.model_validate(value)
    except (ValidationError, TypeError, KeyError, AttributeError) as e:
        raise FloeConfigError(
            f"manifest {name} block is malformed: {e}", code="config_invalid_value"
        ) from e


def _storage_def(d: Json) -> Json:
    return {k: v for k, v in d.items() if k != "fs_type"} | {"type": d["fs_type"]}


def _catalog_def(d: Json) -> Json:
    return {k: v for k, v in d.items() if k != "type_config"} | d["type_config"]


def _report(base: str, formatter: str | None, storages: StoragesConfig | None) -> tuple[ReportConfig, StoragesConfig | None]:  # fmt: skip
    """An `s3://` base uses the storage on its bucket, else a synthetic one; `abfss://` and `gs://` need a matching storage."""
    if base.startswith(("abfss://", "gs://")):
        authority = split_uri(base)[0]
        found = next((d.name for d in storages.definitions if (d.type == "adls" and f"{d.container}@{d.account}.dfs.core.windows.net" == authority) or (d.type == "gcs" and d.bucket == authority)) if storages else iter(()), None)  # fmt: skip
        if found is None:
            raise FloeConfigError(f"manifest report_base_uri {base} matches no storage", code="config_invalid_value")  # fmt: skip
        return ReportConfig(path=base, formatter=formatter, storage=found), storages
    if not base.startswith("s3://"):
        local = storages and next((d.name for d in storages.definitions if d.type == "local"), None)  # fmt: skip
        return ReportConfig(path=base.removeprefix("local://"), formatter=formatter, storage=local), storages  # fmt: skip
    bucket = parse_s3_uri(base)[0]
    defs = storages.definitions if storages else []
    found = next((d.name for d in defs if d.type == "s3" and d.bucket == bucket), None)  # fmt: skip
    # the report storage never becomes the default: unnamed paths stay local
    if found is None:
        found = "__report_s3__"
        none = dict.fromkeys(("region", "account", "container", "prefix", "endpoint", "path_style_access"))  # fmt: skip
        synthetic = StorageDefinition(name=found, type="s3", bucket=bucket, **none)
        local = [] if storages else [StorageDefinition(name="local", type="local", bucket=None, **none)]  # fmt: skip
        storages = StoragesConfig(default=storages and storages.default, definitions=[*defs, *local, synthetic])  # fmt: skip
    return ReportConfig(path=base, formatter=formatter, storage=found), storages


def _cloud(target: _M, uri: str | None) -> _M:
    """A cloud `uri` replaces the path, so lineage names the dataset by its bucket."""
    is_cloud = uri is not None and uri.startswith(_CLOUD)
    return target.model_copy(update={"path": uri}) if is_cloud else target


def _lineage_entity(entity: EntityConfig, m: Json) -> EntityConfig:
    """The lineage inputs recorded in the manifest."""
    sink, sinks = entity.sink, m["sinks"]
    accepted: SinkTarget = _cloud(sink.accepted, sinks["accepted"].get("uri"))
    rejected = sink.rejected and _cloud(sink.rejected, sinks["rejected"].get("uri"))
    source: SourceConfig = _cloud(entity.source, m["source"]["uri"])
    update = {"accepted": accepted, "rejected": rejected}
    return entity.model_copy(update={"source": source, "sink": sink.model_copy(update=update)})  # fmt: skip


def _named_local(m: Json) -> bool:
    try:
        return any(d["name"] == "local" for d in m["storages"]["definitions"])
    except (KeyError, TypeError):  # no storages; a malformed block fails in `_section`
        return False


def _read(location: str) -> bytes:
    if "://" in location:
        return read_object(location, "manifest")
    try:
        return Path(location).read_bytes()
    except OSError as e:  # as the CLI's `_realpath`
        raise FloeIoError(
            f"{e.strerror} (os error {e.errno})", code="io_read_error"
        ) from e


def shown(location: str) -> str:
    """The manifest as the run reports it: a remote one as typed."""
    return location if "://" in location else str(normalize_local_path(Path(location)))


def _replay_base(location: str, m: Json) -> Path:
    """A remote manifest resolves local paths under its work root.

    A local one resolves them beside `config_uri`, where `manifest generate` resolved them.
    """
    if "://" not in location:
        config = m.get("config_uri")
        if isinstance(config, str) and config.startswith("local:///"):
            return Path(config.removeprefix("local://"))
        return Path(location)
    env = os.environ.get("FLOE_WORK_ROOT", "")
    image = str(m.get("runtime_env") or "").lower() == "image"
    root = m.get("work_root") or (env if env.strip() else None) or ("/work" if image else os.getcwd())  # fmt: skip
    return Path(root) / "manifest.json"  # the run resolves against its parent


def _check_spec(spec: str) -> None:
    try:
        supported = config_version(spec) <= FLOE_VERSION
    except FloeConfigError:
        supported = False
    if not supported:
        floe = f"{FLOE_VERSION[0]}.{FLOE_VERSION[1]}"
        raise FloeConfigError(f"manifest spec_version={spec} is unsupported (newer than Floe {floe})", code="config_version")  # fmt: skip


def load_manifest(location: str | Path) -> tuple[RootConfig, list[EntityConfig], Path]:
    """The run's config, the entities its lineage observes, and the path its relative paths resolve against."""
    location = str(location)
    data = _read(location)
    try:
        m = json.loads(data.decode())
        spec = m["spec_version"]
        # first: what only a newer Floe knows is not a malformed block
        _check_spec(spec)
        entities = [_entity(e, _named_local(m)) for e in m["entities"]]
        report_base = m["report_base_uri"]
        workers = entity_workers(
            cast(Json, m.get("execution") or {}).get("orchestration")
        )
        meta = m.get("metadata")  # dumped without its None fields
        metadata = None if meta is None else ProjectMetadata.model_validate(_omitted_as_none(ProjectMetadata, meta))  # fmt: skip
    except (ValueError, KeyError, TypeError, AttributeError) as e:
        why = f"missing field `{e.args[0]}`" if isinstance(e, KeyError) else e
        raise FloeConfigError(
            f"manifest parse error: {why}", code="config_invalid_value"
        ) from e
    storages = _section(StoragesConfig, m, "storages", _storage_def)
    report, storages = _report(report_base, m.get("report_formatter"), storages)
    root = RootConfig(
        version=spec,
        metadata=metadata,
        storages=storages,
        catalogs=_section(CatalogsConfig, m, "catalogs", _catalog_def),
        env=None,
        domains=[],
        report=report,
        lineage=_section(LineageConfig, m, "lineage"),
        entities=entities,
        config_files=[],
        entity_workers=workers,
    )
    observed = [_lineage_entity(e, me) for e, me in zip(entities, m["entities"])]
    return root, observed, _replay_base(location, m)
