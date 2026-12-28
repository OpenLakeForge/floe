"""Entity validation, ported from `config/validate.rs` (`validate_sink`, `validate_schema` and their helpers)."""

from floe._version import __version__
from floe.config.project import V0_3, RootConfig, config_version, validate_domains
from floe.config.types import with_partition_columns
from floe.config.validate.common import fail
from floe.config.validate.pii import check_pii
from floe.config.validate.registry import (
    check_catalogs,
    check_lineage,
    check_paths,
    check_placeholders,
    check_registries,
    check_report_lineage,
    check_storages,
)
from floe.config.validate.schema import TYPE_NAMES, check_value_checks, validate_schema
from floe.config.validate.sink import PARQUET_COMPRESSIONS, SCD2_DEFAULTS, check_sink
from floe.config.validate.source import check_on_changed_file, check_source, check_source_partitioning, check_state
from floe.errors import FloeConfigError

__all__ = [
    "FLOE_VERSION",
    "PARQUET_COMPRESSIONS",
    "SCD2_DEFAULTS",
    "TYPE_NAMES",
    "check_catalogs",
    "check_lineage",
    "check_on_changed_file",
    "check_storages",
    "check_value_checks",
    "validate_config",
    "validate_entities",
]

MIN_VERSION = (0, 1)
# root.version is the minimum Floe release (major.minor) the config targets.
FLOE_VERSION = config_version(".".join(__version__.split(".")[:2]))


def validate_entities(config: RootConfig) -> None:
    version = config_version(config.version)
    if version < MIN_VERSION:
        raise FloeConfigError(
            f"root.version={config.version} is unsupported "
            f"(minimum supported version: {MIN_VERSION[0]}.{MIN_VERSION[1]})",
            code="config_version",
        )
    if version > FLOE_VERSION:
        raise FloeConfigError(
            f"root.version={config.version} is unsupported (newer than Floe {FLOE_VERSION[0]}.{FLOE_VERSION[1]})",
            code="config_version",
        )
    if not config.entities:
        raise FloeConfigError(
            "entities list is empty (at least one entity is required)",
            code="config_missing_key",
        )
    check_registries(config)
    check_report_lineage(config)
    ids: dict[str, int] = {}
    for index, entity in enumerate(config.entities):
        check_source(entity, config)
        check_source_partitioning(entity)
        entity = with_partition_columns(entity)
        check_state(entity)
        check_sink(entity, config)
        validate_schema(entity, config.version)
        check_pii(entity)
        for field, value in (("name", entity.name), ("domain", entity.domain)):
            if version >= V0_3 and value is not None and (not value or any(c in value for c in "./\\")):
                raise fail(
                    entity,
                    f"entity.{field} must be non-empty without '.', '/' or '\\' when root.version >= \"0.3\"",
                    code="config_invalid_value",
                )
        if entity.id in ids:
            raise FloeConfigError(
                f"entity.name={entity.id} is duplicated in config (entities[{ids[entity.id]}] and entities[{index}])",
                code="config_duplicate",
            )
        ids[entity.id] = index
    # catalog-less Iceberg tables are dropped; checked last so
    # configs rejected earlier keep their message. `_check_iceberg` resolved the catalog.
    for entity in config.entities:
        if entity.sink.accepted.format == "iceberg" and entity.sink.accepted.iceberg is None:
            raise fail(
                entity,
                "sink.accepted.format=iceberg requires sink.accepted.iceberg with a catalog in 0.8",
                code="config_missing_key",
            )
    check_paths(config)


def validate_config(config: RootConfig) -> None:
    """Validate the whole config."""
    check_placeholders(config)
    validate_domains(config)
    validate_entities(config)
