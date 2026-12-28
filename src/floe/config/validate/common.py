"""What the rules of several modules share: the error, the level's origin and the storage lookups."""

from floe.config.project import RootConfig
from floe.config.types import EntityConfig
from floe.errors import ErrorCode, FloeConfigError


def fail(entity: EntityConfig, message: str, *, code: ErrorCode) -> FloeConfigError:
    return fail_named(entity.name, message, code=code)


def fail_named(name: str, message: str, *, code: ErrorCode) -> FloeConfigError:
    return FloeConfigError(f"entity.name={name} {message}", code=code)


def level_source(entity: EntityConfig, levels: tuple[str, ...]) -> str:
    """What sets a level in `levels`: `policy.severity=<v>`, else the first `rule_severity` entry or predicate `severity` that does."""
    if entity.policy.severity in levels:
        return f"policy.severity={entity.policy.severity}"
    scopes = [("policy.rule_severity", entity.policy.rule_severity)] + [
        (f"schema.columns[name={c.name}].rule_severity", c.rule_severity) for c in entity.schema_.columns
    ]
    scopes += [
        (f"schema.checks[name={p.name}]", {"severity": p.severity}) for p in entity.schema_.checks or [] if p.severity
    ]
    return next(
        f"{where}.{rule}={level}"
        for where, found in scopes
        for rule, level in (found or {}).items()
        if level in levels and rule != "min_rows"
    )


def storage_ref(
    config: RootConfig,
    name: str | None,
    field: str,
    who: str,
) -> str:
    """`resolve_name` then `validate_reference`; `who` is the `entity.name=X ` prefix, empty for the report."""
    storages = config.storages
    if name is None:
        name = (storages and storages.default) or "local"
    if storages is None and name != "local":
        raise FloeConfigError(
            f"{who}{field} references unknown storage {name} (no storages block)",
            code="config_unknown_reference",
        )
    if storages and name not in {d.name for d in storages.definitions}:
        raise FloeConfigError(f"{who}{field} references unknown storage {name}", code="config_unknown_reference")
    return name


def storage_type(config: RootConfig, name: str) -> str:
    definitions = config.storages.definitions if config.storages else []
    return next((d.type for d in definitions if d.name == name), "local")
