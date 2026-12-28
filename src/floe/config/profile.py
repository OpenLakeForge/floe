"""Environment profiles, ported from `profile/parse.rs` and `profile/validate.rs`."""

import math
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath
from typing import cast

from floe.config.parse import parse_config
from floe.config.project import LineageConfig, ReportConfig, RootConfig, parse_lineage
from floe.config.storage import (
    CatalogsConfig,
    StoragesConfig,
    parse_catalogs,
    parse_storages,
)
from floe.config.types import EntityConfig, EntityStateConfig
from floe.config.validate import check_lineage
from floe.config.vars import extract_config_env_vars, resolve_vars, string_map
from floe.config.yaml import (
    load_yaml,
    merge_yaml,
    parse_yaml,
    validate_known_keys,
    yaml_array,
    yaml_hash,
    yaml_string,
)
from floe.errors import NOT_SUPPORTED, FloeConfigError, FloeIoError
from floe.storage.paths import REMOTE_URIS
from floe.storage.resolve import read_object

Hash = dict[object, object]
Reader = Callable[[Hash, str, str], object]

API_VERSION = "floe/v1"
KIND = "EnvironmentProfile"
RUNNERS = ("local", "kubernetes_job", "databricks_job")
CONTRACT = {
    "kubernetes_job": ("image", "namespace"),
    "databricks_job": (
        *("workspace_url", "existing_cluster_id", "config_uri", "python_file_uri"),
        "auth.service_principal_oauth_ref",
    ),
}


@dataclass(frozen=True)
class ProfileReport:
    """Where every run report goes; a project's `report.path` only nests under `prefix`."""

    storage: str
    prefix: str | None


@dataclass(frozen=True)
class ProfileState:
    """Where every entity's incremental state goes, at `<prefix>/<tail>`."""

    storage: str
    prefix: str | None


@dataclass(frozen=True)
class ProfileConfig:
    name: str
    # `type` and every field, None when unset; then a kubernetes_job's pass-through keys
    runner: dict[str, object]
    variables: dict[str, str]
    catalogs: CatalogsConfig | None
    storages: StoragesConfig | None
    lineage: LineageConfig | None
    orchestration: dict[str, object] | None = None  # its set fields only
    runners: dict[str, dict[str, object]] | None = None
    report: ProfileReport | None = None
    state: ProfileState | None = None


def _string(hash: Hash, key: str, ctx: str, required: bool = False) -> str | None:
    if key not in hash:
        if required:
            raise FloeConfigError(f"{ctx}.{key} is required", code="config_missing_key")
        return None
    return yaml_string(hash[key], f"{ctx}.{key}")


def _strings(hash: Hash, key: str, ctx: str) -> list[str] | None:
    if key not in hash:
        return None
    items = yaml_array(hash[key], f"{ctx}.{key}")
    return [yaml_string(item, f"{ctx}.{key}[]") for item in items]


def _command(hash: Hash, key: str, ctx: str) -> str | list[str] | None:
    """A string, or a list as the manifest and the connectors take it."""
    if isinstance(hash.get(key), list):
        return _strings(hash, key, ctx)
    return _string(hash, key, ctx)


def _u64(hash: Hash, key: str, ctx: str) -> int | None:
    if key not in hash:
        return None
    value = hash[key]
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise FloeConfigError(f"{ctx}.{key} must be a non-negative integer", code="config_invalid_value")
    return value


def _map(hash: Hash, key: str, ctx: str) -> dict[str, str] | None:
    return string_map(hash[key], f"{ctx}.{key}") if key in hash else None


def _secrets(hash: Hash, key: str, ctx: str) -> list[dict[str, str | None]] | None:
    if key not in hash:
        return None
    where = f"{ctx}.{key}[]"
    secrets: list[dict[str, str | None]] = []
    for item in yaml_array(hash[key], f"{ctx}.{key}"):
        secret = yaml_hash(item, where)
        validate_known_keys(secret, where, ("name", "secret_name", "key"))
        fields = ("name", "secret_name", "key")
        secrets.append({f: _string(secret, f, where, True) for f in fields})
    return secrets


def _resources(hash: Hash, key: str, ctx: str, per_domain: bool = False) -> dict[str, object] | None:
    if key not in hash:
        return None
    where = f"{ctx}.{key}"
    resources = yaml_hash(hash[key], where)
    validate_known_keys(resources, where, ("cpu", "memory_mb", "cpu_limit", "memory_limit_mb"))
    cpu = _string(resources, "cpu", where)
    read: dict[str, object] = {
        "cpu": cpu,
        "memory_mb": _u64(resources, "memory_mb", where),
    }
    if per_domain and read["memory_mb"] == 0:  # the manifest schema requires >= 1
        raise FloeConfigError(f"{where}.memory_mb: must be >= 1", code="config_invalid_value")
    memory_limit = _u64(resources, "memory_limit_mb", where)
    if memory_limit == 0:  # the schemas require >= 1
        raise FloeConfigError(f"{where}.memory_limit_mb: must be >= 1", code="config_invalid_value")
    limits = {  # the limits are Python-only: carried only when set, so manifests without limits stay identical
        "cpu_limit": _string(resources, "cpu_limit", where),
        "memory_limit_mb": memory_limit,
    }
    return read | {k: v for k, v in limits.items() if v is not None}


def _keyed_resources(hash: Hash, key: str, ctx: str) -> dict[str, object] | None:
    """`domain_resources` or `job_resources`: resources by domain or orchestrator job name."""
    if key not in hash:
        return None
    where = f"{ctx}.{key}"
    by_name = yaml_hash(hash[key], where)
    validate_known_keys(by_name, where, by_name.keys())  # every key must be a string
    return {str(name): _resources(by_name, str(name), where, per_domain=True) for name in by_name}


def _job_scope(hash: Hash, key: str, ctx: str) -> str | None:
    scope = _string(hash, key, ctx)
    if scope not in (None, "entity", "domain"):
        raise FloeConfigError(
            f'{ctx}.{key}: expected "entity" or "domain", got "{scope}"',
            code="config_invalid_value",
        )
    return scope


def _str_keyed(value: object, where: str) -> dict[str, object]:
    hash = yaml_hash(value, where)
    validate_known_keys(hash, where, hash.keys())  # every key must be a string
    return cast(dict[str, object], hash)


def _auth(hash: Hash, key: str, ctx: str) -> dict[str, str | None] | None:
    if key not in hash:
        return None
    where = f"{ctx}.{key}"
    auth = yaml_hash(hash[key], where)
    validate_known_keys(auth, where, ("service_principal_oauth_ref",))
    ref = _string(auth, "service_principal_oauth_ref", where)
    return {"service_principal_oauth_ref": ref}


# The runner fields are read in this order, so the first malformed one is the one reported.
_RUNNER_FIELDS: tuple[tuple[str, Reader], ...] = (
    ("command", _command),
    ("args", _strings),
    ("timeout_seconds", _u64),
    ("ttl_seconds_after_finished", _u64),
    ("poll_interval_seconds", _u64),
    ("secrets", _secrets),
    ("image", _string),
    ("namespace", _string),
    ("service_account", _string),
    ("resources", _resources),
    ("env", _map),
    ("workspace_url", _string),
    ("existing_cluster_id", _string),
    ("config_uri", _string),
    ("python_file_uri", _string),
    ("job_name", _string),
    ("auth", _auth),
    ("env_parameters", _map),
    ("job_scope", _job_scope),
    ("domain_resources", _keyed_resources),
    ("job_resources", _keyed_resources),
)
# The pod options a kubernetes_job carries to its orchestrator, which type-checks and applies them. Any other
# key would reach no one, so it is refused. A non-k8s runner accepts and ignores them, so a profile copied
# from a kubernetes_job keeps loading.
_POD_OPTIONS = (
    *("labels", "annotations", "image_pull_policy", "security_context"),
    *("node_selector", "tolerations", "backoff_limit", "env_from"),
)


def _json(value: object, where: str) -> object:
    """A pass-through value as written, once JSON can carry it: string mapping keys, finite numbers."""
    if isinstance(value, dict):
        hash = _str_keyed(cast(object, value), where)
        return {k: _json(v, f"{where}.{k}") for k, v in hash.items()}
    if isinstance(value, list):
        return [_json(v, f"{where}[]") for v in cast(list[object], value)]
    if isinstance(value, float) and not math.isfinite(value):
        raise FloeConfigError(f"{where} must be a finite number", code="config_invalid_value")
    return value


def _runner(value: object) -> dict[str, object]:
    ctx = "profile.execution.runner"
    hash = yaml_hash(value, ctx)
    known = ("type", *(name for name, _ in _RUNNER_FIELDS))
    validate_known_keys(hash, ctx, (*known, *_POD_OPTIONS))
    read: dict[str, object] = {"type": _string(hash, "type", ctx, True)}
    for name, reader in _RUNNER_FIELDS:
        read[name] = reader(hash, name, ctx)
    if hash.get("type") == "kubernetes_job":
        read |= {str(k): _json(v, f"{ctx}.{k}") for k, v in hash.items() if k in _POD_OPTIONS}
    return read


def _orchestration(value: object) -> dict[str, object]:
    ctx = "profile.execution.orchestration"
    hash = yaml_hash(value, ctx)
    validate_known_keys(hash, ctx, ("max_concurrent_entities", "strategy"))
    max_concurrent = _u64(hash, "max_concurrent_entities", ctx)
    if max_concurrent == 0:
        raise FloeConfigError(f"{ctx}.max_concurrent_entities: must be >= 1", code="config_invalid_value")
    strategy = _string(hash, "strategy", ctx)
    if strategy not in (None, "sequential", "parallel"):
        raise FloeConfigError(
            f'{ctx}.strategy: expected "sequential" or "parallel", got "{strategy}"',
            code="config_invalid_value",
        )
    read = {"max_concurrent_entities": max_concurrent, "strategy": strategy}
    return {k: v for k, v in read.items() if v is not None}


def _metadata(value: object) -> str:
    ctx = "profile.metadata"
    hash = yaml_hash(value, ctx)
    validate_known_keys(hash, ctx, ("name", "description", "env", "tags"))
    name = _string(hash, "name", ctx, True)
    _string(hash, "description", ctx)
    _string(hash, "env", ctx)
    _strings(hash, "tags", ctx)
    assert name is not None  # `required` raised otherwise
    return name


def _validation(value: object) -> None:
    ctx = "profile.validation"
    hash = yaml_hash(value, ctx)
    if "strict" in hash:
        raise FloeConfigError(f"{ctx}.strict {NOT_SUPPORTED}", code="config_not_supported")
    validate_known_keys(hash, ctx, ())


def _report(value: object) -> ProfileReport:
    ctx = "profile.report"
    hash = yaml_hash(value, ctx)
    validate_known_keys(hash, ctx, ("storage", "prefix"))
    storage = _string(hash, "storage", ctx, True)
    assert storage is not None  # `required` raised otherwise
    return ProfileReport(storage, _string(hash, "prefix", ctx))


def _state(value: object) -> ProfileState:
    ctx = "profile.state"
    hash = yaml_hash(value, ctx)
    validate_known_keys(hash, ctx, ("storage", "prefix"))
    storage = _string(hash, "storage", ctx, True)
    assert storage is not None  # `required` raised otherwise
    if not storage.strip():
        raise FloeConfigError(f"{ctx}.storage must not be empty", code="config_invalid_value")
    return ProfileState(storage, _string(hash, "prefix", ctx))


def _parse_doc(doc: object) -> ProfileConfig:
    root = yaml_hash(doc, "profile")
    validate_known_keys(
        root,
        "profile",
        (
            *("apiVersion", "kind", "metadata", "execution", "variables"),
            *("catalogs", "storages", "lineage", "validation", "report", "state"),
        ),
    )
    for key, expected in (("apiVersion", API_VERSION), ("kind", KIND)):
        got = _string(root, key, "profile", True)
        if got != expected:
            raise FloeConfigError(
                f'profile.{key}: expected "{expected}", got "{got}"',
                code="config_invalid_value",
            )
    if "metadata" not in root:
        raise FloeConfigError("profile.metadata is required", code="config_missing_key")
    name = _metadata(root["metadata"])
    runner: dict[str, object] = {}
    orchestration = None
    runners: dict[str, dict[str, object]] = {}
    if "execution" in root:
        ctx = "profile.execution"
        execution = yaml_hash(root["execution"], ctx)
        validate_known_keys(execution, ctx, ("runner", "runners", "orchestration"))
        if "runner" not in execution:
            raise FloeConfigError(f"{ctx}.runner is required", code="config_missing_key")
        runner = _runner(execution["runner"])
        if "runners" in execution:
            named = yaml_hash(execution["runners"], f"{ctx}.runners")
            for key, value in named.items():
                runner_name = yaml_string(key, f"{ctx}.runners name")
                if not runner_name.strip() or runner_name in ("default", "local"):
                    raise FloeConfigError(
                        f"{ctx}.runners: invalid runner name {runner_name!r}",
                        code="config_invalid_value",
                    )
                runners[runner_name] = _runner(merge_yaml(execution["runner"], value))
        if "orchestration" in execution:
            orchestration = _orchestration(execution["orchestration"])
    variables = string_map(root["variables"], "profile.variables") if "variables" in root else {}
    catalogs = parse_catalogs(root["catalogs"], "profile.catalogs") if "catalogs" in root else None
    storages = parse_storages(root["storages"]) if "storages" in root else None
    lineage = parse_lineage(root["lineage"]) if "lineage" in root else None
    if "validation" in root:
        _validation(root["validation"])
    report = _report(root["report"]) if "report" in root else None
    state = _state(root["state"]) if "state" in root else None
    return ProfileConfig(
        name,
        runner,
        variables,
        catalogs,
        storages,
        lineage,
        orchestration=orchestration,
        runners=runners,
        report=report,
        state=state,
    )


def _malformed(value: str) -> str | None:
    """The first `${}` or unclosed `${` in `value`; well-formed references are left to `resolve_vars`."""
    rest = value
    while (start := rest.find("${")) != -1:
        rest = rest[start + 2 :]
        end = rest.find("}")
        if end == -1:
            return f"${{... (unclosed placeholder in: {value!r})}}"[:120]
        if not rest[:end].strip():
            return "${} (empty placeholder)"
        rest = rest[end + 1 :]
    return None


def _check_catalogs(catalogs: CatalogsConfig) -> None:
    ctx = "profile.catalogs"
    if not catalogs.definitions:
        raise FloeConfigError(f"{ctx}.definitions must not be empty", code="config_invalid_value")
    seen: set[str] = set()
    for d in catalogs.definitions:
        if not d.name.strip():
            raise FloeConfigError(f"{ctx}.definitions.name must not be empty", code="config_invalid_value")
        if d.name in seen:
            raise FloeConfigError(
                f"{ctx}.definitions name={d.name} is duplicated",
                code="config_duplicate",
            )
        seen.add(d.name)
    if catalogs.default is not None and catalogs.default not in seen:
        raise FloeConfigError(
            f"{ctx}.default={catalogs.default} does not match any definition",
            code="config_unknown_reference",
        )


def _check_storages(storages: StoragesConfig) -> None:
    ctx = "profile.storages"
    if not storages.definitions:
        raise FloeConfigError(f"{ctx}.definitions must not be empty", code="config_invalid_value")
    seen: set[str] = set()
    for d in storages.definitions:
        if not d.name.strip():
            raise FloeConfigError(f"{ctx}.definitions.name must not be empty", code="config_invalid_value")
        if d.name in seen:
            raise FloeConfigError(
                f"{ctx}.definitions name={d.name} is duplicated",
                code="config_duplicate",
            )
        seen.add(d.name)
        if d.type not in ("local", "s3", "adls", "gcs"):
            raise FloeConfigError(
                f"{ctx}.definitions name={d.name} type={d.type} is unsupported (allowed: local, s3, adls, gcs)",
                code="config_invalid_value",
            )
        if d.type == "local" and d.prefix is not None:
            raise FloeConfigError(
                f"{ctx}.definitions name={d.name} prefix is not supported on local storage; put it in the path",
                code="config_invalid_value",
            )
        fields = {"s3": ("bucket", "region"), "adls": ("account", "container"), "gcs": ("bucket",)}.get(d.type, ())
        for field in fields:
            if getattr(d, field) is None:
                raise FloeConfigError(
                    f"{ctx}.definitions name={d.name} requires {field} for type {d.type}",
                    code="config_missing_key",
                )
    if storages.default is None:
        raise FloeConfigError(f"{ctx}.default is required when storages is set", code="config_missing_key")
    if storages.default not in seen:
        raise FloeConfigError(
            f"{ctx}.default={storages.default} does not match any definition",
            code="config_unknown_reference",
        )


def validate_profile(profile: ProfileConfig) -> None:
    ctx = "profile.execution.runner"
    if not profile.name.strip():
        raise FloeConfigError("profile.metadata.name must not be empty", code="config_invalid_value")
    if profile.runner:
        kind = profile.runner["type"]
        if kind not in RUNNERS:
            raise FloeConfigError(
                f'{ctx}.type: unknown runner "{kind}"; known runners: {", ".join(RUNNERS)}',
                code="config_invalid_value",
            )
        for field in CONTRACT.get(kind, ()):
            key, _, sub = field.partition(".")
            value = profile.runner.get(key)
            if sub and isinstance(value, dict):
                value = cast(dict[str, object], value).get(sub)
            if not isinstance(value, str) or not value.strip():
                raise FloeConfigError(f"{ctx}.{field} is required for {kind}", code="config_missing_key")
    for name, runner in (profile.runners or {}).items():
        validate_profile(ProfileConfig(name, runner, {}, None, None, None))
    for key, value in profile.variables.items():
        if (placeholder := _malformed(value)) is not None:
            raise FloeConfigError(
                f'profile variable "{key}" contains malformed placeholder: {placeholder}',
                code="config_invalid_value",
            )
    if profile.catalogs is not None:
        _check_catalogs(profile.catalogs)
    if profile.storages is not None:
        _check_storages(profile.storages)
    if profile.lineage is not None:
        check_lineage(profile.lineage, "profile.lineage")


def entity_workers(orchestration: Mapping[str, object] | None) -> int:
    """How many entities a run may run at once: 1 unless `strategy` is `parallel`, then `max_concurrent_entities` or `min(4, cpus)`."""
    if not orchestration or orchestration.get("strategy") != "parallel":
        return 1
    limit = orchestration.get("max_concurrent_entities")
    return limit if isinstance(limit, int) else min(4, os.cpu_count() or 1)


def validate_runners(config: RootConfig, profile: ProfileConfig | None) -> None:
    default = "default" if profile and profile.runner.get("type") not in (None, "local") else "local"
    declared = {default, *((profile.runners or {}) if profile else {})}
    for entity in config.entities:
        if entity.runner is not None and entity.runner not in declared:
            available = ", ".join(sorted(declared))
            raise FloeConfigError(
                f"entity {entity.id} runner {entity.runner!r} is not declared; available: {available}",
                code="config_unknown_reference",
            )


def _report_under(report: ReportConfig, fixed: ProfileReport) -> ReportConfig:
    if report.storage not in (None, fixed.storage):
        raise FloeConfigError(
            f"report.storage={report.storage} differs from the profile's report.storage={fixed.storage}",
            code="config_conflict",
        )
    # Windows path rules split on `/` and `\` and see drives, so they also cover POSIX paths
    path = PureWindowsPath(report.path)
    if "://" in report.path or path.anchor or ".." in path.parts:
        raise FloeConfigError(
            f"report.path must be a relative path under the profile's report prefix (got {report.path})",
            code="config_invalid_value",
        )
    path = "/".join(p for p in ((fixed.prefix or "").rstrip("/"), report.path) if p)
    return report.model_copy(update={"path": path, "storage": fixed.storage})


def state_ident(entity: EntityConfig) -> str:
    """`<domain>/<name>`, or just the name, which an entity's default state file lives under."""
    return f"{entity.domain}/{entity.name}" if entity.domain and entity.id != entity.name else entity.name


def _state_under(entity: EntityConfig, fixed: ProfileState) -> EntityConfig:
    custom = entity.state.path if entity.state else None
    if custom is not None and not custom.strip():
        raise FloeConfigError(
            f"entity.name={entity.name} entity.state.path must not be empty", code="config_invalid_value"
        )
    # Windows path rules split on `/` and `\` and see drives, so they also cover POSIX paths
    path = PureWindowsPath(custom or "")
    if custom and ("://" in custom or path.anchor or ".." in path.parts):
        raise FloeConfigError(
            f"entity.name={entity.name} entity.state.path must be a relative path under the profile's state prefix (got {custom})",
            code="config_invalid_value",
        )
    # `.floe/` keeps the file out of a source listing when the prefix lands under the source
    tail = custom or f".floe/state/{state_ident(entity)}/state.json"
    joined = "/".join(p for p in ((fixed.prefix or "").rstrip("/"), tail) if p)
    return entity.model_copy(update={"state": EntityStateConfig(path=joined, storage=fixed.storage)})


def apply_profile(config: RootConfig, profile: ProfileConfig) -> RootConfig:
    blocks = {
        "catalogs": profile.catalogs,
        "storages": profile.storages,
        "lineage": profile.lineage,
        "entity_workers": entity_workers(profile.orchestration),
        "report": profile.report and _report_under(config.report, profile.report),
    }
    update: dict[str, object] = {k: v for k, v in blocks.items() if v is not None}
    if profile.state:
        update["entities"] = [_state_under(e, profile.state) for e in config.entities]
    return config.model_copy(update=update)


def load_config_with_profile(path: Path, profile: ProfileConfig | None) -> RootConfig:
    """The config as every entry point sees it: the profile's variables, with their `${VAR}` references
    resolved against the config's own variables, fill its placeholders, then the profile's blocks apply."""
    if profile is None:
        return parse_config(path, {})
    variables = resolve_vars(profile.variables, {}, extract_config_env_vars(path))
    return apply_profile(parse_config(path, variables), profile)


def real_path(path: str | Path) -> Path:
    """A config or profile file with its symlinks resolved: relative paths start at the target, not at the link."""
    if str(path).startswith("s3://"):
        raise FloeConfigError(
            f"{path}: a config must be a local path; download it first",
            code="config_invalid_value",
        )
    try:
        return Path(os.path.realpath(path, strict=True))
    except OSError as e:
        raise FloeIoError(f"{e.strerror} (os error {e.errno})", code="io_read_error") from e


def load_project(
    path: str | Path, profile: ProfileConfig | None, *, check_runners: bool = True
) -> tuple[Path, RootConfig]:
    """The config's real path and the config, for the CLI and the Python API alike."""
    real = real_path(path)
    root = load_config_with_profile(real, profile)
    if check_runners:
        validate_runners(root, profile)
    return real, root


ENV_PREFIX = "env:"


def read_env_profile(location: str) -> str:
    """`env:NAME`: the profile YAML held in environment variable `NAME`."""
    name = location.removeprefix(ENV_PREFIX)
    if not (text := os.environ.get(name, "")).strip():
        raise FloeConfigError(
            f"profile environment variable {name} is unset or empty",
            code="config_unknown_reference",
        )
    return text


def _docs(location: str | Path) -> list[object]:
    if isinstance(location, str) and location.startswith(ENV_PREFIX):
        return parse_yaml(read_env_profile(location))
    if isinstance(location, Path) or not location.startswith(REMOTE_URIS):
        return load_yaml(Path(location))
    try:
        return parse_yaml(read_object(location, "profile").decode())
    except UnicodeDecodeError as e:
        raise FloeIoError("stream did not contain valid UTF-8", code="io_read_error") from e


def _project_floe() -> Path | None:
    """The nearest ancestor of the cwd (itself included) holding a `.floe/` directory."""
    cwd = Path.cwd()
    return next((d / ".floe" for d in (cwd, *cwd.parents) if (d / ".floe").is_dir()), None)


def _profile_dirs() -> list[Path]:
    """The project's `.floe/profiles`, then the user's."""
    project = _project_floe()
    user = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    return [*([project / "profiles"] if project else []), user / "floe" / "profiles"]


def active_profile() -> tuple[str, str] | None:
    """`(profile, source)` from `FLOE_PROFILE`, else the name in `<project>/.floe/active`.

    An empty `FLOE_PROFILE` means no profile at all (the connectors set it).
    """
    if (env := os.environ.get("FLOE_PROFILE")) is not None:
        return (env, "FLOE_PROFILE") if env else None
    project = _project_floe()
    name = (project / "active").read_text().strip() if project and (project / "active").is_file() else ""
    return (name, ".floe/active") if name else None


def list_profiles() -> list[tuple[str, Path]]:
    """Every `(name, file)` in the project then the user directory."""
    return [
        (f.stem, f)
        for d in _profile_dirs()
        if d.is_dir()
        for f in sorted([*d.glob("*.yml"), *d.glob("*.yaml")])
        if f.is_file()
    ]


def use_profile(name: str | None) -> None:
    """Make `name` the project's active profile; `None` clears it."""
    floe_dir = _project_floe() or Path.cwd() / ".floe"
    if name is None:
        (floe_dir / "active").unlink(missing_ok=True)
        return
    named_profile(name)  # only a name that resolves in the profile directories
    floe_dir.mkdir(exist_ok=True)
    (floe_dir / "active").write_text(f"{name}\n")
    if not (floe_dir / ".gitignore").exists():
        (floe_dir / ".gitignore").write_text("active\n")


def resolve_profile(location: str | None) -> str | None:
    """A bare `-p NAME` becomes its profile file; a URI, `env:NAME` or an existing file is unchanged."""
    if (
        not location
        or location.startswith((*REMOTE_URIS, ENV_PREFIX))
        or os.path.isfile(location)
        or "/" in location
        or "\\" in location
        or location.endswith((".yml", ".yaml"))
    ):
        return location
    return named_profile(location)


def named_profile(name: str) -> str:
    """The file of profile `name` in the project, then the user directory; never a cwd file."""
    if "/" in name or "\\" in name or name.endswith((".yml", ".yaml")) or name.startswith(ENV_PREFIX):
        raise FloeConfigError(
            f"{name} is not a profile name; use a name from `floe profile list`",
            code="config_invalid_value",
        )
    location = name
    dirs = _profile_dirs()
    found = [d / f"{location}{x}" for d in dirs for x in (".yml", ".yaml") if (d / f"{location}{x}").is_file()]
    if len(found) == 1:
        return str(found[0])
    if found:
        raise FloeConfigError(
            f"profile {location} is ambiguous: {' and '.join(map(str, found))}",
            code="config_invalid_value",
        )
    names = sorted({f.stem for d in dirs if d.is_dir() for f in d.glob("*.y*ml")})
    raise FloeConfigError(
        f"profile not found: {location} (searched {', '.join(map(str, dirs))}; available: {', '.join(names) or 'none'})",
        code="config_unknown_reference",
    )


def parse_profile(location: str | Path) -> ProfileConfig:
    docs = _docs(location)
    if not docs:
        raise FloeConfigError("profile YAML is empty", code="config_invalid_yaml")
    if len(docs) > 1:
        raise FloeConfigError(
            "profile YAML contains multiple documents; expected one",
            code="config_invalid_yaml",
        )
    profile = _parse_doc(docs[0])
    validate_profile(profile)
    return profile


def open_profile(location: str | None) -> ProfileConfig | None:
    """The profile at `-p`: a file (through its symlinks), a remote URI or `env:NAME`."""
    if not location:
        return None
    return parse_profile(location if location.startswith((*REMOTE_URIS, ENV_PREFIX)) else real_path(location))
