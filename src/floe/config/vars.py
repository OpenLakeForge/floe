"""Variable resolution, ported from `config/template.rs`, `config/parse.rs` (`extract_raw_env_vars`) and `vars/resolve.rs`."""

from collections.abc import Mapping
from contextlib import suppress
from pathlib import Path

from floe.config.yaml import load_yaml, yaml_hash, yaml_string
from floe.errors import FloeConfigError, FloeError
from floe.storage.paths import normalize_local_path


def resolve_local_path(config_dir: Path, raw: str) -> Path:
    return normalize_local_path(config_dir / raw)


def string_map(value: object, ctx: str) -> dict[str, str]:
    return {
        yaml_string(k, ctx): yaml_string(v, ctx)
        for k, v in yaml_hash(value, ctx).items()
    }


def replace_placeholders(
    value: str, variables: Mapping[str, str], field: str, entity: str | None = None
) -> str:
    prefix = f"entity.name={entity} " if entity is not None else ""
    result: list[str] = []
    rest = value
    while (start := rest.find("{{")) != -1:
        result.append(rest[:start])
        rest = rest[start + 2 :]
        end = rest.find("}}")
        if end == -1:
            raise FloeConfigError(
                f"{prefix}{field} missing closing '}}'", code="config_invalid_value"
            )
        key = rest[:end].strip()
        if not key:
            raise FloeConfigError(
                f"{prefix}{field} empty placeholder", code="config_invalid_value"
            )
        if key not in variables:
            raise FloeConfigError(
                f"{prefix}{field} references unknown variable {key}",
                code="config_unknown_reference",
            )
        result.append(variables[key])
        rest = rest[end + 2 :]
    return "".join(result) + rest


def _as_written(variables: Mapping[str, str], source: str) -> dict[str, str]:
    """Config variables are used as written, so a `${KEY}` in one would reach a field literally."""
    for key, value in variables.items():
        if "${" in value:
            raise FloeConfigError(
                f"{source}.{key} contains '${{': {source} values are used as written; "
                "${KEY} expands only in profile variables",
                code="config_invalid_value",
            )
    return dict(variables)


def build_env_vars(
    config_dir: Path,
    env_file: str | None,
    env_vars: Mapping[str, str],
    profile_vars: Mapping[str, str],
) -> dict[str, str]:
    merged = dict(profile_vars)
    if env_file is not None:
        path = resolve_local_path(config_dir, env_file)
        docs = load_yaml(path)
        if not docs:
            raise FloeConfigError(
                f"env file {path} is empty", code="config_invalid_value"
            )
        merged |= _as_written(string_map(docs[0], "env.file"), "env.file")
    return merged | _as_written(env_vars, "env.vars")


def config_env_sources(path: Path) -> tuple[dict[str, str], dict[str, str]]:
    """The config's variables per source: `(env.file, env.vars)`."""
    from_file: dict[str, str] = {}
    from_vars: dict[str, str] = {}
    with suppress(FloeError):
        docs = load_yaml(path)
        root = yaml_hash(docs[0], "root") if docs else {}
        env = yaml_hash(root.get("env"), "env")
        with suppress(FloeError, IndexError):
            file = resolve_local_path(
                path.parent, yaml_string(env.get("file"), "env.file")
            )
            for k, v in yaml_hash(load_yaml(file)[0], "env.file").items():
                if isinstance(k, str) and isinstance(v, str):
                    from_file[k] = v
        with suppress(FloeError, KeyError):
            from_vars = string_map(env["vars"], "env.vars")
    return from_file, from_vars


def extract_config_env_vars(path: Path) -> dict[str, str]:
    from_file, from_vars = config_env_sources(path)
    return from_file | from_vars


def resolve_vars(
    profile: Mapping[str, str], cli: Mapping[str, str], config: Mapping[str, str]
) -> dict[str, str]:
    raw = dict(profile) | dict(cli) | dict(config)
    resolved: dict[str, str] = {}
    in_progress: list[str] = []

    def expand_key(key: str, depth: int) -> str:
        if key in resolved:
            return resolved[key]
        if depth > 32:
            raise FloeConfigError(
                f"variable expansion exceeded maximum depth (32); "
                f'check for deeply nested or circular references near "${{{key}}}"',
                code="config_invalid_value",
            )
        if key in in_progress:
            chain = " -> ".join([*in_progress, key])
            raise FloeConfigError(
                f"circular variable reference detected: {chain}",
                code="config_invalid_value",
            )
        if key not in raw:
            raise FloeConfigError(
                f'variable "${{{key}}}" is referenced but not defined',
                code="config_unknown_reference",
            )
        in_progress.append(key)
        resolved[key] = expand_value(key, depth + 1)
        in_progress.pop()
        return resolved[key]

    def expand_value(owner: str, depth: int) -> str:
        value = rest = raw[owner]
        result: list[str] = []
        while (start := rest.find("${")) != -1:
            result.append(rest[:start])
            rest = rest[start + 2 :]
            end = rest.find("}")
            if end == -1:
                quoted = repr(value)
                raise FloeConfigError(
                    f'variable "{owner}": unclosed placeholder in value {quoted}',
                    code="config_invalid_value",
                )
            ref = rest[:end].strip()
            if not ref:
                raise FloeConfigError(
                    f'variable "{owner}": empty placeholder ${{}}',
                    code="config_invalid_value",
                )
            result.append(expand_key(ref, depth))
            rest = rest[end + 1 :]
        return "".join(result) + rest

    for key in raw:
        expand_key(key, 0)
    return resolved
