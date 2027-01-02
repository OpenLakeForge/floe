from __future__ import annotations

import json
import os
import posixpath
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse, urlunparse

from .manifest_model import FloeManifest, ManifestEntity, ManifestExecution, ManifestRunnerDefinition, parse_manifest


def _is_remote_uri(path: str) -> bool:
    return path.startswith(("s3://", "gs://", "abfs://", "abfss://"))


def _fsspec_storage_options(uri: str) -> dict[str, Any]:
    """S3-compatible endpoint/path-style options, matching floe-core's env handling."""
    if not uri.startswith("s3://"):
        return {}
    options: dict[str, Any] = {}
    endpoint = os.environ.get("AWS_ENDPOINT_URL_S3") or os.environ.get("AWS_ENDPOINT_URL")
    if endpoint:
        options["client_kwargs"] = {"endpoint_url": endpoint}
    if os.environ.get("AWS_S3_FORCE_PATH_STYLE", "").strip().lower() in ("1", "true"):
        options["config_kwargs"] = {"s3": {"addressing_style": "path"}}
    return options


def _boto3_read_text(uri: str) -> str | None:
    """Read an ``s3://`` object with boto3, or return None to fall back to fsspec.

    s3fs cannot be installed next to floe-python (aiobotocore pins an older botocore), but
    boto3 always is. Same env handling as ``_fsspec_storage_options``, plus ``AWS_REGION``.
    """
    if not uri.startswith("s3://"):
        return None
    try:
        import boto3
        from botocore.config import Config
    except ImportError:
        return None
    options = _fsspec_storage_options(uri)
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or None
    client = boto3.client(
        "s3",
        region_name=region,
        config=Config(**options.get("config_kwargs", {})),
        **options.get("client_kwargs", {}),
    )
    bucket, _, key = uri[len("s3://") :].partition("/")
    return client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")


def _read_remote_text(uri: str) -> str:
    text = _boto3_read_text(uri)
    if text is not None:
        return text
    try:
        import fsspec
    except ImportError as exc:
        raise ImportError("reading remote manifest URIs requires fsspec; install it with: pip install fsspec") from exc
    with fsspec.open(uri, "r", encoding="utf-8", **_fsspec_storage_options(uri)) as f:
        return f.read()  # pyright: ignore[reportAttributeAccessIssue] -- stub types a glob result


def load_manifest(path: str | Path) -> FloeManifest:
    path_str = str(path)
    text = _read_remote_text(path_str) if _is_remote_uri(path_str) else Path(path).read_text(encoding="utf-8")
    payload = json.loads(text)
    if not isinstance(payload, dict):
        raise ValueError("manifest file must contain a JSON object")
    return parse_manifest(payload)


def manifest_from_config(
    config_path: str, profile_path: str | None = None, manifest_name: str | None = None
) -> dict[str, Any]:
    """The manifest `floe manifest generate` writes, built in memory; runs take `-c/-p`, not `--manifest`.

    The config (and profile) path must exist where the run happens; a `kubernetes_job` gets the files from here.
    """
    try:
        from floe import build_manifest
    except ImportError as exc:  # no `floe`, or the Rust `floe-python` that has no build_manifest
        raise ImportError("config_path= needs the Floe Python core: pip install 'dagster-floe[floe]'") from exc
    payload = build_manifest(config_path, profile_path, manifest_name=manifest_name)
    args = payload["execution"]["base_args"]
    at = args.index("--manifest")
    args[at : at + 2] = ["-c", config_path, *(["-p", profile_path] if profile_path else [])]
    return payload


def config_files(config_path: str, profile_path: str | None) -> list[Path]:
    """Every file that `floe run -c <config_path>` reads, the config first; [] without the Floe Python core."""
    try:
        from floe import build_manifest
        from floe.config.yaml import load_single_doc
    except ImportError:
        return []
    config = Path(config_path).resolve()  # floe resolves includes beside the target of a symlinked config
    listed = build_manifest(str(config), profile_path).get("config_files") or []  # absent for a config of one file
    files = [config, *(Path(os.path.normpath(config.parent / f["path"])) for f in listed)]
    root: Any = load_single_doc(config)
    env_file = (root.get("env") or {}).get("file")
    if env_file is not None:  # the manifest does not list it
        files.append(Path(os.path.normpath(config.parent / env_file)))
    return list(dict.fromkeys(files))


def load_manifest_source(
    manifest_path: str | None = None,
    config_path: str | None = None,
    profile_path: str | None = None,
    manifest_name: str | None = None,
) -> tuple[FloeManifest, str]:
    """The manifest and its resolved config URI, from `manifest_path` or from `config_path` (+ profile)."""
    if (manifest_path is None) == (config_path is None):
        raise ValueError("pass exactly one of manifest_path= or config_path=")
    if config_path is None:
        if profile_path is not None:
            raise ValueError("profile_path= needs config_path=; a manifest already carries its profile")
        if manifest_name is not None:
            raise ValueError("manifest_name= needs config_path=; a manifest already carries its name")
        assert manifest_path is not None  # the check above leaves exactly one of the two set
        manifest = load_manifest(manifest_path)
        return manifest, resolve_config_uri(manifest_path, manifest.config_uri)
    return parse_manifest(manifest_from_config(config_path, profile_path, manifest_name)), str(
        Path(config_path).resolve()
    )


def resolve_config_uri(manifest_path: str | Path, config_uri: str) -> str:
    if config_uri.startswith("local://"):
        return _local_uri_to_path(config_uri, manifest_path)
    if "://" in config_uri:
        return config_uri

    config_path = Path(config_uri)
    if config_path.is_absolute():
        return str(config_path)

    manifest_str = str(manifest_path)
    if _is_remote_uri(manifest_str):
        parsed = urlparse(manifest_str)
        new_path = posixpath.normpath(posixpath.join(posixpath.dirname(parsed.path), config_uri))
        return urlunparse(parsed._replace(path=new_path, params="", query="", fragment=""))

    base = Path(manifest_path).resolve().parent
    return str((base / config_path).resolve())


def render_execution_args(
    execution: ManifestExecution,
    config_uri: str,
    entity_name: str | None,
    run_id: str | None = None,
    manifest_uri: str | None = None,
) -> list[str]:
    args: list[str] = []
    args.extend(
        _render_token(
            token,
            config_uri=config_uri,
            entity_name=None,
            run_id=run_id,
            manifest_uri=manifest_uri,
        )
        for token in execution.base_args
    )
    if entity_name is not None:
        args.extend(
            _render_token(
                token,
                config_uri=config_uri,
                entity_name=entity_name,
                run_id=run_id,
                manifest_uri=manifest_uri,
            )
            for token in execution.per_entity_args
        )
    return args


def _ident(value: str) -> str:
    """`floe.iceberg.sink.catalog_ident`: how a run names the catalog, namespace and table it writes."""
    out = "".join(c.lower() if c.isascii() and (c.isalnum() or c in "_-") else "_" for c in value)
    return out.strip("_") or "default"


def entity_table(manifest: FloeManifest, entity: ManifestEntity) -> str | None:
    """`catalog.namespace.table` an Iceberg entity writes, resolved as the run resolves it."""
    if entity.iceberg is None:
        return None
    catalog = entity.iceberg.get("catalog") or (manifest.catalogs or {}).get("default")
    if not catalog:
        return None
    namespace = entity.iceberg.get("namespace") or entity.domain or "default"
    definitions = (manifest.catalogs or {}).get("definitions") or []
    config = next((d.get("type_config") or {} for d in definitions if d.get("name") == catalog), {})
    if config.get("type") == "glue":  # the run writes the Glue database; the namespace only names the location
        scope = entity.iceberg.get("namespace") or entity.domain or ""  # what `{domain}` stands for
        namespace = (config.get("database") or namespace).replace("{domain}", _ident(scope))
    table = entity.iceberg.get("table") or entity.asset_key[-1]  # the run's unqualified name
    return ".".join(_ident(part) for part in (catalog, namespace, table))


def resolve_entity_runner(manifest: FloeManifest, entity: ManifestEntity) -> ManifestRunnerDefinition:
    runner_name = entity.runner or manifest.runners.default
    definition = manifest.runners.definitions.get(runner_name)
    if definition is None:
        raise ValueError(f"runner '{runner_name}' not found in runners.definitions")
    return definition


def _render_token(
    token: str,
    *,
    config_uri: str,
    entity_name: str | None,
    run_id: str | None,
    manifest_uri: str | None = None,
) -> str:
    rendered = token.replace("{config_uri}", config_uri)
    if manifest_uri is not None:
        rendered = rendered.replace("{manifest_uri}", manifest_uri)
    if entity_name is not None:
        rendered = rendered.replace("{entity_name}", entity_name)
    if run_id is not None:
        rendered = rendered.replace("{run_id}", run_id)
    return rendered


def _local_uri_to_path(local_uri: str, manifest_path: str | Path | None = None) -> str:
    raw_path = unquote(local_uri[len("local://") :])
    local_path = Path(raw_path)
    if local_path.is_absolute():
        return str(local_path)
    if manifest_path is not None:
        base = Path(manifest_path).resolve().parent
        return str((base / local_path).resolve())
    return str(local_path.resolve())
