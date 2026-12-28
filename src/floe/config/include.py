"""Include assembly, ported from `config/parse.rs` (`assemble_includes`)."""

import os
from pathlib import Path
from typing import cast

from floe.config.project import Hash, IncludeOrigins, at_file, supports_v0_3
from floe.config.vars import resolve_local_path
from floe.config.yaml import (
    get_string,
    get_value,
    load_single_doc,
    opt_string,
    validate_known_keys,
    yaml_array,
    yaml_hash,
    yaml_string,
)
from floe.errors import FloeConfigError
from floe.glob import Pattern, glob

Included = list[tuple[object, Path]]  # each loaded domain or entity, with its file


def glob_base(directory: Path) -> str:
    """Escaping would turn a Windows verbatim prefix's `?` into `[?]`."""
    text = str(directory)
    if text.startswith("\\\\?\\UNC\\"):
        text = "\\\\" + text[8:]
    else:
        text = text.removeprefix("\\\\?\\")
    return Pattern.escape(text)


def _entity_files(domain: Hash, domain_file: Path) -> list[Path]:
    """Its `entities` glob if the domain file sets one, else its sibling `*.yml` files."""
    directory = domain_file.parent
    if "entities" not in domain:
        files = [p for p in directory.iterdir() if p.suffix == ".yml"]
    else:
        pattern = yaml_string(domain.pop("entities"), "domains.entities")
        files = [Path(m) for m in glob(os.path.join(glob_base(directory), pattern))]
        if not files:
            raise FloeConfigError(
                f"domains.entities pattern {pattern!r} matched no file",
                code="config_invalid_value",
            )
    return sorted(p for p in files if p.resolve() != domain_file.resolve())


def _include_sources(root: Hash, include: Hash, config_dir: Path, config_files: list[Path]) -> Path | None:
    """Splice the `sources` of the `include.sources` file into `root`; its path, None without one."""
    if "sources" not in include:
        return None
    if "sources" in root:
        raise FloeConfigError(
            "root.sources and include.sources are mutually exclusive",
            code="config_conflict",
        )
    path = resolve_local_path(config_dir, yaml_string(include["sources"], "include.sources"))
    with at_file(path):
        sources_root = yaml_hash(load_single_doc(path), "sources")
        validate_known_keys(sources_root, "root", ("sources",))
        root["sources"] = get_value(sources_root, "sources", "root")
    config_files.append(path)
    return path


def _load_domains(patterns: list[object], config_dir: Path, config_files: list[Path]) -> tuple[Included, Included]:
    """The domains that match `include.domains`, and their entities."""
    domains: Included = []
    entities: Included = []
    for raw in patterns:
        pattern = yaml_string(raw, "include.domains")
        matches = glob(os.path.join(glob_base(config_dir), pattern))
        if not matches:
            raise FloeConfigError(
                f"include.domains pattern {pattern!r} matched no file "
                "(includes resolve against local files only; a remote project cannot include)",
                code="config_invalid_value",
            )
        for match in matches:
            domain_file = Path(match)
            with at_file(domain_file):
                domain = yaml_hash(load_single_doc(domain_file), "domains")
                name = get_string(domain, "name", "domains")
                entity_files = _entity_files(domain, domain_file)
            config_files.append(domain_file)
            domains.append((domain, domain_file))
            # an entity's name comes from its YAML, never from its file name, so `con.yml` loads like any other
            for entity_file in entity_files:
                with at_file(entity_file):
                    loaded = load_single_doc(entity_file)
                    if not isinstance(loaded, dict):
                        raise FloeConfigError("expected map at entity", code="config_invalid_value")
                    entity = cast(Hash, loaded)
                    declared = opt_string(entity, "domain", "entity")
                if declared is None:
                    entity.pop("domain", None)  # a re-inserted key moves to the back
                    entity["domain"] = name
                elif declared != name:
                    raise FloeConfigError(
                        f"{entity_file} has domain {declared!r} but its _domain.yml names {name!r}",
                        code="config_conflict",
                    )
                config_files.append(entity_file)
                entities.append((entity, entity_file))
    return domains, entities


def _append(root: Hash, key: str, items: Included) -> list[Path | None]:
    """Append `items` to the list `root[key]`; the file each entry of that list came from, None for the root config."""
    array = root.setdefault(key, [])
    if not isinstance(array, list):
        raise FloeConfigError(f"expected array at {key}", code="config_invalid_value")
    array = cast("list[object]", array)
    origins: list[Path | None] = [None] * len(array)
    for item, file in items:
        array.append(item)
        origins.append(file)
    return origins


def assemble_includes(doc: object, config_dir: Path, config_files: list[Path]) -> IncludeOrigins:
    """Splice included sources, domains and entities into `doc` so parsing sees one document."""
    if not isinstance(doc, dict) or "include" not in doc:
        return IncludeOrigins()
    root = cast(Hash, doc)
    include = root.pop("include")
    if not supports_v0_3(root.get("version")):
        raise FloeConfigError('root.include requires root.version >= "0.3"', code="config_version")
    include = yaml_hash(include, "include")
    validate_known_keys(include, "include", ("domains", "sources"))
    sources = _include_sources(root, include, config_dir, config_files)
    if "domains" in include:
        patterns = yaml_array(include["domains"], "include.domains")
    elif sources is not None:
        patterns = []
    else:
        raise FloeConfigError("missing required field include.domains", code="config_missing_key")
    domains, entities = _load_domains(patterns, config_dir, config_files)
    return IncludeOrigins(
        root=config_files[0],
        sources=sources,
        domains=_append(root, "domains", domains),
        entities=_append(root, "entities", entities),
    )
