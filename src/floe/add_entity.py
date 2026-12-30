"""`floe add-entity`: infer an entity from a sample file."""

import io
import json
import math
import os
import re
import secrets
import stat
import tempfile
import urllib.parse
import urllib.request
from contextlib import suppress
from pathlib import Path
from typing import NamedTuple, cast

import polars as pl
import yaml
from yaml.nodes import CollectionNode, MappingNode, Node, ScalarNode, SequenceNode

from floe.config.include import glob_base
from floe.config.parse import parse_config
from floe.config.project import supports_v0_3, validate_domains
from floe.config.types import SourceOptions
from floe.config.validate import FLOE_VERSION, validate_entities
from floe.config.yaml import _FLOAT, _plain, load_yaml, parse_yaml  # pyright: ignore[reportPrivateUsage] -- the YAML scalar grammar the emitter must quote
from floe.errors import FloeConfigError, FloeError, FloeIoError
from floe.glob import MatchOptions, Pattern, PatternError, glob

SAMPLE_ROWS = 200
Hash = dict[object, object]
_COMPONENT_WISE = MatchOptions(require_literal_separator=True)  # as the glob walker: `*` stays in one component


def _os(e: OSError) -> str:
    return f"{e.strerror} (os error {e.errno})"


def _file_uri_path(input: str) -> str:
    url = urllib.parse.urlparse(input)
    if url.netloc not in ("", "localhost"):
        raise FloeConfigError(
            f"invalid file:// URI for add-entity input: {input}",
            code="config_invalid_value",
        )
    return urllib.request.url2pathname(url.path)


def _entity_name(input: str) -> str:
    scheme, sep, _ = input.partition("://")
    if sep and scheme.lower() != "file":
        raw = input.rstrip("/").rsplit("/", 1)[-1].split("?")[0]
    else:
        path = Path(_file_uri_path(input) if sep else input)
        raw = path.stem if path.name not in ("", "..") else "entity"
    name = re.sub("[^A-Za-z0-9]+", "_", raw).strip("_").lower()
    if not name:
        raise FloeConfigError(
            f"failed to derive entity name from input: {input}",
            code="config_invalid_value",
        )
    return name


def _local_path(input: str) -> str:
    scheme, sep, _ = input.partition("://")
    if sep:
        if scheme.lower() != "file":
            raise FloeConfigError(
                f"remote URI inference is not supported yet for add-entity input: {input}",
                code="config_not_supported",
            )
        return _file_uri_path(input)
    path = os.path.join(os.getcwd(), input)
    try:
        mode = os.stat(path).st_mode
    except OSError as e:
        raise FloeIoError(f"failed to access input at {path}: {_os(e)}", code="io_read_error") from e
    if stat.S_ISDIR(mode):
        raise FloeConfigError(
            f"add-entity expects a file input for schema inference, got directory: {path}",
            code="config_invalid_value",
        )
    return path


def _sniff_separator(path: str) -> str:
    """The candidate most consistent over the first non-blank lines."""
    lines: list[str] = []
    try:
        with open(path, "rb") as f:
            for _, raw in zip(range(12), f, strict=False):
                if line := raw.decode().strip():
                    lines.append(line)
                if len(lines) >= 6:
                    break
    except (OSError, UnicodeDecodeError):
        return ","
    best: tuple[int, str] | None = None
    for candidate in ",;\t|":
        counts = [line.count(candidate) for line in lines]
        if not counts or counts[0] == 0:
            continue
        bonus = 10_000 if min(counts) > 0 and max(counts) == min(counts) else 0
        score = bonus + min(counts) * 100 + sum(counts)
        if best is None or score > best[0]:
            best = (score, candidate)
    return best[1] if best else ","


def _floe_type(dtype: pl.DataType) -> str:
    # a `time` column becomes `string`
    for kind, name in ((pl.Boolean, "boolean"), (pl.Date, "date"), (pl.Datetime, "datetime")):
        if dtype == kind:
            return name
    return "number" if dtype.is_numeric() else "string"


def _json_sample(path: str) -> tuple[str, list[dict[str, object]]]:
    """The `json_mode` and the first 200 top-level objects."""
    try:
        text = Path(path).read_bytes().decode()
    except OSError as e:
        raise FloeIoError(f"failed to read json at {path}: {_os(e)}", code="io_read_error") from e
    except UnicodeDecodeError as e:
        raise FloeIoError(
            f"failed to read json at {path}: stream did not contain valid UTF-8", code="io_read_error"
        ) from e
    if not (head := text.lstrip()[:1]):
        raise FloeConfigError(f"json input {path} is empty", code="config_invalid_value")
    if head == "[":
        try:
            rows = json.loads(text)
        except json.JSONDecodeError as e:
            raise FloeIoError(f"json parse error: {e}", code="io_read_error") from e
        if not isinstance(rows, list):
            raise FloeConfigError("expected json array at root", code="config_invalid_value")
        rows = cast("list[object]", rows)[:SAMPLE_ROWS]
        if not all(isinstance(row, dict) for row in rows):
            raise FloeConfigError(
                "expected top-level json objects inside array",
                code="config_invalid_value",
            )
        return "array", cast("list[dict[str, object]]", rows)
    objects: list[dict[str, object]] = []
    for n, line in enumerate(text.split("\n"), 1):
        if len(objects) >= SAMPLE_ROWS:
            break
        if not (line := line.strip()):
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as e:
            raise FloeIoError(f"json parse error at line {n}: {e}", code="io_read_error") from e
        if not isinstance(row, dict):
            raise FloeConfigError(
                f"expected top-level json object at line {n}",
                code="config_invalid_value",
            )
        objects.append(cast("dict[str, object]", row))
    return "ndjson", objects


def _read_json(rows: list[dict[str, object]]) -> pl.DataFrame:
    """Polars' schema for the sampled objects; a key Polars can't type (mixed kinds) is read as text."""
    text = "\n".join(map(json.dumps, rows))

    def read(strings: list[str]) -> pl.DataFrame:
        overrides = dict.fromkeys(strings, pl.String())
        return pl.read_ndjson(io.StringIO(text), infer_schema_length=None, schema_overrides=overrides)

    try:
        return read([])
    except pl.exceptions.PolarsError:
        keys = list(dict.fromkeys(k for row in rows for k in row))
        mixed: list[str] = []
        for key in keys:
            try:
                read([k for k in keys if k != key])
            except pl.exceptions.PolarsError:
                mixed.append(key)
        return read(mixed)


def _temporal(column: pl.Series) -> pl.DataType:
    """`Date` or `Datetime` when Polars parses every value of a text column, else `String`."""
    values = column.drop_nulls()
    for parse in (values.str.to_date, values.str.to_datetime):
        try:
            parsed = parse(strict=False)
        except pl.exceptions.PolarsError:  # no format fits the first value
            continue
        if len(values) and parsed.null_count() == 0:
            return parsed.dtype
    return pl.String()


def _columns(fmt: str, path: str) -> tuple[Hash | None, list[Hash], list[str]]:
    """(source options, schema columns, notes), from Polars' own schema inference."""
    notes: list[str] = []
    if fmt == "csv":
        separator = _sniff_separator(path)
        try:
            df = pl.read_csv(
                path,
                separator=separator,
                n_rows=SAMPLE_ROWS,
                infer_schema_length=SAMPLE_ROWS,
                null_values=SourceOptions.model_fields["null_values"].default,
                glob=False,
            )
        except (OSError, pl.exceptions.PolarsError) as e:
            raise FloeIoError(f"csv schema inference failed: {e}", code="io_read_error") from e
        nullable = {c.name: df.height == 0 or c.null_count() > 0 for c in df.iter_columns()}
        schema, options = df.schema, cast(Hash, {"separator": separator})
    elif fmt == "xlsx":
        from floe.read.xlsx import read_xlsx

        df = read_xlsx(Path(path), SourceOptions())
        schema, options = df.schema, None
        nullable = {c.name: df.height == 0 or c.null_count() > 0 for c in df.iter_columns()}
    elif fmt == "parquet":
        try:  # a file object: Polars would expand glob characters in a path
            with open(path, "rb") as f:
                schema = pl.read_parquet_schema(f)
        except OSError as e:
            raise FloeIoError(f"failed to open parquet at {path}: {_os(e)}", code="io_read_error") from e
        except pl.exceptions.PolarsError as e:
            raise FloeIoError(f"failed to read parquet schema at {path}: {e}", code="io_read_error") from e
        nullable, options = dict.fromkeys(schema, True), None
    elif fmt == "json":  # Polars types the values
        mode, rows = _json_sample(path)
        if not rows:
            raise FloeConfigError(f"no json objects found in {path}", code="config_invalid_value")
        df = _read_json(rows)
        nullable = {c.name: c.null_count() > 0 for c in df.iter_columns()}
        schema = {n: _temporal(df[n]) if t == pl.String else t for n, t in sorted(df.schema.items())}
        options = cast(Hash, {"json_mode": mode})
        notes.append(f"json inference sampled {len(rows)} row(s) in {mode} mode")
        if nested := sorted({k for row in rows for k, v in row.items() if isinstance(v, (list, dict))}):
            notes.append(f"nested JSON values inferred as string for top-level key(s): {', '.join(nested)}")
    else:
        raise FloeConfigError(
            f"unsupported add-entity format: {fmt} (allowed: csv, json, parquet, xlsx)", code="config_invalid_value"
        )
    return (
        options,
        [
            {
                "name": n,
                "source": n,
                "type": _floe_type(t),
                "nullable": nullable[n],
            }
            for n, t in schema.items()
        ],
        notes,
    )


def infer_entity(
    input: str,
    fmt: str | None,
    name: str | None,
    domain: str | None,
    source_ref: str | None,
    resource: str | None,
) -> tuple[Hash, str, list[str]]:
    """The entity generated for a sample file, its format and notes."""
    name = _entity_name(input) if name is None else name
    if not name.strip():
        raise FloeConfigError("entity name must not be empty", code="config_invalid_value")
    path = _local_path(input)
    if fmt is None:
        # `.csv` alone has no extension
        fmt = os.path.splitext(path)[1][1:].lower()
        if fmt not in ("csv", "json", "parquet", "xlsx"):
            raise FloeConfigError(
                f"could not infer add-entity format from input {input} "
                "(supported extensions: .csv, .json, .parquet, .xlsx); use --format",
                code="config_invalid_value",
            )
    options, columns, notes = _columns(fmt, path)
    if not columns:
        raise FloeConfigError(f"no columns inferred from {path}", code="config_invalid_value")
    if source_ref is not None:
        source: Hash = {"ref": source_ref, "resource": resource}
    else:
        persisted = path if input.partition("://")[1] else input
        source = {"format": fmt, "path": persisted}
        if options is not None:
            source["options"] = options
    entity: Hash = {
        "name": name,
        **({} if domain is None else {"domain": domain}),
        "source": source,
        "sink": {
            "accepted": {"format": "parquet", "path": f"out/accepted/{name}/"},
            "rejected": {"format": "csv", "path": f"out/rejected/{name}/"},
        },
        "policy": {"severity": "reject"},
        "schema": {
            "mismatch": {"missing_columns": "reject_file", "extra_columns": "ignore"},
            "columns": columns,
        },
    }
    return entity, fmt, notes


class Added(NamedTuple):
    name: str
    format: str
    columns: int
    output: str
    rendered: str | None  # the YAML of a dry run
    notes: list[str]


_WORDS = {"true", "false", "True", "False", "TRUE", "FALSE", "null", "Null", "NULL", "~", "y", "Y", "n", "N"} | {
    "yes",
    "Yes",
    "YES",
    "no",
    "No",
    "NO",
    "on",
    "On",
    "ON",
    "off",
    "Off",
    "OFF",
}
_SPECIAL = re.compile("[:{}\\[\\],#`\"'\\\\\x00-\x06\t\n\r\x0e-\x1a\x1c-\x1f]")
_ESCAPES = {i: f"\\u{i:04x}" for i in (*range(0x20), 0x7F)} | {
    0x22: '\\"',
    0x5C: "\\\\",
    0x08: "\\b",
    0x09: "\\t",
    0x0A: "\\n",
    0x0C: "\\f",
    0x0D: "\\r",
}


def _scalar(value: object) -> str:
    """A YAML scalar as text, quoted only when a plain one would read back differently."""
    if isinstance(value, str):
        quote = (
            not value
            or value[0] == " "
            or value[-1] == " "
            or value[0] in "&*?|-<>=!%@"
            or bool(_SPECIAL.search(value))
            or value in _WORDS
            or value.startswith((".", "0x"))
            or bool(_FLOAT.fullmatch(value))
            or value.lstrip("+-").lower() in ("inf", "infinity", "nan")
            or not isinstance(_plain(value), str)  # the parser would read it back as a non-string
        )
        return f'"{value.translate(_ESCAPES)}"' if quote else value
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, float):
        # ponytail: yaml-rust2 re-emits a float's source text (`1.50`); this writes `1.5`
        if math.isnan(value):
            return ".nan"
        return {math.inf: ".inf", -math.inf: "-.inf"}.get(value, repr(value))
    return "~" if value is None else str(value)


def _node(value: object, level: int) -> str:
    if isinstance(value, list):
        items = cast("list[object]", value)
        if not items:
            return "[]"
        sep = "\n" + "  " * (level + 1)
        return sep.join("-" + _val(True, x, level + 1) for x in items)
    if isinstance(value, dict):
        pairs = cast(Hash, value)
        if not pairs:
            return "{}"
        sep = "\n" + "  " * (level + 1)
        return sep.join(_scalar(k) + ":" + _val(False, v, level + 1) for k, v in pairs.items())
    return _scalar(value)


def _val(inline: bool, value: object, level: int) -> str:
    text = _node(value, level)
    block = not inline and text not in ("[]", "{}") and isinstance(value, (list, dict))
    return ("\n" + "  " * (level + 1) if block else " ") + text


def _render(doc: object) -> str:
    """`doc` as block-style YAML, without a leading `---` line."""
    return _node(doc, -1) + "\n"


_EOL = re.compile(r"\r?\n|\Z")


def _insert(text: str, entity: Hash) -> str | None:
    """`text`, a config, with `entity` added last to its `entities`; every other byte is kept.

    None when the layout of the list gives no place for it. The result may still be wrong (a `...` line), so the
    caller compares what it loads to.
    """
    root = cast("Node | None", yaml.compose(text, yaml.SafeLoader))  # pyright: ignore[reportUnknownMemberType] -- the stub leaves the stream type unknown
    if not isinstance(root, MappingNode):
        return None
    pairs = cast("list[tuple[Node, Node]]", root.value)
    entities = next((v for k, v in pairs if k.value == "entities"), None)
    newline = "\r\n" if "\r\n" in text else "\n"

    def item(column: int) -> str:
        return "".join(f"{newline}{' ' * column}{line}" for line in _render([entity]).splitlines())

    if entities is None:
        return f"{text.rstrip()}{newline}entities:{item(2)}{newline}"
    if not isinstance(entities, SequenceNode):
        return None
    if entities.flow_style and entities.value:  # a list on one line has no line to add
        return None
    if entities.flow_style:  # `[]` goes, and the entity follows its line
        before = text[: entities.start_mark.index].rstrip(" ")
        text = before + text[entities.end_mark.index :]
        at, column = len(before), 2
    else:
        last: Node = entities
        while isinstance(last, CollectionNode) and not last.flow_style and last.value:
            child = cast("Node | tuple[Node, Node]", last.value[-1])
            child = child[1] if isinstance(child, tuple) else child
            if child.start_mark.index <= last.start_mark.index:  # an alias: its anchor, maybe `last` itself, is above
                return None
            last = child
        at, column = last.end_mark.index, entities.start_mark.column
        if isinstance(last, ScalarNode) and last.style in ("|", ">"):  # it ends at the start of the next line
            at = len(text[:at].rstrip())
    at = _EOL.search(text, at).start()  # pyright: ignore[reportOptionalMemberAccess] -- `\Z` always matches
    return text[:at] + item(column) + text[at:]


def _with_entity(text: str | None, root: Hash, entity: Hash, notes: list[str]) -> str:
    """The text of the config `root`, which already holds `entity`: `text` with the entity added when that loads to `root`."""
    rendered = _render(root)
    if text is None:  # a new config
        return rendered
    with suppress(FloeError):
        edited = _insert(text, entity)
        if edited is not None and parse_yaml(edited) == parse_yaml(rendered):
            return edited
    notes.append("the config was written again without its comments and layout: `entities` cannot be extended in place")
    return rendered


def _included_domain(config: str, root: object, domain: str) -> tuple[str, object] | None:
    """The directory and `defaults` of the included domain file named `domain`."""
    include = cast(Hash, root).get("include") if isinstance(root, dict) else None
    patterns = cast(Hash, include).get("domains") if isinstance(include, dict) else None
    if not isinstance(patterns, list):
        return None
    parent = os.path.dirname(config)
    base = glob_base(Path(parent)) if parent else ""
    for pattern in cast("list[object]", patterns):
        if not isinstance(pattern, str):
            continue
        try:
            matches = glob(os.path.join(base, pattern))
        except PatternError as e:
            raise FloeConfigError(
                f"invalid include.domains pattern {pattern!r} in {config}: {e}", code="config_invalid_value"
            ) from e
        except FloeError as e:
            raise FloeConfigError(
                f"failed to match include.domains pattern {pattern!r} in {config}: {e}", code="config_invalid_value"
            ) from e
        for file in matches:
            try:
                docs: list[object] = load_yaml(Path(file))
            except FloeIoError as e:
                raise FloeIoError(f"failed to read domain file: {e}", code="io_read_error") from e
            except FloeError as e:
                raise FloeConfigError(
                    f"failed to parse domain file {file}: {e}",
                    code="config_invalid_yaml",
                ) from e
            doc = docs[0] if docs else None
            if isinstance(doc, dict) and cast(Hash, doc).get("name") == domain:
                # ponytail: a sibling would not load; writing into the glob's folder is the upgrade
                if "entities" in doc:
                    raise FloeConfigError(
                        f"domain file {file} sets entities; add-entity writes only sibling entity files, so create this one by hand",
                        code="config_not_supported",
                    )
                return os.path.dirname(file), cast(Hash, doc).get("defaults", {})
    return None


def _matches_domain_include(config: str, root: object, path: str) -> bool:
    """Whether `assemble_includes` would load `path` as a domain file."""
    include = cast(Hash, root).get("include") if isinstance(root, dict) else None
    patterns = cast(Hash, include).get("domains") if isinstance(include, dict) else None
    base = glob_base(Path(os.path.dirname(config)))
    return any(
        Pattern(os.path.join(base, p)).matches_with(path, _COMPONENT_WISE)
        for p in cast("list[object]", patterns)
        if isinstance(p, str)
    )


def _strip_defaults(entity: Hash, defaults: Hash) -> None:
    for key, default in defaults.items():
        if key not in entity:
            continue
        value = entity[key]
        if isinstance(value, dict) and isinstance(default, dict):
            _strip_defaults(cast(Hash, value), cast(Hash, default))
            if value:
                continue
        del entity[key]


def _validate(config: Path, extra_entity: Hash | None = None) -> None:
    root = parse_config(config, extra_entity=extra_entity)
    validate_domains(root)
    validate_entities(root)


def _validate_text(text: str, target: str) -> None:
    """Validate `text` as a config placed next to `target`."""
    try:
        fd, tmp = tempfile.mkstemp(prefix=".tmp", dir=os.path.dirname(target) or ".")
    except OSError:
        fd, tmp = tempfile.mkstemp(prefix=".tmp")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(text.encode())
        _validate(Path(tmp))
    finally:
        os.unlink(tmp)


def _write_new(path: str, text: str) -> None:
    """Stage a temp file and hard-link it in, so the entity file appears whole and is never clobbered."""
    tmp = os.path.join(os.path.dirname(path), f".floe-add-entity-{secrets.token_hex(6)}.yml")
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
    except OSError as e:
        raise FloeIoError(f"failed to stage entity file: {_os(e)}", code="io_write_error") from e
    try:  # a partial `.yml` left behind would be loaded as an entity
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(text.encode())
        except OSError as e:
            raise FloeIoError(f"failed to stage entity file: {_os(e)}", code="io_write_error") from e
        try:
            os.link(tmp, path)
        except OSError as e:
            raise FloeIoError(f"failed to write entity file: {_os(e)}", code="io_write_error") from e
    finally:
        os.unlink(tmp)


def _add_to_domain(
    config: str, docs: list[object], entity: Hash, domain: str, included: tuple[str, object], dry_run: bool
) -> tuple[str, str]:
    """Write the entity as a new file of an included domain; the path and the text."""
    name = cast(str, entity["name"])
    directory, defaults = included
    if "/" in name or "\\" in name:
        raise FloeConfigError(
            f"entity name cannot contain a path separator for an included domain at {directory}",
            code="config_invalid_value",
        )
    output = os.path.join(directory, f"{name}.yml")
    if os.path.exists(output):
        raise FloeIoError(
            f"refusing to overwrite existing entity file at {output}",
            code="io_write_error",
        )
    if _matches_domain_include(config, docs[0], output):
        raise FloeConfigError(
            f"entity file {output} would also match an include.domains pattern and load as a domain; use --output or a different name",
            code="config_conflict",
        )
    if isinstance(defaults, dict):
        # drop from the entity every field the defaults set (nested maps key by key), so the defaults supply them
        _strip_defaults(entity, cast(Hash, defaults))
        entity.pop("domain", None)
    rendered = _render(entity)
    try:
        # the reloaded bytes: a name like `0o123` is written bare and reloads as an integer
        [reloaded] = parse_yaml(rendered)
        _validate(Path(config), {**cast(Hash, reloaded), "domain": domain})
    except FloeError as e:
        raise FloeConfigError(
            f"generated entity file {output} failed validation: {e}", code="config_invalid_value"
        ) from e
    if not dry_run:
        _write_new(output, rendered)
    return output, rendered


def _add_to_config(
    config: str,
    text: str | None,
    docs: list[object],
    entity: Hash,
    domain: str | None,
    output: str | None,
    dry_run: bool,
    notes: list[str],
) -> tuple[str, str]:
    """Write the config, `text` (None for a new one), with the entity added, to `output` or in place; the path and the text."""
    name = cast(str, entity["name"])
    if len(docs) > 1:
        raise FloeConfigError("YAML contains multiple documents; expected one", code="config_invalid_yaml")
    root = docs[0] if docs else None
    if not isinstance(root, dict):
        raise FloeConfigError("config root must be a YAML mapping", code="config_invalid_value")
    root = cast(Hash, root)
    # 0.3+ entity identity is (domain, name); older configs compare names only
    qualified = supports_v0_3(root.get("version"))
    if not isinstance(entities := root.setdefault("entities", []), list):
        raise FloeConfigError("root.entities must be a YAML sequence", code="config_invalid_value")
    entities = cast("list[object]", entities)

    def field(e: object, key: str) -> object:
        value = cast(Hash, e).get(key) if isinstance(e, dict) else None
        return value if isinstance(value, str) else None

    for e in entities:
        if field(e, "name") == name and (not qualified or field(e, "domain") == domain):
            raise FloeConfigError(f"entity already exists: {name}", code="config_duplicate")
    entities.append(entity)
    rendered = _with_entity(text, root, entity, notes)
    output = config if output is None else output
    if not dry_run and (parent := os.path.dirname(output)):
        os.makedirs(parent, exist_ok=True)
    _validate_text(rendered, config if dry_run else output)
    if not dry_run:
        try:
            Path(output).write_bytes(rendered.encode())
        except OSError as e:
            raise FloeIoError(f"failed to write config at {output}: {_os(e)}", code="io_write_error") from e
    return output, rendered


def add_entity(
    config: str,
    input: str,
    fmt: str | None,
    name: str | None,
    domain: str | None,
    source_ref: str | None,
    resource: str | None,
    output: str | None,
    dry_run: bool,
) -> Added:
    if (source_ref is None) != (resource is None):
        raise FloeConfigError(
            "--source and --resource must be provided together",
            code="config_invalid_value",
        )
    entity, fmt, notes = infer_entity(input, fmt, name, domain, source_ref, resource)
    name = cast(str, entity["name"])
    columns = len(cast("list[object]", cast(Hash, entity["schema"])["columns"]))

    exists = os.path.exists(config)
    try:  # a new config targets this Floe major.minor
        docs: list[object] = (
            load_yaml(Path(config)) if exists else [{"version": f"{FLOE_VERSION[0]}.{FLOE_VERSION[1]}", "entities": []}]
        )
    except FloeIoError as e:
        raise FloeIoError(f"failed to read config at {config}: {e}", code="io_read_error") from e
    included = None
    if output is None and domain is not None and exists:
        included = _included_domain(config, docs[0] if docs else None, domain)
    if included is not None:
        output, rendered = _add_to_domain(config, docs, entity, cast(str, domain), included, dry_run)
    else:
        text = Path(config).read_bytes().decode() if exists else None
        output, rendered = _add_to_config(config, text, docs, entity, domain, output, dry_run, notes)
    return Added(name, fmt, columns, output, rendered if dry_run else None, notes)
