"""Strict YAML decoding, matching yaml-rust2 0.11."""

import copy
import re
from collections.abc import Container, Iterator
from contextlib import suppress
from pathlib import Path
from typing import Any, cast

import yaml
from yaml.error import MarkedYAMLError
from yaml.nodes import CollectionNode, Node, ScalarNode, SequenceNode

from floe.errors import FloeConfigError, FloeError, FloeIoError

_DIGITS = {10: r"[+-]?[0-9]+", 8: r"[+-]?[0-7]+", 16: r"[+-]?[0-9a-fA-F]+"}
_FLOAT = re.compile(r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_KEYWORDS = {"": None, "~": None, "null": None} | {
    w: w[0] in "tT" for w in ("true", "True", "TRUE", "false", "False", "FALSE")
}
# libyaml's loader, several times faster; a PyYAML built without libyaml lacks it
_FAST = getattr(yaml, "CSafeLoader", None)
# texts libyaml may read where the Python loader refuses them or reads another value: a tab, a BOM, `[a?]`, `|#`, `!a!b`
_PICKY = re.compile(r"[\t\ufeff?]|[|>]\S*#|!\S+!")
_INF = re.compile(r"[+-]?\.(?:inf|Inf|INF)")


def _i64(digits: str, base: int) -> int | None:
    if not re.fullmatch(_DIGITS[base], digits):
        return None
    magnitude = digits.lstrip("+-").lstrip("0")
    if len(magnitude) > 25:  # past i64 in any base; keeps int() under its digit limit
        return None
    n = int(magnitude or "0", base) * (-1 if digits[0] == "-" else 1)
    return n if -(2**63) <= n < 2**63 else None


def _plain(v: str) -> object:
    """`Yaml::from_str`: the only place a plain scalar becomes a non-string."""
    for prefix, base in (("0x", 16), ("0o", 8), ("+", 10)):
        if v.startswith(prefix) and (n := _i64(v[len(prefix) :], base)) is not None:
            return n
    if v in _KEYWORDS:
        return _KEYWORDS[v]
    if (n := _i64(v, 10)) is not None:
        return n
    if _INF.fullmatch(v):
        return float(v.replace(".", ""))
    if v in (".nan", ".NaN", ".NAN"):
        return float("nan")
    return float(v) if _FLOAT.fullmatch(v) else v


def _where(line: int, column: int) -> str:
    return f"at line {line + 1} column {column + 1}"


def _build(node: Node, active: tuple[int, ...] = ()) -> object:
    if id(node) in active:
        return None  # recursive alias (`&a [*a]`): yaml-rust2 loads BadValue, which no reader accepts either
    active = (*active, id(node))
    if isinstance(node, ScalarNode):
        value = cast(str, node.value)
        # ponytail: an explicit tag (`!!str 5`) is ignored; yaml-rust2 honours it. Add when a config needs it.
        return _plain(value) if not node.style else value
    if isinstance(node, SequenceNode):
        return [_build(item, active) for item in cast("list[Node]", node.value)]
    result: dict[object, object] = {}
    seen: set[tuple[type, object]] = set()
    for key_node, value_node in cast("list[tuple[Node, Node]]", node.value):
        key = _build(key_node, active)
        if isinstance(key, (list, dict)):
            raise FloeConfigError("unsupported complex mapping key", code="config_invalid_yaml")
        value = _build(value_node, active)
        # yaml-rust2 keeps `true`, `1`, `1.0`, `1.00` apart. ponytail: `result` still merges `true` and `1`
        identity = (type(key), key_node.value if isinstance(key, float) else key)
        if identity in seen:
            # position of the value's last token; ponytail: wrong for anchored/tagged values and block scalars
            collection = isinstance(value_node, CollectionNode)
            mark = value_node.end_mark if collection else value_node.start_mark
            back = int(collection and bool(value_node.flow_style))
            where = _where(mark.line, mark.column - back)
            raise FloeConfigError(f"duplicated key {key!r} in mapping {where}", code="config_duplicate")
        seen.add(identity)
        result[key] = value
    return result


def load_yaml(path: Path) -> list[object]:
    try:
        text = path.read_bytes().decode()
    except OSError as e:
        raise FloeIoError(f"{e.strerror} (os error {e.errno})", code="io_read_error") from e
    except UnicodeDecodeError as e:
        raise FloeIoError("stream did not contain valid UTF-8", code="io_read_error") from e
    except ValueError as e:  # an embedded NUL in the path
        raise FloeIoError("file name contained an unexpected NUL byte", code="io_read_error") from e
    return parse_yaml(text)


def _documents(text: str, loader: Any) -> list[object]:
    # Composing keeps `<<` an ordinary key and aliases plain copies; no PyYAML constructor runs.
    docs = cast(
        "Iterator[Node]",
        yaml.compose_all(text, Loader=loader),  # pyright: ignore[reportUnknownMemberType] -- the stub leaves the stream type unknown
    )
    return [_build(doc) for doc in docs]


def parse_yaml(text: str) -> list[object]:
    if _FAST and not _PICKY.search(text):
        with suppress(yaml.YAMLError, FloeError):  # the Python loader decides, and words the error
            return _documents(text, _FAST)
    try:
        return _documents(text, yaml.SafeLoader)
    except MarkedYAMLError as e:
        context = f"{e.context}, " if e.context else ""
        problem = e.problem or ""
        mark = e.problem_mark
        where = _where(mark.line, mark.column) if mark else ""
        raise FloeConfigError(f"{context}{problem} {where}".strip(), code="config_invalid_yaml") from e
    except yaml.YAMLError as e:
        raise FloeConfigError(str(e), code="config_invalid_yaml") from e


def load_single_doc(path: Path) -> object:
    docs = load_yaml(path)
    if not docs:
        raise FloeConfigError("YAML is empty", code="config_invalid_yaml")
    if len(docs) > 1:
        raise FloeConfigError("YAML contains multiple documents; expected one", code="config_invalid_yaml")
    return docs[0]


def yaml_hash(value: object, ctx: str) -> dict[object, object]:
    if not isinstance(value, dict):
        raise FloeConfigError(f"expected map at {ctx}", code="config_invalid_value")
    return cast("dict[object, object]", value)


def yaml_string(value: object, ctx: str) -> str:
    if not isinstance(value, str):
        raise FloeConfigError(f"expected string at {ctx}", code="config_invalid_value")
    return value


def yaml_array(value: object, ctx: str) -> list[object]:
    if not isinstance(value, list):
        raise FloeConfigError(f"expected array at {ctx}", code="config_invalid_value")
    return cast("list[object]", value)


def validate_known_keys(hash: dict[object, object], ctx: str, allowed: Container[str]) -> None:
    for key in hash:
        if not isinstance(key, str):
            raise FloeConfigError(f"expected string key at {ctx}", code="config_invalid_value")
        if key not in allowed:
            raise FloeConfigError(f"unknown field {ctx}.{key}", code="config_unknown_key")


# Ports of the field readers in `config/parse.rs`; `None` is an absent or null value.


def get_value(hash: dict[object, object], key: str, ctx: str) -> object:
    if key not in hash:
        raise FloeConfigError(f"missing required field {ctx}.{key}", code="config_missing_key")
    return hash[key]


def get_string(hash: dict[object, object], key: str, ctx: str) -> str:
    return yaml_string(get_value(hash, key, ctx), f"{ctx}.{key}")


def get_array(hash: dict[object, object], key: str, ctx: str) -> list[object]:
    return yaml_array(get_value(hash, key, ctx), f"{ctx}.{key}")


def opt_string(hash: dict[object, object], key: str, ctx: str) -> str | None:
    value = hash.get(key)
    return None if value is None else yaml_string(value, f"{ctx}.{key}")


def _strings(value: object, ctx: str) -> list[str]:
    items = yaml_array(value, ctx)
    return [yaml_string(item, f"{ctx}[{i}]") for i, item in enumerate(items)]


def opt_vec_string(hash: dict[object, object], key: str, ctx: str) -> list[str] | None:
    value = hash.get(key)
    return None if value is None else _strings(value, f"{ctx}.{key}")


def opt_vec_vec_string(hash: dict[object, object], key: str, ctx: str) -> list[list[str]] | None:
    value = hash.get(key)
    if value is None:
        return None
    base = f"{ctx}.{key}"
    rows = yaml_array(value, base)
    return [_strings(row, f"{base}[{i}]") for i, row in enumerate(rows)]


def opt_bool(hash: dict[object, object], key: str, ctx: str) -> bool | None:
    value = hash.get(key)
    if value is not None and not isinstance(value, bool):
        raise FloeConfigError(f"expected boolean at {ctx}.{key}", code="config_invalid_value")
    return value


def opt_u64(hash: dict[object, object], key: str, ctx: str) -> int | None:
    value = hash.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise FloeConfigError(f"expected integer at {ctx}.{key}", code="config_invalid_value")
    if value < 0:
        raise FloeConfigError(f"expected positive integer at {ctx}.{key}", code="config_invalid_value")
    return value


def opt_u32(hash: dict[object, object], key: str, ctx: str) -> int | None:
    value = opt_u64(hash, key, ctx)
    if value is not None and value > 0xFFFFFFFF:
        raise FloeConfigError(
            f"value at {ctx}.{key} exceeds maximum allowed value",
            code="config_invalid_value",
        )
    return value


def merge_yaml(base: object, overlay: object) -> object:
    """`merge_yaml`: maps merge key by key, anything else is replaced. Inputs are not modified."""
    if not (isinstance(base, dict) and isinstance(overlay, dict)):
        return copy.deepcopy(overlay)
    base = cast("dict[object, object]", base)
    merged = copy.deepcopy(base)
    for key, value in cast("dict[object, object]", overlay).items():
        merged.pop(key, None)  # a re-inserted key moves to the back, as in hashlink
        merged[key] = merge_yaml(base[key], value) if key in base else copy.deepcopy(value)
    return merged
