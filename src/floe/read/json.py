"""JSON reader: every selected column as a raw string."""

import json
import math
import re
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any, NoReturn, Self, TextIO

import polars as pl

from floe.checks.cast import decimal_type
from floe.config.entity import WHITE_SPACE
from floe.config.types import ColumnConfig, SourceOptions
from floe.errors import FloeIoError
from floe.read.chunk import Chunk

Selector = list[str | int]  # a field name or an array index
JSON_CHUNK_ROWS = 1_000_000
# ponytail: a file of at most this many bytes is parsed once, its dicts held until read (about 16x its size
# in memory, so 8 MiB costs about 130 MiB); larger files parse twice (key pass, then chunks).
# Upgrade path: build the first chunk's rows while probing.
JSON_SINGLE_PASS_BYTES = 8 * 1024 * 1024
JSON_ARRAY_BLOCK_CHARS = 1 << 20
_JSON_NON_WS = re.compile(r"[^ \t\n\r]")


def parse_selector(value: str) -> Selector:
    """A path of fields and array indexes, e.g. `a.b[0].c` (a `.` right after `]` is optional)."""
    trimmed = value.strip()
    if not trimmed:
        raise ValueError("selector is empty")
    tokens: Selector = []
    buf = ""
    after_index = False
    chars = iter(trimmed)
    for ch in chars:
        if ch == ".":
            if buf:
                tokens.append(buf)
                buf = ""
            elif not after_index:
                raise ValueError("selector contains empty field")
            after_index = False
        elif ch == "[":
            if buf:
                tokens.append(buf)
                buf = ""
            digits = ""
            for nxt in chars:
                if nxt == "]":
                    break
                digits += nxt
            if not digits:
                raise ValueError("selector index is empty")
            if not (digits.isascii() and digits.isdigit()):
                raise ValueError(f"selector index is not numeric: {digits}")
            if int(digits) >= 1 << 64:
                raise ValueError(f"selector index is invalid: {digits}")
            tokens.append(int(digits))
            after_index = True
        elif ch == "]":
            raise ValueError("selector contains unexpected ']'")
        else:
            buf += ch
            after_index = False
    if buf:
        tokens.append(buf)
    return tokens


def _is(value: Any, kind: type) -> bool:
    """isinstance without narrowing: pyright strict rejects the Unknown containers it infers."""
    return isinstance(value, kind)


def _compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True)  # serde_json sorts keys


class _Number(float):
    """A JSON float that keeps its token, so a `decimal(p,s)` column reads it without rounding."""

    text: str

    def __new__(cls, text: str) -> Self:
        self = super().__new__(cls, text)
        self.text = text
        return self


def _cell(
    value: Any,
    tokens: Selector,
    source: str,
    cast_mode: str,
    where: str,
    exact: bool = False,
) -> str | None:
    """Missing paths and JSON null are null; objects and arrays are an error unless `coerce`."""
    row: Any = value
    for token in tokens:
        if isinstance(token, str):
            if not _is(row, dict) or token not in row:
                return None
        elif not _is(row, list) or token >= len(row):
            return None
        row = row[token]
    if row is None:
        return None
    if _is(row, dict) or _is(row, list):
        if cast_mode != "coerce":
            raise FloeIoError(
                f"non-scalar value for selector {source} at {where}",
                rule="json_selector_non_scalar",
                code="io_read_error",
            )
        return _compact(row)
    if isinstance(row, bool):
        return "true" if row else "false"
    if exact and isinstance(row, _Number):
        return row.text
    return str(row)


def _reject_constant(name: str) -> NoReturn:
    raise ValueError(f"invalid number: {name}")


def _float(text: str) -> float:
    value = _Number(text)
    if math.isinf(value):
        raise ValueError("number out of range")
    return value


def _int(text: str) -> float:
    """serde reads integers beyond i64/u64 as f64."""
    value = int(text)
    return value if -(1 << 63) <= value < 1 << 64 else _float(text)


def json_loads(text: str) -> Any:
    """`json.loads` with serde's rules: no NaN/Infinity, big numbers kept, unpaired surrogates rejected."""
    if text.startswith("\ufeff"):  # as `json.loads`: a decoder alone only reports "Expecting value"
        raise json.JSONDecodeError("Unexpected UTF-8 BOM (decode using utf-8-sig)", text, 0)
    value = _DECODER.decode(text)
    return _no_surrogates(value) if "\\u" in text else value


def _no_surrogates(value: Any) -> Any:
    # serde rejects unpaired surrogate escapes; Python keeps them and only fails later
    # callers skip text without `\u`: strict UTF-8 decoding refuses raw surrogates, so only an escape makes one
    # ponytail: a second pass over each value with an escape; a parse_string hook would avoid it
    json.dumps(value, ensure_ascii=False).encode("utf-8")
    return value


_DECODER = json.JSONDecoder(parse_constant=_reject_constant, parse_float=_float, parse_int=_int)


def _array_items(handle: TextIO, block: int) -> Iterator[tuple[Any, bool]]:  # noqa: C901 -- one scanner, its steps share a buffer and a position
    """The root array's elements one by one, each with whether its text holds a `\\u` escape.

    They are decoded as `json_loads` decodes the whole file, but not checked for unpaired surrogates.

    `buf[pos:]` is still unread; `skipped` characters and `lines` newlines were dropped before `buf`,
    so errors carry whole-file positions.
    """
    buf, pos, skipped, lines, line_start, eof = "", 0, 0, 0, 0, False

    def fill() -> bool:
        nonlocal buf, pos, skipped, lines, line_start, eof
        newline = buf.rfind("\n", 0, pos)
        if newline >= 0:
            lines += buf.count("\n", 0, pos)
            line_start = skipped + newline + 1
        # read at least what is held, so an element longer than a block is decoded O(log n) times
        more = handle.read(max(block, len(buf) - pos))
        buf, skipped, pos, eof = buf[pos:] + more, skipped + pos, 0, not more
        return not eof

    def fail(message: str, at: int) -> NoReturn:
        newline = buf.rfind("\n", 0, at)
        column = at - newline if newline >= 0 else skipped + at - line_start + 1
        line = lines + buf.count("\n", 0, at) + 1
        raise ValueError(f"{message}: line {line} column {column} (char {skipped + at})")

    def next_char() -> str:
        nonlocal pos
        while not (found := _JSON_NON_WS.search(buf, pos)):
            pos = len(buf)
            if not fill():
                return ""
        pos = found.start()
        return buf[pos]

    if next_char() != "[":
        # ponytail: an object or scalar root is parsed whole to report the same error; it never yields rows
        handle.seek(0)
        json_loads(handle.read())
        raise FloeIoError("expected json array at root", code="io_read_error")
    pos += 1
    if next_char() == "]":
        pos += 1
    else:
        while True:
            next_char()
            try:
                value, end = _DECODER.raw_decode(buf, pos)
            # a hook's ValueError may be a cut token too (`1000` of `1000e-300` is out of range)
            except ValueError as err:
                if not eof:
                    fill()
                    continue
                if isinstance(err, json.JSONDecodeError):
                    fail(err.msg, err.pos)
                raise
            # a number cut at a block edge (`1`, `1.`, `1e+`) decodes; it is whole only with 3 chars after it
            if end + 3 > len(buf) and not eof:
                fill()
                continue
            escaped = buf.find("\\u", pos, end) >= 0
            pos = end
            yield value, escaped
            separator = next_char()
            pos += 1
            if separator == "]":
                break
            if separator != ",":
                fail("Expecting ',' delimiter", pos - 1)
    if next_char():
        fail("Extra data", pos)


def json_records(path: Path, mode: str) -> Iterator[tuple[str, Any]]:
    """Yield (location, object) per row; `where` is `line N` for ndjson, `index N` for arrays."""
    try:
        if mode == "ndjson":
            with path.open("rb") as handle:
                for number, raw in enumerate(handle, 1):
                    try:
                        line = raw.decode("utf-8").strip(WHITE_SPACE)
                        if not line:
                            continue
                        value = json_loads(line)
                    except ValueError as err:  # includes UnicodeDecodeError
                        raise FloeIoError(
                            f"json parse error at line {number}: {err}",
                            code="io_read_error",
                        ) from err
                    if not _is(value, dict):
                        raise FloeIoError(
                            f"expected json object at line {number}",
                            code="io_read_error",
                        )
                    yield f"line {number}", value
            return
        # reported once the whole array parsed, in the order a single parse found them:
        # syntax errors, then unpaired surrogates, then non-objects
        unpaired: ValueError | None = None
        bad: int | None = None
        with path.open(encoding="utf-8") as handle:
            try:
                for index, (value, escaped) in enumerate(_array_items(handle, JSON_ARRAY_BLOCK_CHARS)):
                    if escaped:
                        try:
                            _no_surrogates(value)
                        except ValueError as err:
                            unpaired = unpaired or err
                    if bad is None and not _is(value, dict):
                        bad = index
                    if unpaired is None and bad is None:
                        yield f"index {index}", value
                if unpaired is not None:
                    raise unpaired
            except ValueError as err:  # includes UnicodeDecodeError
                raise FloeIoError(f"json parse error: {err}", code="io_read_error") from err
    except OSError as err:
        raise FloeIoError(f"failed to read json at {path}: {err}", code="io_read_error") from err
    if bad is not None:
        raise FloeIoError(f"expected json object at index {bad}", code="io_read_error")


def read_json(
    path: Path,
    options: SourceOptions,
    columns: Sequence[ColumnConfig],
    cast_mode: str = "strict",
    chunk_rows: int = JSON_CHUNK_ROWS,
    records: Sequence[tuple[str, Any]] | None = None,
) -> Iterator[Chunk]:
    """Yield the rows in chunks of at most `chunk_rows`, columns named by selector; always at least one.

    `options.json_mode` is `array` (default) or `ndjson`. A selector that finds nothing is null.
    Objects and arrays are an error unless `cast_mode` is `coerce`, which keeps their compact JSON.
    Scalars are stringified with Python's `str`; Polars would render `1.0` as `1`, so it is not used.
    `records` are the file's already parsed `json_records`, read instead of parsing the file again.
    """
    mode = options.json_mode or "array"
    if mode not in ("array", "ndjson"):
        raise FloeIoError(
            f"unsupported source.options.json_mode={mode} (allowed: array, ndjson)",
            code="io_invalid_option",
        )
    names = [c.source if c.source is not None else c.name for c in columns]
    if len(set(names)) != len(names):
        dup = next(n for n in names if names.count(n) > 1)
        raise FloeIoError(
            f"duplicate json selector source: {dup}",
            rule="json_selector_invalid",
            code="io_invalid_option",
        )
    plans: list[Selector] = []
    for name in names:
        try:
            plans.append(parse_selector(name))
        except ValueError as err:
            raise FloeIoError(
                f"invalid selector {name}: {err}",
                rule="json_selector_invalid",
                code="io_invalid_option",
            ) from err

    def frame(rows: list[list[str | None]]) -> pl.DataFrame:
        cols = zip(*rows, strict=True) if rows else [() for _ in names]
        return pl.DataFrame({n: pl.Series(n, list(c), dtype=pl.String) for n, c in zip(names, cols, strict=True)})

    exact = [decimal_type(c.column_type) is not None for c in columns]
    rows: list[list[str | None]] = []
    done = 0
    for where, value in json_records(path, mode) if records is None else records:
        rows.append([_cell(value, p, n, cast_mode, where, e) for p, n, e in zip(plans, names, exact, strict=True)])
        if len(rows) == chunk_rows:
            yield Chunk(done, frame(rows))
            done += len(rows)
            rows = []
    if rows or done == 0:
        yield Chunk(done, frame(rows))
