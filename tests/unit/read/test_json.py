"""JSON reader: array and ndjson modes, selectors, non-scalar handling, Rust's errors."""

from pathlib import Path
from typing import Any

import polars as pl
import pytest

from floe.config.types import ColumnConfig, SourceOptions
from floe.errors import FloeIoError
from floe.read import json as json_module
from floe.read.chunk import Chunk
from floe.read.json import json_records, parse_selector, read_json


def column(name: str, source: str | None = None, kind: str = "string") -> ColumnConfig:
    return ColumnConfig.model_validate(
        {
            **dict.fromkeys(("nullable", "unique", "width", "trim")),
            "name": name,
            "source": source,
            "column_type": kind,
        }
    )


def read(
    tmp_path: Path,
    content: str,
    *columns: ColumnConfig,
    mode: str | None = None,
    cast_mode: str = "strict",
    chunk_rows: int = 1000,
) -> list[Chunk]:
    path = tmp_path / "in.json"
    path.write_text(content)
    options = SourceOptions.model_validate({"json_mode": mode})
    return list(read_json(path, options, columns, cast_mode, chunk_rows))


ARRAY = '[{"id":1,"a":{"b":[10,{"c":"x"}]},"ok":true,"n":null,"f":1.5},{"id":"2"}]'


def test_array_selectors(tmp_path: Path) -> None:
    columns = [
        column("id"),
        column("c", "a.b[1].c"),
        column("b0", "a.b[0]"),
        column("ok"),
        column("n"),
        column("f"),
        column("gone", "a.b[5]"),
    ]
    (chunk,) = read(tmp_path, ARRAY, *columns)
    assert chunk.df.columns == ["id", "a.b[1].c", "a.b[0]", "ok", "n", "f", "a.b[5]"]
    assert chunk.df.rows() == [
        ("1", "x", "10", "true", None, "1.5", None),
        ("2", None, None, None, None, None, None),
    ]
    assert set(chunk.df.schema.values()) == {pl.String}


def test_ndjson_skips_blank_lines(tmp_path: Path) -> None:
    content = '{"a":1}\n\n  \n{"a":2,"b":3}\n'
    (chunk,) = read(tmp_path, content, column("a"), column("b"), mode="ndjson")
    assert chunk.df.rows() == [("1", None), ("2", "3")]


def test_ndjson_trims_unicode_whitespace(tmp_path: Path) -> None:
    content = ' \n　{"a":1} \n\x85\n'
    (chunk,) = read(tmp_path, content, column("a"), mode="ndjson")
    assert chunk.df.rows() == [("1",)]


def test_non_scalar_strict_errors_coerce_stringifies(tmp_path: Path) -> None:
    content = '[{"a":{"x":[1,"é"]}},{"a":[]}]'
    with pytest.raises(FloeIoError, match="non-scalar value for selector a at index 0"):
        read(tmp_path, content, column("a"))
    (chunk,) = read(tmp_path, content, column("a"), cast_mode="coerce")
    assert chunk.df.rows() == [('{"x":[1,"é"]}',), ("[]",)]


@pytest.mark.parametrize(
    ("content", "mode", "message"),
    [
        ("{}", None, "expected json array at root"),
        ("[1]", None, "expected json object at index 0"),
        ("[", None, "json parse error: "),
        ('{"a":1}\n[2]', "ndjson", "expected json object at line 2"),
        ('{"a":1}\n{', "ndjson", "json parse error at line 2: "),
        ('[{"a":NaN}]', None, "json parse error: "),
        ('[{"a":1e400}]', None, "json parse error: number out of range"),
        ('[{"a":1' + "0" * 400 + "}]", None, "json parse error: number out of range"),
        ("[]", "yaml", "unsupported source.options.json_mode=yaml"),
    ],
)
def test_file_errors(tmp_path: Path, content: str, mode: str | None, message: str) -> None:
    with pytest.raises(FloeIoError, match=message):
        read(tmp_path, content, column("a"), mode=mode)


def test_selector_errors(tmp_path: Path) -> None:
    with pytest.raises(FloeIoError, match="duplicate json selector source: a"):
        read(tmp_path, "[]", column("a"), column("b", "a"))
    with pytest.raises(FloeIoError, match=r"invalid selector a\.\.b: selector contains"):
        read(tmp_path, "[]", column("a..b"))


def test_ndjson_invalid_utf8_names_the_line(tmp_path: Path) -> None:
    path = tmp_path / "in.json"
    path.write_bytes(b'{"a":1}\n{"a":"\xff"}\n')
    options = SourceOptions.model_validate({"json_mode": "ndjson"})
    with pytest.raises(FloeIoError, match="json parse error at line 2: "):
        list(read_json(path, options, [column("a")]))


@pytest.mark.parametrize(
    ("content", "mode", "message"),
    [
        ('[{"a":"\\ud800"}]', None, "json parse error: "),
        ('[{"a":["\\udc00"]}]', None, "json parse error: "),
        ('{"a":1}\n{"\\ud800":1}', "ndjson", "json parse error at line 2: "),
    ],
)
def test_unpaired_surrogates_are_parse_errors(tmp_path: Path, content: str, mode: str | None, message: str) -> None:
    with pytest.raises(FloeIoError, match=message):
        read(tmp_path, content, column("a"), mode=mode)
    (chunk,) = read(tmp_path, '[{"a":"\\ud83d\\ude00"}]', column("a"))
    assert chunk.df.rows() == [("\U0001f600",)]


@pytest.mark.parametrize(
    ("content", "mode", "checked"),
    [
        ('{"a":"é"}\n{"a":"\\n"}\n', "ndjson", []),
        ('[{"a":"é"},{"a":"\\n"}]', "array", []),
        ('{"a":"x"}\n{"a":"\\ud83d\\ude00"}\n{"a":"y"}\n', "ndjson", [{"a": "\U0001f600"}]),
        ('[{"a":"x"},{"a":"\\ud83d\\ude00"},{"a":"y"}]', "array", [{"a": "\U0001f600"}]),
    ],
)
@pytest.mark.parametrize("block", [1, 1 << 20])
def test_only_records_with_a_unicode_escape_are_checked_for_surrogates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str, mode: str, checked: list[Any], block: int
) -> None:
    calls: list[Any] = []
    real = json_module._no_surrogates  # pyright: ignore[reportPrivateUsage] -- the check being counted

    def recording(value: Any) -> Any:
        calls.append(value)
        return real(value)

    monkeypatch.setattr(json_module, "_no_surrogates", recording)
    monkeypatch.setattr(json_module, "JSON_ARRAY_BLOCK_CHARS", block)
    read(tmp_path, content, column("a"), mode=mode)
    assert calls == checked


@pytest.mark.parametrize("mode", ["array", "ndjson"])
def test_raw_surrogate_bytes_are_parse_errors(tmp_path: Path, mode: str) -> None:
    """Strict UTF-8 refuses them, so a surrogate reaches a value only through a `\\u` escape."""
    path = tmp_path / "in.json"
    path.write_bytes(b'[{"a":"\xed\xa0\x80"}]')
    with pytest.raises(FloeIoError, match="json parse error.*invalid continuation byte"):
        list(json_records(path, mode))


@pytest.mark.parametrize(("mode", "where"), [("array", ""), ("ndjson", " at line 1")])
def test_a_bom_is_named_in_the_parse_error(tmp_path: Path, mode: str, where: str) -> None:
    path = tmp_path / "in.json"
    path.write_text('\ufeff{"a":1}')
    with pytest.raises(FloeIoError) as e:
        list(json_records(path, mode))
    assert str(e.value) == (
        f"json parse error{where}: Unexpected UTF-8 BOM (decode using utf-8-sig): line 1 column 1 (char 0)"
    )


def test_coerce_sorts_object_keys(tmp_path: Path) -> None:
    (chunk,) = read(tmp_path, '[{"a":{"z":1,"a":[{"y":1,"b":2}]}}]', column("a"), cast_mode="coerce")
    assert chunk.df.rows() == [('{"a":[{"b":2,"y":1}],"z":1}',)]


def test_empty_array_yields_empty_frame(tmp_path: Path) -> None:
    (chunk,) = read(tmp_path, "[]", column("a"))
    assert (chunk.offset, chunk.df.columns, chunk.df.height) == (0, ["a"], 0)


def test_chunks_have_whole_file_offsets(tmp_path: Path) -> None:
    content = "".join(f'{{"n":{i}}}\n' for i in range(5))
    chunks = read(tmp_path, content, column("n"), mode="ndjson", chunk_rows=2)
    assert [(c.offset, c.df.height) for c in chunks] == [(0, 2), (2, 2), (4, 1)]


@pytest.mark.parametrize(
    ("selector", "tokens"),
    [
        (" a.b[0][1].c ", ["a", "b", 0, 1, "c"]),
        ("a[0].b", ["a", 0, "b"]),
        ("$.a", ["$", "a"]),
    ],
)
def test_parse_selector(selector: str, tokens: list[str | int]) -> None:
    assert parse_selector(selector) == tokens


@pytest.mark.parametrize(
    ("selector", "message"),
    [
        ("  ", "selector is empty"),
        (".a", "selector contains empty field"),
        ("a..b", "selector contains empty field"),
        ("a[]", "selector index is empty"),
        ("a[", "selector index is empty"),
        ("a[-1]", "selector index is not numeric: -1"),
        ("a[x]", "selector index is not numeric: x"),
        ("a]", "selector contains unexpected ']'"),
        (
            "a[99999999999999999999999]",
            "selector index is invalid: 99999999999999999999999",
        ),
    ],
)
def test_parse_selector_errors(selector: str, message: str) -> None:
    with pytest.raises(ValueError, match=message.replace("[", r"\[").replace("]", r"\]")):
        parse_selector(selector)


def test_decimal_column_keeps_the_json_number_token(tmp_path: Path) -> None:
    [chunk] = read(
        tmp_path,
        '[{"amt":0.12345678901234567890,"big":123456789012345678901234.5,"f":0.10}]',
        column("amt", kind="decimal(38,20)"),
        column("big", kind="decimal(30,1)"),
        column("f"),
    )
    assert chunk.df.row(0) == (
        "0.12345678901234567890",
        "123456789012345678901234.5",
        "0.1",
    )


STREAMED = (
    ' \n[ {"id":1,"amt":12345.678901234567890,"n":{"a":[1,[2,{"b":"]}"}]]}},\n'
    '{"id":22,"amt":-0.10,"s":"q\\"[{,é😀\\u00e9"} ,{"id":333,"amt":1E+2,"s":null}]\n'
)


@pytest.mark.parametrize("block", [1, 2, 3, 5, 1 << 20])
def test_array_streams_elements_across_block_edges(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, block: int) -> None:
    monkeypatch.setattr(json_module, "JSON_ARRAY_BLOCK_CHARS", block)
    (chunk,) = read(
        tmp_path,
        STREAMED,
        column("id"),
        column("amt", kind="decimal(38,20)"),
        column("b", "n.a[1][1].b"),
        column("s"),
        cast_mode="coerce",
    )
    assert chunk.df.rows() == [
        ("1", "12345.678901234567890", "]}", None),
        ("22", "-0.10", None, 'q"[{,é😀é'),
        ("333", "1E+2", None, None),
    ]


def test_array_yields_records_before_reading_the_rest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(json_module, "JSON_ARRAY_BLOCK_CHARS", 4)
    path = tmp_path / "in.json"
    path.write_text('[{"a":1},{"a":2},' + " " * 64 + "{")
    records = json_records(path, "array")
    assert next(records) == ("index 0", {"a": 1})
    assert next(records) == ("index 1", {"a": 2})
    with pytest.raises(FloeIoError, match="json parse error: "):
        next(records)


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (
            '[{"a":1},\n {"a":2} {"a":3}]',
            "Expecting ',' delimiter: line 2 column 10 (char 19)",
        ),
        ('[{"a":1},\n{"a":2}', "Expecting ',' delimiter: line 2 column 8 (char 17)"),
        ('[{"a":1},]', "Expecting value: line 1 column 10 (char 9)"),
        (
            '[{"a":1},\n  {"a":"x',
            "Unterminated string starting at: line 2 column 8 (char 17)",
        ),
        ('[{"a":1}]\n {"b":2}', "Extra data: line 2 column 2 (char 11)"),
        ('[1, {"a":2} x]', "Expecting ',' delimiter: line 1 column 13 (char 12)"),
        (
            '[{"a":"\\ud800"}, {"a":2} x]',
            "Expecting ',' delimiter: line 1 column 26 (char 25)",
        ),
        ('{"a":1} x', "Extra data: line 1 column 9 (char 8)"),
        ("", "Expecting value: line 1 column 1 (char 0)"),
    ],
)
@pytest.mark.parametrize("block", [1, 3, 1 << 20])
def test_array_parse_errors_keep_whole_file_positions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    content: str,
    message: str,
    block: int,
) -> None:
    """A syntax error wins over an earlier non-object or surrogate, as in one whole-file parse."""
    monkeypatch.setattr(json_module, "JSON_ARRAY_BLOCK_CHARS", block)
    with pytest.raises(FloeIoError) as e:
        read(tmp_path, content, column("a"))
    assert (str(e.value), e.value.code) == (
        f"json parse error: {message}",
        "io_read_error",
    )


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ('[{"a":1}, 2, {"a":"\\ud800"}]', "json parse error: "),
        ('[{"a":1}, 2, {"a":3}]', "expected json object at index 1"),
        ('  {"a":1}  ', "expected json array at root"),
    ],
)
def test_array_semantic_errors_come_after_the_whole_parse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str, message: str
) -> None:
    monkeypatch.setattr(json_module, "JSON_ARRAY_BLOCK_CHARS", 2)
    with pytest.raises(FloeIoError, match=message):
        read(tmp_path, content, column("a"))


@pytest.mark.parametrize("block", [1, 4, 1 << 20])
def test_array_number_cut_inside_an_out_of_range_mantissa_is_read_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, block: int
) -> None:
    """A block edge in `1000…0e-300` must not surface the prefix's "number out of range"."""
    monkeypatch.setattr(json_module, "JSON_ARRAY_BLOCK_CHARS", block)
    content = '[{"n":' + " " * ((1 << 20) - 316) + "1" + "0" * 309 + "e-300}]"
    (chunk,) = read(tmp_path, content, column("n"))
    assert chunk.df.rows() == [("1000000000.0",)]
