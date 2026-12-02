"""Writers vs the recorded Rust 0.7 `expected/accepted` and `expected/rejected` (python overlay applied).

Each case's input goes through the readers' output shape, casts, row checks and split, is written
by `floe.write.outputs` and compared with `conformance/check.py`'s helpers (Arrow-rendered Parquet,
CSV byte for byte).
"""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportMissingTypeStubs=false
# ^ pyarrow ships no type stubs; check.py is a script on the conformance sys.path

import csv
import io
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from floe.checks.cast import CAST_ERROR_MESSAGE, cast_column
from floe.checks.rows import RowCheck, not_null_check, reject_mask, split_rows
from floe.checks.unique import UniqueTracker
from floe.config.types import SinkOptions, WriteMode
from floe.errors import FloeError, FloeStorageError
from floe.pii import PiiColumn, apply_pii_masking
from floe.read.avro import read_avro
from floe.read.orc import read_orc
from floe.read.parquet import read_parquet
from floe.storage.local import LocalClient
from floe.storage.types import StorageClient
from floe.write.outputs import write_accepted, write_rejected

LOCAL = LocalClient()

CONFORMANCE = Path(__file__).parents[3] / "conformance"
sys.path.insert(0, str(CONFORMANCE))
from check import comparable, load_expected  # pyright: ignore[reportMissingImports]  # script on the sys.path entry above

Columns = list[tuple[str, str]]


def process(
    raw: pl.DataFrame,
    columns: Columns,
    required: list[str],
    tracker: UniqueTracker | None = None,
    pii: list[PiiColumn] | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Declared columns (missing ones null), casts, not_null, cast_error, unique, split, then PII."""
    raw = raw.select(
        [
            pl.col(n) if n in raw.columns else pl.lit(None, pl.String).alias(n)
            for n, _ in columns
        ]
    )
    casts = {n: cast_column(n, k, "strict", raw.schema[n]) for n, k in columns}
    typed = raw.with_columns(c[0] for c in casts.values())
    masks = raw.select(c[1] for c in casts.values())
    checks = [not_null_check(typed, n, "reject") for n in required]
    checks += [
        RowCheck("cast_error", n, CAST_ERROR_MESSAGE, masks[f"_e_cast_{n}"], "reject")
        for n, k in columns
        if k != "string"
    ]
    if tracker is not None:
        checks += tracker.check(typed, reject_mask(checks, typed.height))
    accepted, rejected, _ = split_rows(typed, checks, raw=raw)
    return (
        apply_pii_masking(accepted, pii or [], {}),
        apply_pii_masking(rejected, pii or [], {}),
    )


def emit(
    base: Path,
    entity: str,
    frames: tuple[pl.DataFrame, pl.DataFrame],
    mode: WriteMode = "overwrite",
) -> None:
    accepted, rejected = frames
    write_accepted([accepted], LOCAL, f"local://{base}/accepted/{entity}", mode)
    if rejected.height:
        write_rejected(rejected, LOCAL, f"local://{base}/rejected/{entity}", "append")


def check(case: str, base: Path, entities: list[str]) -> None:
    """Compare what `emit` wrote with the case's `expected/accepted` and `expected/rejected`."""
    expected = {
        k: v
        for k, v in load_expected(CONFORMANCE / case).items()
        if not k.startswith("reports/")
        and k != "manifest.json"
        and k.split("/")[1].removesuffix(".parquet") in entities
    }
    actual: dict[str, object] = {}
    for e in entities:
        parts = sorted((base / "accepted" / e).glob("part-*.parquet"))
        if parts:
            actual[f"accepted/{e}.parquet"] = pa.concat_tables(
                [pq.read_table(p) for p in parts]
            )
        texts = sorted(p.read_text() for p in (base / "rejected" / e).glob("*.csv"))  # by content, as record.py names parts of one directory  # fmt: skip
        for i, text in enumerate(texts):
            actual[f"rejected/{e}/part-UUID" + (f"-{i + 1}" if i else "") + ".csv"] = text  # fmt: skip
    assert sorted(actual) == sorted(expected)
    for name, value in expected.items():
        if name.endswith(".csv"):  # the writer gets no `__floe_run_id`, `__floe_source_uri` (#1384): the run adds them, so drop them from the golden  # fmt: skip
            got, golden = (list(csv.reader(io.StringIO(str(t)))) for t in (actual[name], value))  # fmt: skip
            assert got == [r[:-2] for r in golden], name
            continue
        assert comparable(name, actual[name]) == comparable(name, value), name


def test_casts(tmp_path: Path) -> None:
    columns = [("id", "string"), ("qty", "int64"), ("price", "number"), ("active", "boolean"),
               ("day", "date"), ("ts", "datetime"), ("small", "int32"), ("note", "string")]  # fmt: skip
    raw = pl.read_csv(CONFORMANCE / "casts/in/casts.csv", infer_schema=False)
    emit(tmp_path, "casts", process(raw, columns, ["id", "qty"]))
    check("casts", tmp_path, ["casts"])


def test_mismatch(tmp_path: Path) -> None:
    columns = [("tenant", "string"), ("code", "int64"), ("phone", "string"),
               ("score", "number"), ("signup", "date"), ("missing_col", "string")]  # fmt: skip
    path = CONFORMANCE / "mismatch/in/customers.csv"
    raw = pl.read_csv(path, separator=";", infer_schema=False)
    frames = process(
        raw,
        columns,
        ["tenant", "code"],
        UniqueTracker([["tenant", "code"]], "reject"),
        [PiiColumn("phone", "hash")],
    )
    emit(tmp_path, "customers", frames)
    check("mismatch", tmp_path, ["customers"])


def test_unique_pii_overwrite_then_append(tmp_path: Path) -> None:
    columns = [("customer_id", "int64"), ("email", "string"), ("region", "string"),
               ("order_no", "int64"), ("amount", "number")]  # fmt: skip
    tracker = UniqueTracker([["customer_id"], ["region", "order_no"]], "reject")
    pii = [PiiColumn("email", "hash", key="spike-hmac-key")]
    runs: list[tuple[str, WriteMode]] = [("a.csv", "overwrite"), ("b.csv", "append")]
    for name, mode in runs:
        raw = pl.read_csv(CONFORMANCE / "unique_pii/in" / name, infer_schema=False)
        frames = process(raw, columns, ["customer_id", "amount"], tracker, pii)
        emit(tmp_path, "orders", frames, mode)
    check("unique_pii", tmp_path, ["orders"])


def test_casts_typed(tmp_path: Path) -> None:
    [chunk] = list(read_parquet(CONFORMANCE / "casts_typed/in/casts_typed.parquet"))
    accepted = (CONFORMANCE / "casts_typed/expected/accepted").glob("typed_*.parquet")
    # typed_string is left out: the cast layer renders 1e20 as "1e+20", Rust as "1e20" (not a writer matter)
    entities = sorted(p.stem for p in accepted if p.stem != "typed_string")
    for entity in entities:
        kind = entity.removeprefix("typed_")
        names = chunk.df.columns[:5] if kind == "boolean" else chunk.df.columns
        columns = [("id", "string")] + [(c, kind) for c in names[1:]]
        emit(tmp_path, entity, process(chunk.df, columns, ["id"]))
    check("casts_typed", tmp_path, entities)


def test_append_gives_unique_part_names_and_overwrite_clears_them(
    tmp_path: Path,
) -> None:
    df = pl.DataFrame({"a": [1, 2]})
    write_accepted([df], LOCAL, f"local://{tmp_path}", "append")
    write_accepted([df], LOCAL, f"local://{tmp_path}", "append")
    assert len(list(tmp_path.glob("part-*.parquet"))) == 2
    result = write_accepted([df], LOCAL, f"local://{tmp_path}", "overwrite")
    assert [p.name for p in tmp_path.glob("*.parquet")] == ["part-00000.parquet"]
    assert result.part_files == ["part-00000.parquet"]


class FailingClient(LocalClient):
    """A local client whose `write` raises on its `fail_on`-th call (1-based)."""

    def __init__(self, fail_on: int) -> None:
        self.fail_on, self.writes = fail_on, 0

    def write(self, uri: str, body: bytes) -> None:
        self.writes += 1
        if self.writes == self.fail_on:
            raise OSError(28, "No space left on device")
        super().write(uri, body)


class PartialWriteClient(LocalClient):
    """A local client whose  leaves half the body on disk, then raises (disk full)."""

    def __init__(self) -> None:
        pass

    def write(self, uri: str, body: bytes) -> None:
        super().write(uri, body[: len(body) // 2])
        raise FloeStorageError("disk full") from OSError(28, "No space left on device")


def test_overwrite_partial_staged_write_is_cleaned_up(tmp_path: Path) -> None:
    base = f"local://{tmp_path}"
    old = pl.DataFrame({"a": [1, 2, 3]})
    write_accepted([old], LOCAL, base, "overwrite")
    with pytest.raises(FloeError):
        write_accepted([pl.DataFrame({"a": [9]})], PartialWriteClient(), base, "overwrite")  # fmt: skip
    assert [p.name for p in tmp_path.iterdir()] == ["part-00000.parquet"]
    assert pl.read_parquet(tmp_path).equals(old)


@pytest.mark.skipif(
    sys.platform == "win32", reason="symlinks need privileges on Windows"
)
def test_overwrite_replaces_a_symlinked_part_without_touching_its_target(tmp_path: Path) -> None:  # fmt: skip
    sink = tmp_path / "sink"
    sink.mkdir()
    external = tmp_path / "external.parquet"
    pl.DataFrame({"a": [42]}).write_parquet(external)
    before = external.read_bytes()
    (sink / "part-00000.parquet").symlink_to(external)
    (sink / "part-00001.parquet").symlink_to(external)
    new = pl.DataFrame({"a": [7]})
    write_accepted([new], LOCAL, f"local://{sink}", "overwrite")
    assert external.read_bytes() == before
    assert [p.name for p in sink.iterdir()] == ["part-00000.parquet"]
    assert not (sink / "part-00000.parquet").is_symlink()
    assert pl.read_parquet(sink).equals(new)


def test_overwrite_failing_on_part_two_keeps_the_previous_parts(tmp_path: Path) -> None:
    """#1054: the old parts are deleted only after every new part was written."""
    base = f"local://{tmp_path}"
    old = pl.DataFrame({"a": [1, 2, 3]})
    write_accepted([old], LOCAL, base, "overwrite")
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    options = SinkOptions(compression="snappy", row_group_size=10, max_size_per_file=8 * 2)  # fmt: skip
    new = pl.DataFrame({"a": list(range(100, 110))})
    with pytest.raises(FloeError):
        write_accepted([new], FailingClient(2), base, "overwrite", options)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before
    assert pl.read_parquet(tmp_path).equals(old)


def test_overwrite_replaces_more_old_parts_with_fewer_new_ones(tmp_path: Path) -> None:
    base = f"local://{tmp_path}"
    options = SinkOptions(compression="snappy", row_group_size=10, max_size_per_file=8 * 40)  # fmt: skip
    write_accepted([pl.DataFrame({"a": list(range(100))})], LOCAL, base, "overwrite", options)  # fmt: skip
    assert len(list(tmp_path.glob("part-*.parquet"))) == 3
    new = pl.DataFrame({"a": [7]})
    assert write_accepted([new], LOCAL, base, "overwrite").part_files == ["part-00000.parquet"]  # fmt: skip
    assert [p.name for p in tmp_path.iterdir()] == ["part-00000.parquet"]
    assert pl.read_parquet(tmp_path).equals(new)


def test_rejected_overwrite_failure_keeps_the_previous_part(tmp_path: Path) -> None:
    base = f"local://{tmp_path}"
    write_rejected(pl.DataFrame({"id": ["1"]}), LOCAL, base)
    with pytest.raises(FloeError):
        write_rejected(pl.DataFrame({"id": ["2"]}), FailingClient(1), base)
    assert [p.read_text() for p in tmp_path.iterdir()] == ["id\n1\n"]


def test_splits_at_max_size_per_file_and_writes_an_empty_part(tmp_path: Path) -> None:
    df = pl.DataFrame({"a": list(range(100))})
    options = SinkOptions(
        compression="snappy", row_group_size=10, max_size_per_file=8 * 40
    )
    result = write_accepted(
        [df], LOCAL, f"local://{tmp_path}/big", "overwrite", options
    )
    assert result.files_written == 3
    assert pl.read_parquet(tmp_path / "big").height == 100
    empty = write_accepted([df.clear()], LOCAL, f"local://{tmp_path}/empty")
    assert empty.part_files == ["part-00000.parquet"]
    assert pl.read_parquet(tmp_path / "empty").columns == ["a"]


def test_frames_are_regrouped_into_parts_as_they_arrive(tmp_path: Path) -> None:
    """#1056: the stream is pooled up to a part, never collected whole."""
    options = SinkOptions(compression="snappy", row_group_size=10, max_size_per_file=8 * 40)  # fmt: skip
    pulled: list[int] = []

    def frames() -> Iterator[pl.DataFrame]:
        for start in range(0, 120, 30):
            pulled.append(start)
            yield pl.DataFrame({"a": list(range(start, start + 30))})

    seen: list[int] = []

    class Spy(LocalClient):
        def write(self, uri: str, body: bytes) -> None:
            seen.append(len(pulled))  # frames pulled when each part is put
            super().write(uri, body)

    result = write_accepted(frames(), Spy(), f"local://{tmp_path}", "append", options)
    assert result.files_written == 3
    assert seen == [2, 3, 4]
    assert [pl.read_parquet(p).height for p in sorted(tmp_path.glob("part-*"))] == [40] * 3  # fmt: skip


def test_append_failing_on_part_two_deletes_the_part_it_wrote(tmp_path: Path) -> None:
    options = SinkOptions(compression="snappy", row_group_size=10, max_size_per_file=8 * 2)  # fmt: skip
    with pytest.raises(FloeError):
        write_accepted([pl.DataFrame({"a": list(range(10))})], FailingClient(2), f"local://{tmp_path}", "append", options)  # fmt: skip
    assert list(tmp_path.iterdir()) == []


def test_a_failed_publish_never_shows_part_zero_without_the_higher_parts(tmp_path: Path) -> None:  # fmt: skip
    """#1423: parts are published last to first, so a visible part 0 means every part is visible."""

    class FailingCopy(LocalClient):
        copies = 0

        def copy(self, src_uri: str, dst_uri: str) -> None:
            self.copies += 1
            if self.copies == 2:
                raise OSError(28, "No space left on device")
            super().copy(src_uri, dst_uri)

    options = SinkOptions(compression="snappy", row_group_size=10, max_size_per_file=8 * 40)  # fmt: skip
    with pytest.raises(FloeError):
        write_accepted([pl.DataFrame({"a": list(range(100))})], FailingCopy(), f"local://{tmp_path}", "append", options, markers=iter(["part-first.parquet"]))  # fmt: skip
    visible = sorted(p.name for p in tmp_path.glob("part-*"))
    assert "part-first.parquet" not in visible or len(visible) == 3, visible


def test_append_parts_stay_invisible_until_the_stream_completes(tmp_path: Path) -> None:
    """A kill mid-stream must leave no `part-*` for a retry to duplicate: look at the moment of failure."""
    options = SinkOptions(compression="snappy", row_group_size=10, max_size_per_file=8 * 40)  # fmt: skip
    visible: list[list[str]] = []
    staged: list[int] = []

    def frames() -> Iterator[pl.DataFrame]:
        yield pl.DataFrame(
            {"a": list(range(40))}
        )  # one whole part, written before the next pull
        visible.append(sorted(p.name for p in tmp_path.glob("part-*")))
        staged.append(len(list(tmp_path.glob("_staging-*"))))
        raise FloeError("input read failed")

    with pytest.raises(FloeError, match="input read failed"):
        write_accepted(frames(), LOCAL, f"local://{tmp_path}", "append", options)
    assert visible == [[]]
    assert staged == [1]  # the first part was on disk, staged
    assert list(tmp_path.iterdir()) == []


def test_append_ignores_staged_leftovers_of_a_killed_run(tmp_path: Path) -> None:
    (tmp_path / "_staging-dead-part-1.parquet").write_bytes(b"torn")
    result = write_accepted([pl.DataFrame({"a": [1]})], LOCAL, f"local://{tmp_path}", "append")  # fmt: skip
    assert [p.name for p in tmp_path.glob("part-*")] == result.part_files
    assert pl.read_parquet(tmp_path / result.part_files[0]).height == 1
    assert [p.name for p in tmp_path.glob("_staging-*")] == ["_staging-dead-part-1.parquet"]  # fmt: skip


def test_file_end_splits_the_parts_per_input_file(tmp_path: Path) -> None:
    """#1424: a file still splits at `max_size_per_file`; one that filled its parts exactly gets no extra part, one with no frame gets `file_end`."""
    options = SinkOptions(compression="snappy", row_group_size=10, max_size_per_file=8 * 40)  # fmt: skip
    end = pl.DataFrame(schema={"a": pl.Int64})
    frames = [pl.DataFrame({"a": list(range(80))}), end, pl.DataFrame({"a": list(range(80, 110))}), end, end]  # fmt: skip
    result = write_accepted(frames, LOCAL, f"local://{tmp_path}", "append", options, file_end=end)  # fmt: skip
    assert [pl.read_parquet(tmp_path / n).height for n in result.part_files] == [40, 40, 30, 0]  # fmt: skip


def test_avro_and_orc_read(tmp_path: Path) -> None:
    columns = [("id", "string"), ("qty", "int64"), ("price", "number"),
               ("active", "boolean"), ("note", "string")]  # fmt: skip
    [avro] = list(read_avro(CONFORMANCE / "avro_read/in/avro_read.avro"))
    emit(tmp_path, "avro_read", process(avro.df, columns, ["id", "qty"]))
    check("avro_read", tmp_path, ["avro_read"])
    columns.insert(4, ("day", "date"))
    [orc] = list(read_orc(CONFORMANCE / "orc_read/in/orc_read.orc"))
    emit(tmp_path, "orc_read", process(orc.df, columns, ["id", "qty"]))
    check("orc_read", tmp_path, ["orc_read"])


def write_one_accepted(df: pl.DataFrame, client: StorageClient, base: str) -> object:
    return write_accepted([df], client, base)


@pytest.mark.parametrize("write", [write_one_accepted, write_rejected])
def test_write_oserror_is_a_floe_error(
    tmp_path: Path, write: Callable[..., object]
) -> None:
    """#878: a sink whose parent is a file fails like Rust's `io::Error`, not with a traceback."""
    (tmp_path / "file").write_text("x")
    with pytest.raises(FloeError, match=r"^Not a directory \(os error 20\)$"):
        write(
            pl.DataFrame({"id": ["1"]}), LOCAL, f"local://{tmp_path / 'file' / 'first'}"
        )


def test_write_oserror_without_errno_keeps_its_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Polars raises message-only `OSError`s (no errno): the cause must not become `None (os error None)`."""

    def boom(*_: object, **__: object) -> None:
        raise OSError("Read-only file system (os error 30)")

    monkeypatch.setattr(pl.DataFrame, "write_csv", boom)
    with pytest.raises(FloeError, match=r"^Read-only file system \(os error 30\)$"):
        write_rejected(pl.DataFrame({"id": ["1"]}), LOCAL, f"local://{tmp_path}")
