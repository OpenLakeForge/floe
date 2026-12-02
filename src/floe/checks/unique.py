"""Unique keys within a file and across the files of one run."""
# pyarrow ships no type stubs, so strict pyright cannot see its types.
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal

import polars as pl
import polars.selectors as cs
import pyarrow as pa

from floe.checks.rows import RowCheck
from floe.config.types import PolicySeverity

SAMPLE_LIMIT = 5
_SEEN = "__floe_seen"
_COUNT = "__floe_count"
_BITS = "_bits"  # suffix of the bit-pattern column that keys a float column


@dataclass(frozen=True)
class UniqueSample:
    values: dict[str, str]
    count: int


@dataclass(frozen=True)
class UniqueResult:
    """Result of a unique check; every duplicate is a batch duplicate (no target history)."""

    columns: list[str]
    duplicates_count: int
    samples: list[UniqueSample]
    target_duplicates_count: int = 0  # duplicates of keys seeded from the existing sink


def resolve_unique_keys(
    unique_keys: Sequence[Sequence[str]] | None,
    primary_key: Sequence[str] | None,
) -> list[list[str]]:
    """Resolve the unique keys: `unique_keys`, then the primary key.

    Names are trimmed; empty and repeated keys are dropped.
    """
    resolved: list[list[str]] = []
    for key in [*(unique_keys or []), *([primary_key] if primary_key else [])]:
        names = [c.strip() for c in key]
        if names and names not in resolved:
            resolved.append(names)
    return resolved


def _float_bits(s: pl.Series) -> pl.Series:
    """Reinterpret a float as its bits: Polars cannot, so view the Arrow buffer."""
    return pl.Series(s.cast(pl.Float64).to_arrow().view(pa.uint64()))


def _text(value: object) -> str:
    """Text form of a key value."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        if not math.isfinite(value):
            return "NaN" if math.isnan(value) else str(value).replace("infinity", "inf")
        return format(Decimal(repr(value)).normalize(), "f")
    if isinstance(value, datetime):
        if not value.microsecond:
            spec = "seconds"
        else:
            spec = "milliseconds" if value.microsecond % 1000 == 0 else "microseconds"
        return value.replace(tzinfo=None).isoformat(sep=" ", timespec=spec)
    return str(value)


@dataclass
class _Constraint:
    columns: list[str]
    seen: pl.DataFrame
    dup_counts: list[pl.DataFrame] = field(default_factory=list[pl.DataFrame])
    duplicates: int = 0
    target: int = 0
    seeded: pl.DataFrame = field(default_factory=pl.DataFrame)

    @property
    def ids(self) -> list[str]:
        """Positional names, so key columns named like our temporaries or regexes stay literal."""
        return [f"k{i}" for i in range(len(self.columns))]


class UniqueTracker:
    """Keeps the keys seen so far, so a key repeated in a later file is a duplicate too."""

    def __init__(self, keys: Sequence[Sequence[str]], severity: PolicySeverity) -> None:
        self._severity: PolicySeverity = severity
        self._constraints = [_Constraint(list(k), pl.DataFrame()) for k in keys]

    @property
    def keys(self) -> list[list[str]]:
        return [list(c.columns) for c in self._constraints]

    def check(self, df: pl.DataFrame, skip: pl.Series | None = None) -> list[RowCheck]:
        """One `RowCheck` per constraint for the rows of the next file, in constraint order.

        Pass every row. A row `skip` marks (another check rejects it) or with a NULL in any key
        column is skipped: never a duplicate, never remembered, so the valid row after it is the first.
        A row a reject/abort constraint flags is skipped by the others too: it claims no key anywhere.
        """
        cs = self._constraints
        keys = [self._keys(c, df) for c in cs]
        ok = [k.select(pl.all_horizontal(pl.all().is_not_null()))[c.ids[0]] for c, k in zip(cs, keys, strict=True)]  # fmt: skip
        base = (
            pl.Series([True] * df.height, dtype=pl.Boolean) if skip is None else ~skip
        )
        hits = [
            self._hits(c, k, o & base) for c, k, o in zip(cs, keys, ok, strict=True)
        ]
        if self._severity == "warn" or len(cs) < 2:
            dups = [self._dups(k, o & base, h) for k, o, h in zip(keys, ok, hits, strict=True)]  # fmt: skip
            return [self._apply(c, k, o & base, d) for c, k, o, d in zip(cs, keys, ok, dups, strict=True)]  # fmt: skip
        accepted = base & self._settle(keys, [o & base for o in ok], hits)
        # flagged where an accepted earlier row (or an earlier file) holds the key: chunking-proof
        at = pl.int_range(df.height, eager=True)
        dups = [o & base & (h | (self._twin(k, o & accepted) < at).fill_null(False)) for k, o, h in zip(keys, ok, hits, strict=True)]  # fmt: skip
        return [self._apply(c, k, o & accepted, d) for c, k, o, d in zip(cs, keys, ok, dups, strict=True)]  # fmt: skip

    @staticmethod
    def _settle(keys: list[pl.DataFrame], valid: list[pl.Series], hits: list[pl.Series]) -> pl.Series:  # fmt: skip
        """Rows no reject/abort constraint flags: no earlier file and no accepted earlier row holds one of their keys.

        Only rows whose key repeats within the chunk depend on order; those are settled in one pass.
        """
        hit = pl.select(pl.any_horizontal(hits)).to_series()
        repeat = [v & k.select(pl.struct(k.columns).is_duplicated().over(pl.lit(v))).to_series() for k, v in zip(keys, valid, strict=True)]  # fmt: skip
        contested = pl.select(pl.any_horizontal(repeat)).to_series() & ~hit
        lost = [False] * len(hit)
        if contested.any():
            # ponytail: a Python pass over the contested rows, linear; vectorise if it shows in profiles
            # a float key compares by its bits column, so a NaN key matches itself
            cols = [[c for c in k.columns if c + _BITS not in k.columns] for k in keys]
            rows = [
                k.select(c).filter(contested).rows()
                for k, c in zip(keys, cols, strict=True)
            ]
            live = [v.filter(contested).to_list() for v in valid]
            held: list[set[tuple[object, ...]]] = [set() for _ in keys]
            for j, i in enumerate(contested.arg_true().to_list()):
                mine = [
                    (c, r[j])
                    for c, (r, v) in enumerate(zip(rows, live, strict=True))
                    if v[j]
                ]
                if any(key in held[c] for c, key in mine):
                    lost[i] = True
                else:
                    for c, key in mine:
                        held[c].add(key)
        return ~hit & ~pl.Series(lost, dtype=pl.Boolean)

    def snapshot(self) -> list[tuple[pl.DataFrame, list[pl.DataFrame], int, int]]:
        """The state `restore` goes back to: a file that is rejected as unreadable leaves no keys."""
        return [
            (c.seen, list(c.dup_counts), c.duplicates, c.target)
            for c in self._constraints
        ]

    def restore(
        self, snapshot: list[tuple[pl.DataFrame, list[pl.DataFrame], int, int]]
    ) -> None:
        for c, (seen, counts, dups, target) in zip(
            self._constraints, snapshot, strict=True
        ):
            c.seen, c.dup_counts, c.duplicates, c.target = (
                seen,
                list(counts),
                dups,
                target,
            )

    def seed(self, df: pl.DataFrame) -> None:
        """Remember the keys of rows already in the sink (append mode); a later hit is a target duplicate."""
        for c in self._constraints:
            if all(n in df.columns for n in c.columns):
                keys = self._keys(c, df)
                valid = keys.select(pl.all_horizontal(pl.all().is_not_null()))[c.ids[0]]
                fresh = keys.filter(valid).unique()
                c.seen = pl.concat([c.seen, fresh]).unique() if c.seen.width else fresh
                # Iceberg seeds chunk by chunk: keys the batch already holds stay batch keys
                c.seeded = (
                    pl.concat([c.seeded, fresh]).unique() if c.seeded.width else fresh
                )

    @staticmethod
    def _keys(c: _Constraint, df: pl.DataFrame) -> pl.DataFrame:
        keys = pl.DataFrame(
            [df[n].alias(k) for n, k in zip(c.columns, c.ids, strict=True)]
        )
        # Float keys compare by bits: -0.0 differs from 0.0, NaN payloads differ; key on the bits too
        return keys.with_columns(
            pl.col(k).map_batches(_float_bits, return_dtype=pl.UInt64).alias(k + _BITS)
            for k in c.ids
            if keys.schema[k].is_float()
        )

    def _hits(self, c: _Constraint, keys: pl.DataFrame, valid: pl.Series) -> pl.Series:
        """Rows whose key was recorded by an earlier file or the sink."""
        if not (
            valid.any() and c.seen.width
        ):  # all-null (Null dtype) frames cannot join the seen keys
            return pl.Series([False] * keys.height, dtype=pl.Boolean)
        hit = keys.join(
            c.seen.with_columns(pl.lit(True).alias(_SEEN)),
            on=keys.columns,
            how="left",
            maintain_order="left",
        )[_SEEN]
        return valid & hit.fill_null(False)

    @staticmethod
    def _dups(keys: pl.DataFrame, valid: pl.Series, hit: pl.Series) -> pl.Series:
        """Valid rows that repeat an earlier valid row's key, or hit a recorded one."""
        if not valid.any():
            return valid
        # first among the valid rows: a skipped row with the same key comes before it
        first = keys.select(pl.struct(keys.columns).is_first_distinct().over(pl.lit(valid))).to_series()  # fmt: skip
        return valid & (~first | hit)

    @staticmethod
    def _twin(keys: pl.DataFrame, valid: pl.Series) -> pl.Series:
        """Per row, the index of the first valid row with its key."""
        at = keys.with_columns(valid.alias("__v"), pl.int_range(pl.len()).alias("__i"))
        return at.select(pl.when(pl.col("__v")).then(pl.col("__i")).min().over(keys.columns)).to_series()  # fmt: skip

    def _apply(self, c: _Constraint, keys: pl.DataFrame, valid: pl.Series, dup: pl.Series) -> RowCheck:  # fmt: skip
        """Record the keys of the valid rows that are not duplicates, and count the duplicates."""
        if valid.any():
            fresh = keys.filter(valid & ~dup)
            c.seen = pl.concat([c.seen, fresh]) if c.seen.width else fresh
        if dup.any():
            dups = keys.filter(dup)
            c.duplicates += dups.height
            if c.seeded.width:
                c.target += dups.join(c.seeded, on=keys.columns, how="semi").height
            c.dup_counts.append(dups.group_by(keys.columns).len(_COUNT))
        single = len(c.columns) == 1
        name = c.columns[0] if single else f"[{','.join(c.columns)}]"
        message = "duplicate value" if single else "duplicate key"
        key = () if single else tuple(c.columns)
        return RowCheck("unique", name, message, dup, self._severity, key)

    def results(self) -> list[UniqueResult]:
        """Per constraint, the top `SAMPLE_LIMIT` keys by count, ties by the key values (numbers numerically, strings by code point)."""
        return [self._result(c) for c in self._constraints]

    def _result(self, c: _Constraint) -> UniqueResult:
        if not c.dup_counts:
            return UniqueResult(c.columns, 0, [])
        parts = pl.concat(c.dup_counts)
        counts = parts.group_by(parts.columns[:-1]).agg(pl.col(_COUNT).sum())
        by = [_COUNT, *counts.columns[:-1]]
        top = counts.sort(by, descending=[True] + [False] * (len(by) - 1)).head(
            SAMPLE_LIMIT
        )
        samples = [  # at most SAMPLE_LIMIT rows
            UniqueSample(
                {n: _text(row[k]) for n, k in zip(c.columns, c.ids, strict=True)},
                row[_COUNT],
            )
            for row in top.iter_rows(named=True)
        ]
        return UniqueResult(c.columns, c.duplicates, samples, c.target)


def seed_from_history(
    tracker: UniqueTracker,
    history: pl.LazyFrame,
    batch: pl.DataFrame,
    stored: Mapping[str, str],
) -> None:
    """Seed `tracker` with the keys of `history` that `batch` also holds; `stored` maps runtime to history names.

    A history key the batch lacks is never hit, so the flags match a full-history comparison while memory follows the
    batch: `history` is streamed, key columns only. The join matches -0.0 to 0.0 and NaN to any
    NaN; the tracker then compares float bits, so those extra keys are never hit.
    A key with a column `history` lacks (`add_columns` adds it on write) is skipped: historical
    rows hold NULL there, which never duplicates.
    """
    columns = set(history.collect_schema().names())
    for key in tracker.keys:
        names = [stored.get(c, c) for c in key]
        if not columns.issuperset(names):
            continue
        # positional names (k0, b0, ...): no stored column name can collide with a temporary
        ids = [f"k{i}" for i in range(len(key))]
        distinct = (
            # by_name: a column named like a pattern (`*`, `^...$`) is selected literally
            batch.select(cs.by_name(c).alias(k) for c, k in zip(key, ids, strict=True))
            .drop_nulls()
            .unique()
        )
        if not distinct.height:  # all-NULL keys are never checked; nothing to look up
            continue
        # distinct by float bits, as the tracker keys them: `unique` on a float merges -0.0 with 0.0
        floats = [k for c, k in zip(key, ids, strict=True) if batch.schema[c].is_float()]  # fmt: skip
        bits = {f"b{k}": pl.col(k).map_batches(_float_bits, return_dtype=pl.UInt64, is_elementwise=True) for k in floats}  # fmt: skip
        subset = [k for k in ids if k not in floats] + list(bits)
        scan = history.select(cs.by_name(n).alias(k) for n, k in zip(names, ids, strict=True))  # fmt: skip
        # the history's dtypes can differ (unsigned widened, datetimes in us); a key its type
        # cannot hold casts to NULL, which never matches
        lookup = distinct.cast(scan.collect_schema(), strict=False).lazy()
        hits = (
            scan.join(lookup, on=ids, how="semi")
            .with_columns(**bits)
            # distinct keys only: memory follows the batch, not the history
            .unique(subset)
            .drop(*bits)
            .collect(engine="streaming")
        )
        back = pl.Schema({k: batch.schema[c] for c, k in zip(key, ids, strict=True)})
        tracker.seed(hits.cast(back).rename(dict(zip(ids, key, strict=True))))
