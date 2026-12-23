"""`floe contract diff`: does a sample file still match an entity's contract."""

import json
from dataclasses import asdict
from itertools import chain
from pathlib import Path
from typing import get_args

import polars as pl

from floe.checks.cast import cast_column
from floe.checks.mismatch import declared_names, json_input_columns, plan_mismatch
from floe.checks.normalize import (
    normalize_columns,
    normalize_name,
    resolve_strategy,
    source_names,
)
from floe.config.types import EntityConfig
from floe.contract.changes import Change, Kind
from floe.errors import FloeRunError
from floe.read.json import parse_selector
from floe.read.xml import parse_selector as parse_xml_selector
from floe.read.xml import xml_columns
from floe.run.file import read_chunks

_KINDS: tuple[Kind, ...] = get_args(Kind)
_XML_PROBE_ROWS = 10_000  # the sample rows whose element names are unioned


def _xml_root(selector: str) -> str | None:
    """The row child element an XML selector reads first (its local name); None for an attribute."""
    try:
        is_attribute, name = parse_xml_selector(selector)[0]
    except ValueError:  # the reader rejects it
        return None
    return None if is_attribute else name.rpartition(":")[2]


def _root(selector: str) -> str:
    """The top-level key a JSON selector reads."""
    try:
        return str(parse_selector(selector)[0])
    except ValueError:  # the reader rejects it
        return selector


def diff_entity(entity: EntityConfig, path: Path) -> list[Change]:
    """Each difference between the file and the contract, classed as the contract edit it calls for."""
    src, columns = entity.source, entity.schema_.columns
    strategy = resolve_strategy(entity.schema_)
    names = source_names(columns, strategy)
    chunks = read_chunks(entity, path, names)
    if src.format == "json":
        probe = json_input_columns(path, src.options.json_mode or "array")
    elif src.format == "xml":  # the run compares the first row's columns
        probe = xml_columns(path, src.options)
    else:
        first = next(chunks)
        probe, chunks = list(first[1].columns), chain([first], chunks)
    declared = declared_names(entity)
    # a JSON file without records has no columns to compare, as in the run
    mismatch = plan_mismatch(entity, declared, declared if probe is None else probe)
    # a nested selector is matched by its top-level key, which the run does not compare
    pairs = list(zip(names, columns, strict=True))
    roots = {n: normalize_name(_root(c.source or c.name), strategy) for n, c in pairs if src.format == "json"}
    if src.format == "xml":  # an attribute selector reads no element, so the probe cannot judge it
        xml_roots = {n: _xml_root(c.source or c.name) for n, c in pairs}
        roots = {n: normalize_name(r, strategy) for n, r in xml_roots.items() if r is not None}
    # a nested selector is judged over the sample: one row cannot show it is absent
    seen = xml_columns(path, src.options, _XML_PROBE_ROWS) if src.format == "xml" else probe
    inputs = {normalize_name(n, strategy) for n in seen or []}
    # an XML root is judged on its own: a nested selector may normalise to its root's name
    exempt = src.format == "json"
    gone = {n for n, r in roots.items() if probe is not None and r not in ((n, *inputs) if exempt else inputs)}
    missing = set(mismatch.missing) | gone
    out = [Change("breaking", f"schema.columns[{c.name}]", "missing from the file") for n, c in pairs if n in missing]
    out += [
        Change("additive", f"schema.columns[{n}]", "extra in the file")
        for n in mismatch.extra
        if n not in roots.values()
    ]
    present = [(n, c) for n, c in pairs if n not in missing]
    rows, ragged_rows = 0, 0
    bad, nulls = dict.fromkeys(names, 0), dict.fromkeys(names, 0)
    for _, raw, ragged in chunks:
        df = normalize_columns(raw, strategy)
        rows += df.height
        ragged_rows += 0 if ragged is None else int(ragged.sum())
        checked = [(n, c) for n, c in present if n in df.columns]
        types = df.schema  # built on each access, so not once per column
        # nulls on the typed value, as the run's not_null; a value that does not cast is reported once, as a cast error
        try:
            casts = [cast_column(n, c.column_type, src.cast_mode, types[n]) for n, c in checked]
            counts = (
                df.select(
                    *(m.sum().alias(f"bad{i}") for i, (_, m) in enumerate(casts)),
                    *((t.is_null() & ~m).sum().alias(f"null{i}") for i, (t, m) in enumerate(casts)),
                ).row(0)
                if casts
                else ()
            )
        except pl.exceptions.InvalidOperationError as err:
            raise FloeRunError(
                f"entity.name={entity.name} cast failed: {err}",
                code="run_invalid_input",
            ) from err
        for i, (n, _) in enumerate(checked):
            bad[n] += int(counts[i] or 0)
            nulls[n] += int(counts[len(checked) + i] or 0)
    if ragged_rows:  # the run rejects them as `csv_read_error`
        out.append(Change("breaking", "file", f"{ragged_rows} of {rows} row(s) have more fields than the header"))
    for n, c in present:
        if bad[n]:  # the run would reject them as `cast_error`
            out.append(
                Change(
                    "breaking",
                    f"schema.columns[{c.name}].type",
                    f"{c.column_type}: {bad[n]} of {rows} value(s) do not cast",
                )
            )
        if c.nullable is False and nulls[n]:
            out.append(
                Change("loosening", f"schema.columns[{c.name}].nullable", f"{nulls[n]} of {rows} value(s) are null")
            )
    return sorted(out, key=lambda c: (_KINDS.index(c.kind), c.path))


def render_diff(entity: str, input: str, changes: list[Change], fmt: str) -> str:
    if fmt == "json":
        findings = [asdict(c) for c in changes]
        return json.dumps({"entity": entity, "input": input, "findings": findings}, indent=2)
    if not changes:
        return f"{entity}: {input} matches the contract"
    return "\n".join(
        f"{kind}:\n" + "\n".join(f"  {entity}: {c.path}: {c.detail}" for c in group)
        for kind in _KINDS
        if (group := [c for c in changes if c.kind == kind])
    )
