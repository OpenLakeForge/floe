"""`floe contract diff`: does a sample file still match an entity's contract."""

import json
from dataclasses import asdict
from itertools import chain
from pathlib import Path
from typing import get_args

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
from floe.read import json as json_read
from floe.read import xml as xml_read
from floe.read.xml import xml_columns
from floe.run.file import read_chunks

_KINDS: tuple[Kind, ...] = get_args(Kind)


def _root(fmt: str, selector: str) -> str:
    """The top-level key a JSON or XML selector reads; "" for an XML attribute of the row."""
    try:
        if fmt == "json":
            return str(json_read.parse_selector(selector)[0])
        attribute, name = xml_read.parse_selector(selector)[0]
        return (
            "" if attribute else name.rpartition(":")[2]
        )  # local name, as the reader matches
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
    elif src.format == "xml":
        probe = xml_columns(path, src.options)
    else:
        first = next(chunks)
        probe, chunks = list(first[1].columns), chain([first], chunks)
    declared = declared_names(entity)
    # a JSON file without records has no columns to compare, as in the run
    mismatch = plan_mismatch(entity, declared, declared if probe is None else probe)
    # a nested selector is matched by its top-level key, which the run does not compare
    nested = src.format in ("json", "xml")
    pairs = list(zip(names, columns, strict=True))
    roots = {n: normalize_name(_root(src.format, c.source or c.name), strategy) for n, c in pairs if nested}  # fmt: skip
    inputs = {normalize_name(n, strategy) for n in probe or []}
    # the XML probe sees only the first row, so a nested XML selector is never reported missing, as in the run
    gone = {n for n, r in roots.items() if src.format == "json" and probe is not None and r not in ("", n, *inputs)}  # fmt: skip
    missing = set(mismatch.missing) | gone
    out = [Change("breaking", f"schema.columns[{c.name}]", "missing from the file") for n, c in pairs if n in missing]  # fmt: skip
    out += [Change("additive", f"schema.columns[{n}]", "extra in the file") for n in mismatch.extra if n not in roots.values()]  # fmt: skip
    present = [(n, c) for n, c in pairs if n not in missing]
    rows, ragged_rows = 0, 0
    bad, nulls = dict.fromkeys(names, 0), dict.fromkeys(names, 0)
    for _, raw, ragged in chunks:
        df = normalize_columns(raw, strategy)
        rows += df.height
        ragged_rows += 0 if ragged is None else int(ragged.sum())
        for n, c in present:
            if n in df.columns:
                mask = cast_column(n, c.column_type, src.cast_mode, df.schema[n])[1]
                bad[n] += int(df.select(mask.sum()).item() or 0)
                nulls[n] += df[n].null_count()
    if ragged_rows:  # the run rejects them as `csv_read_error`
        out.append(Change("breaking", "file", f"{ragged_rows} of {rows} row(s) have more fields than the header"))  # fmt: skip
    for n, c in present:
        if bad[n]:  # the run would reject them as `cast_error`
            out.append(Change("breaking", f"schema.columns[{c.name}].type", f"{c.column_type}: {bad[n]} of {rows} value(s) do not cast"))  # fmt: skip
        if c.nullable is False and nulls[n]:
            out.append(Change("loosening", f"schema.columns[{c.name}].nullable", f"{nulls[n]} of {rows} value(s) are null"))  # fmt: skip
    return sorted(out, key=lambda c: (_KINDS.index(c.kind), c.path))


def render_diff(entity: str, input: str, changes: list[Change], fmt: str) -> str:
    if fmt == "json":
        findings = [asdict(c) for c in changes]
        return json.dumps({"entity": entity, "input": input, "findings": findings}, indent=2)  # fmt: skip
    if not changes:
        return f"{entity}: {input} matches the contract"
    return "\n".join(
        f"{kind}:\n" + "\n".join(f"  {entity}: {c.path}: {c.detail}" for c in group)
        for kind in _KINDS
        if (group := [c for c in changes if c.kind == kind])
    )
