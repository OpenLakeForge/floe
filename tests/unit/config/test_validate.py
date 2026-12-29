"""Expected messages come from Rust 0.7 `floe validate`, except the domain-default key rules, `time` and `bucket`."""

import textwrap
from pathlib import Path

import pytest

from floe.config.parse import parse_config
from floe.config.types import BUILTIN_RULES
from floe.config.validate import validate_config, validate_entities
from floe.errors import FloeConfigError

ALLOWED = "string, number, boolean, datetime, date"


def check(
    tmp_path: Path,
    schema: str,
    version: str = "0.2",
    fmt: str = "csv",
    sink: str = "{accepted: {format: parquet, path: out}}",
    catalogs: str = "",
    partitioning: str = "",
    options: str = "{}",
    policy: str = "{severity: warn}",
    extra: str = "",
) -> None:
    path = tmp_path / "config.yml"
    path.write_text(
        catalogs
        + textwrap.dedent(f"""
        version: "{version}"
        entities:
        - name: orders
          source: {{format: {fmt}, path: in.csv, options: {options}{partitioning}}}
          sink: {sink}
          policy: {policy}
          schema: {schema}
        """)
        + extra
    )
    validate_entities(parse_config(path))


COLS = "columns: [{name: id, type: string}, {name: amt, type: number}]"
CATALOG = (
    "storages: {default: s, definitions: [{name: s, type: s3, bucket: b, region: r}]}\n"
    "catalogs: {default: c, definitions: [{name: c, type: rest, uri: u}]}"
)


@pytest.mark.parametrize(
    ("schema", "message"),
    [
        (
            "{columns: [{name: id, type: 'string '}]}",
            f"schema.columns[0].type=string  is unsupported for column id (allowed: {ALLOWED})",
        ),
        (
            "{columns: [{name: id, type: time}]}",
            f"schema.columns[0].type=time is unsupported for column id (allowed: {ALLOWED})",
        ),
        (
            "{columns: [{name: id, type: string}], normalize_columns: {strategy: ' lower'}}",
            ("schema.normalize_columns.strategy= lower is unsupported (allowed: snake_case, lower, camel_case, none)"),
        ),
        (
            f"{{{COLS}, mismatch: {{extra_columns: fill_nulls}}}}",
            ("schema.mismatch.extra_columns=fill_nulls is unsupported (allowed: reject_file, ignore)"),
        ),
        (f"{{{COLS}, primary_key: []}}", "schema.primary_key must not be empty"),
        (
            f"{{{COLS}, primary_key: [id, id]}}",
            "schema.primary_key has duplicate column id",
        ),
        (
            f"{{{COLS}, primary_key: [zz]}}",
            "schema.primary_key[0]=zz references unknown schema column",
        ),
        (
            "{columns: [{name: id, type: string, nullable: true}], primary_key: [id]}",
            "schema.primary_key column id cannot set nullable=true",
        ),
        (
            f"{{{COLS}, unique_keys: [[id], []]}}",
            "schema.unique_keys[1] must not be empty",
        ),
        (
            f"{{{COLS}, unique_keys: [[id, id]]}}",
            "schema.unique_keys[0] has duplicate column id",
        ),
        (
            f"{{{COLS}, unique_keys: [[id, zz]]}}",
            "schema.unique_keys[0][1]=zz references unknown schema column",
        ),
        (
            f"{{{COLS}, schema_evolution: {{mode: add_columns}}}}",
            "schema.schema_evolution.mode=add_columns requires sink.accepted.format=iceberg",
        ),
    ],
)
def test_schema_errors(tmp_path: Path, schema: str, message: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, schema)
    assert str(err.value) == f"entity.name=orders {message}"


@pytest.mark.parametrize(
    ("pii", "message"),
    [
        ("{name: zz, strategy: nullify}", "pii.columns: zz is not a schema column"),
        (
            "{name: amt, strategy: hash}",
            (
                "pii.columns[name=amt].strategy=hash can only be applied to string columns "
                "(declared type=number); use strategy=nullify or strategy=drop instead"
            ),
        ),
        (
            "{name: id, strategy: redact}",
            (
                "pii.columns[name=id].strategy=redact cannot be applied to a unique-key column: "
                "the strategy collapses or removes values, violating uniqueness constraints"
            ),
        ),
    ],
)
def test_pii_errors(tmp_path: Path, pii: str, message: str) -> None:
    path = tmp_path / "config.yml"
    path.write_text(
        textwrap.dedent(f"""
        version: "0.2"
        entities:
        - name: orders
          source: {{format: csv, path: in.csv}}
          sink: {{accepted: {{format: parquet, path: out}}}}
          policy: {{severity: warn}}
          schema: {{{COLS}, primary_key: [id]}}
          pii: {{columns: [{pii}]}}
        """)
    )
    with pytest.raises(FloeConfigError) as err:
        validate_entities(parse_config(path))
    assert str(err.value) == f"entity.name=orders {message}"


def test_evolution_old_version(tmp_path: Path) -> None:
    with pytest.raises(FloeConfigError, match='requires root.version >= "0.2"'):
        check(tmp_path, f"{{{COLS}, schema_evolution: {{mode: strict}}}}", "0.1")


def test_d21_version_follows_floe(tmp_path: Path) -> None:
    check(tmp_path, f"{{{COLS}}}", "0.9")
    check(tmp_path, f"{{{COLS}}}", "0.10")
    check(tmp_path, f"{{{COLS}}}", "1.0")
    check(tmp_path, f"{{{COLS}}}", "1.9")
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", "1.10")
    assert str(err.value) == "root.version=1.10 is unsupported (newer than Floe 1.9)"


def test_json_column_limit(tmp_path: Path) -> None:
    columns = ", ".join(f"{{name: c{i}, type: string}}" for i in range(1025))
    with pytest.raises(FloeConfigError, match="has 1025 entries"):
        check(tmp_path, f"{{columns: [{columns}]}}", fmt="json")


@pytest.mark.parametrize(
    ("fmt", "columns", "message"),
    [
        (
            "csv",
            "[{name: A B, type: string}, {name: a_b, type: string}]",
            "A B and a_b -> a_b",
        ),
        (
            "json",
            "[{name: order_id, type: string}, {name: order_id2, source: order.id, type: string}]",
            "order_id and order_id2 (source order.id) -> order_id",
        ),
        (
            "xml",
            "[{name: order_id, type: string}, {name: order_id2, source: order/id, type: string}]",
            "order_id and order_id2 (source order/id) -> order_id",
        ),
    ],
)
def test_columns_that_normalise_to_one_name_fail_validation(
    tmp_path: Path, fmt: str, columns: str, message: str
) -> None:
    schema = f"{{columns: {columns}, normalize_columns: {{enabled: true}}}}"
    options = "{row_tag: row}" if fmt == "xml" else "{}"
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, schema, fmt=fmt, options=options)
    assert str(err.value) == f"entity.name=orders column source collision: {message}"


def test_output_column_name_collision_fails_validation(tmp_path: Path) -> None:
    columns = "[{name: a, source: X, type: string}, {name: A, type: string}]"
    schema = f"{{columns: {columns}, normalize_columns: {{enabled: true}}}}"
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, schema)
    assert str(err.value) == "entity.name=orders output column name collision: a and A -> a"
    assert err.value.code == "config_duplicate"


def test_valid_spellings(tmp_path: Path) -> None:
    check(
        tmp_path,
        "{columns: [{name: id, type: Int-64}, {name: t, type: TIMESTAMP}],"
        " normalize_columns: {strategy: Snake-Case}, primary_key: [' id '],"
        " unique_keys: [[id, t]]}",
    )


def test_add_columns_on_iceberg(tmp_path: Path) -> None:
    check(
        tmp_path,
        f"{{{COLS}, schema_evolution: {{mode: add_columns}}}}",
        sink="{accepted: {format: iceberg, path: out, iceberg: {}}}",
        catalogs=CATALOG,
    )


def test_d2_iceberg_accepts_merge(tmp_path: Path) -> None:
    check(
        tmp_path,
        f"{{{COLS}, primary_key: [id]}}",
        sink="{write_mode: merge_scd2, accepted: {format: iceberg, path: out, iceberg: {}, merge: {scd2: {}}}}",
        catalogs=CATALOG,
    )


def test_scd2_empty_column_is_not_defaulted(tmp_path: Path) -> None:
    sink = "{write_mode: merge_scd2, accepted: {format: iceberg, path: out, merge: {scd2: {valid_to_column: ''}}}}"
    with pytest.raises(FloeConfigError, match="scd2.valid_to_column must not be empty"):
        check(tmp_path, f"{{{COLS}, primary_key: [id]}}", sink=sink)


def test_empty_iceberg_catalog_is_not_defaulted(tmp_path: Path) -> None:
    path = tmp_path / "config.yml"
    path.write_text(
        textwrap.dedent(f"""
        version: "0.2"
        catalogs: {{default: c, definitions: [{{name: c, type: rest, uri: u}}]}}
        entities:
        - name: orders
          source: {{format: csv, path: in.csv}}
          sink: {{accepted: {{format: iceberg, path: out, iceberg: {{catalog: ''}}}}}}
          policy: {{severity: warn}}
          schema: {{{COLS}}}
        """)
    )
    with pytest.raises(FloeConfigError, match="references unknown catalog $"):
        validate_entities(parse_config(path))


@pytest.mark.parametrize(
    ("sink", "message"),
    [
        (
            "{accepted: {format: delta, path: out, partition_by: [nope]}}",
            "sink.accepted.partition_by[0]=nope references unknown schema column",
        ),
        (
            "{accepted: {format: delta, path: out, partition_by: [id, id]}}",
            "sink.accepted.partition_by has duplicate column id",
        ),
        (
            "{accepted: {format: delta, path: out, partition_spec: [{column: id}]}}",
            "sink.accepted.partition_spec is only supported for sink.accepted.format=iceberg",
        ),
        (
            "{accepted: {format: delta, path: out, partition_by: [id], partition_spec: [{column: id}]}}",
            "sink.accepted.partition_by and sink.accepted.partition_spec are mutually exclusive",
        ),
        (
            "{write_mode: merge_scd2, accepted: {format: delta, path: out}}",
            "sink.write_mode=merge_scd2 is not supported by sink.accepted.format=delta",
        ),
        (
            "{accepted: {format: duckdb, duckdb: {connection: 'md:x'}}}",
            "sink.accepted.format=duckdb is not supported in 0.8",
        ),
        (
            "{write_mode: merge_scd1, accepted: {format: parquet, path: out}}",
            "sink.write_mode=merge_scd1 is not supported by sink.accepted.format=parquet",
        ),
        (
            "{accepted: {format: parquet, path: out, merge: {ignore_columns: [amt]}}}",
            "sink.accepted.merge requires sink.accepted.format=iceberg",
        ),
        (
            "{accepted: {format: parquet, path: out, partition_by: [id]}}",
            (
                "sink.accepted.partition_by is not supported in 0.8; "
                "use sink.accepted.partition_spec with sink.accepted.format=iceberg"
            ),
        ),
        (
            "{accepted: {format: iceberg, path: out, partition_spec: [{column: id, transform: 'bucket(16)'}]}}",
            (
                "sink.accepted.partition_spec[0].transform=bucket(16) is unsupported "
                "(allowed: identity, year, month, day, hour, bucket)"
            ),
        ),
        (
            "{accepted: {format: iceberg, path: out, partition_spec: [{column: id, transform: bucket}]}}",
            "sink.accepted.partition_spec[0].num_buckets is required for transform=bucket",
        ),
        (
            "{accepted: {format: iceberg, path: out, partition_spec: [{column: id, transform: Bucket, num_buckets: 0}]}}",
            "sink.accepted.partition_spec[0].num_buckets must be greater than 0",
        ),
        (
            "{accepted: {format: iceberg, path: out, partition_spec: [{column: id, transform: day, num_buckets: 4}]}}",
            "sink.accepted.partition_spec[0].num_buckets is only supported with transform=bucket",
        ),
        (
            "{accepted: {format: iceberg, path: out, partition_spec: [{column: id, num_buckets: 4}]}}",
            "sink.accepted.partition_spec[0].num_buckets is only supported with transform=bucket",
        ),
    ],
)
def test_sink_errors(tmp_path: Path, sink: str, message: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}, primary_key: [id]}}", sink=sink)
    assert str(err.value) == f"entity.name=orders {message}"


def test_delta_accepted(tmp_path: Path) -> None:
    sink = "{accepted: {format: delta, path: out, partition_by: [id]}}"
    check(tmp_path, f"{{{COLS}}}", sink=sink)


UNITY = (
    "storages: {default: s, definitions: [{name: s, type: s3, bucket: b, region: r}, {name: loc, type: local}, "
    "{name: a, type: adls, account: x, container: c}, {name: g, type: gcs, bucket: b}]}\n"
    "catalogs: {default: u, definitions: [{name: u, type: unity, host: h, catalog: c, schema: s, token: t}, "
    "{name: r, type: rest, uri: x}]}"
)


def unity_sink(delta: str = "{catalog: u, schema: s, table: t}", fmt: str = "delta", storage: str = "s") -> str:
    return f"{{accepted: {{format: {fmt}, path: out, storage: {storage}, delta: {delta}}}}}"


def test_delta_unity_accepted(tmp_path: Path) -> None:
    check(tmp_path, f"{{{COLS}}}", sink=unity_sink("{schema: s, table: t}"), catalogs=UNITY)


@pytest.mark.parametrize(
    ("sink", "message", "code"),
    [
        (
            unity_sink("{catalog: u, table: t}"),
            "sink.accepted.delta.schema is required",
            "config_missing_key",
        ),
        (
            unity_sink("{catalog: u, schema: s}"),
            "sink.accepted.delta.table is required",
            "config_missing_key",
        ),
        (
            unity_sink("{catalog: nope, schema: s, table: t}"),
            "sink.accepted.delta.catalog references unknown catalog nope",
            "config_unknown_reference",
        ),
        (
            unity_sink("{catalog: r, schema: s, table: t}"),
            "sink.accepted.delta.catalog=r must be a unity catalog (got rest)",
            "config_conflict",
        ),
        (
            unity_sink(storage="loc"),
            "sink.accepted.delta requires s3 storage (got local)",
            "config_not_supported",
        ),
        (
            unity_sink(storage="a"),
            "sink.accepted.format=delta is not supported on adls storage yet",
            "config_not_supported",
        ),
        (
            unity_sink(storage="g"),
            "sink.accepted.format=delta is not supported on gcs storage yet",
            "config_not_supported",
        ),
        (
            unity_sink(fmt="parquet"),
            "sink.accepted.delta is only supported for sink.accepted.format=delta",
            "config_conflict",
        ),
        (
            "{accepted: {format: iceberg, path: out, iceberg: {catalog: u, namespace: n, table: t}}}",
            "sink.accepted.iceberg.catalog=u is a unity catalog, which only sink.accepted.format=delta supports",
            "config_conflict",
        ),
    ],
)
def test_delta_unity_errors(tmp_path: Path, sink: str, message: str, code: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", sink=sink, catalogs=UNITY)
    assert str(err.value) == f"entity.name=orders {message}"
    assert err.value.code == code


def test_delta_unity_needs_a_catalog_or_a_default(tmp_path: Path) -> None:
    catalogs = UNITY.replace("default: u, ", "")
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", sink=unity_sink("{schema: s, table: t}"), catalogs=catalogs)
    assert (
        str(err.value) == "entity.name=orders sink.accepted.delta.catalog is required when no catalogs.default is set"
    )


def test_delta_rejects_add_columns(tmp_path: Path) -> None:
    schema = f"{{{COLS}, schema_evolution: {{mode: add_columns}}}}"
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, schema, sink="{accepted: {format: delta, path: out}}")
    assert (
        str(err.value)
        == "entity.name=orders schema.schema_evolution.mode=add_columns requires sink.accepted.format=iceberg"
    )


def test_scd2_column_collides_with_normalised_schema_name(tmp_path: Path) -> None:
    sink = (
        "{write_mode: merge_scd2, accepted: {format: iceberg, path: out, merge: {scd2: {valid_to_column: valid_to}}}}"
    )
    schema = "{columns: [{name: Valid To, type: string}], normalize_columns: {enabled: true}, primary_key: [Valid To]}"
    with pytest.raises(FloeConfigError, match="valid_to_column=valid_to collides"):
        check(tmp_path, schema, sink=sink)


def test_bucket_transform_ok(tmp_path: Path) -> None:
    sink = "{accepted: {format: iceberg, path: out, iceberg: {}, partition_spec: [{column: id, transform: bucket, num_buckets: 16}]}}"
    check(tmp_path, f"{{{COLS}}}", sink=sink, catalogs=CATALOG)


def test_d26_iceberg_requires_catalog(tmp_path: Path) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", sink="{accepted: {format: iceberg, path: out}}")
    assert str(err.value) == (
        "entity.name=orders sink.accepted.format=iceberg requires sink.accepted.iceberg with a catalog in 0.8"
    )


PART = ", partitioning: {pattern: 'raw/{yyyy}/{MM}/{dd}/{batch}', date_column: ingest_date, batch_column: batch_id}"


def test_d28_derived_columns_are_schema_columns(tmp_path: Path) -> None:
    sink = (
        "{write_mode: merge_scd1, accepted: {format: iceberg, path: out, iceberg: {},"
        " partition_spec: [{column: ingest_date, transform: day}, {column: batch_id}]}}"
    )
    schema = f"{{{COLS}, primary_key: [id, ingest_date], unique_keys: [[batch_id]]}}"
    check(tmp_path, schema, sink=sink, catalogs=CATALOG, partitioning=PART)


def test_d28_derived_columns_are_not_json_selectors(tmp_path: Path) -> None:
    columns = ", ".join(f"{{name: c{i}, type: string}}" for i in range(1024))
    part = ", partitioning: {pattern: '{yyyy}/{MM}/{dd}', date_column: 'ingest]date'}"
    check(tmp_path, f"{{columns: [{columns}]}}", fmt="json", partitioning=part)


def test_d28_derived_columns_need_partitioning(tmp_path: Path) -> None:
    sink = (
        "{accepted: {format: iceberg, path: out, iceberg: {}, partition_spec: [{column: ingest_date, transform: day}]}}"
    )
    with pytest.raises(FloeConfigError, match="column=ingest_date references unknown"):
        check(tmp_path, f"{{{COLS}}}", sink=sink, catalogs=CATALOG)


@pytest.mark.parametrize(
    ("block", "message"),
    [
        (
            "{pattern: '{yyyy}/{MM}/{dd}/{mm}', date_column: d}",
            (
                "source.partitioning.pattern={yyyy}/{MM}/{dd}/{mm} has unknown token {mm} "
                "(allowed: {yyyy}, {MM}, {dd}, {HH}, {batch})"
            ),
        ),
        (
            "{pattern: '{yyyy}/{MM}/{dd}/{batch', date_column: d}",
            "source.partitioning.pattern={yyyy}/{MM}/{dd}/{batch has an unmatched brace",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{batch}/{batch}/{dd}', date_column: d}",
            "source.partitioning.pattern={yyyy}/{MM}/{batch}/{batch}/{dd} repeats token {batch}",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{batch}', date_column: d}",
            "source.partitioning.pattern={yyyy}/{MM}/{batch} must contain {yyyy}, {MM} and {dd}",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{dd}', date_column: ' '}",
            "source.partitioning.date_column must not be empty",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{dd}/{batch}', date_column: d, batch_column: ''}",
            "source.partitioning.batch_column must not be empty",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{dd}', date_column: d, batch_column: b}",
            "source.partitioning.batch_column requires {batch} in source.partitioning.pattern",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{dd}/{batch}', date_column: d, batch_column: d}",
            "source.partitioning.batch_column=d must differ from source.partitioning.date_column",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{dd}', date_column: amt}",
            "source.partitioning.date_column=amt is already a column in schema.columns",
        ),
        (
            "{pattern: '{yyyy}/{MM}/{dd}/{batch}', date_column: d, batch_column: id}",
            "source.partitioning.batch_column=id is already a column in schema.columns",
        ),
    ],
)
def test_d28_partitioning_errors(tmp_path: Path, block: str, message: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", partitioning=f", partitioning: {block}")
    assert str(err.value) == f"entity.name=orders {message}"


def test_d28_a_derived_column_clashes_with_a_normalised_schema_column(tmp_path: Path) -> None:
    """`Ingest Date` normalises to `ingest_date`, the derived column's name."""
    schema = (
        "{columns: [{name: id, type: string}, {name: Ingest Date, type: string}], normalize_columns: {enabled: true}}"
    )
    part = ", partitioning: {pattern: '{yyyy}/{MM}/{dd}', date_column: ingest_date}"
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, schema, partitioning=part)
    assert str(err.value) == (
        "entity.name=orders source.partitioning.date_column=ingest_date is already a column in schema.columns"
    )


def test_decimal_with_precision_and_scale_is_accepted(tmp_path: Path) -> None:
    check(
        tmp_path,
        "{columns: [{name: amt, type: 'Decimal(38, 10)'}, {name: b, type: 'decimal(1,0)'}]}",
    )


@pytest.mark.parametrize(
    ("kind", "message"),
    [
        ("decimal", "type=decimal needs a precision and scale"),
        ("decimal(39,2)", "needs 1 <= p <= 38"),
        ("decimal(0,0)", "needs 1 <= p <= 38"),
        ("decimal(5,6)", "0 <= s <= p"),
        ("decimal(5)", "is unsupported"),
        ("decimal(4,-2)", "is unsupported"),
        ("decimal(-4,2)", "is unsupported"),
    ],
)
def test_bare_or_invalid_decimal_is_rejected(tmp_path: Path, kind: str, message: str) -> None:
    with pytest.raises(FloeConfigError, match=message.replace("(", r"\(")):
        check(tmp_path, f"{{columns: [{{name: amt, type: '{kind}'}}]}}")


def test_1153_rejected_parquet_validates(tmp_path: Path) -> None:
    sink = "{accepted: {format: parquet, path: out}, rejected: {format: parquet, path: rej}}"
    check(tmp_path, f"{{{COLS}}}", sink=sink)


@pytest.mark.parametrize(
    ("fmt", "schema", "message"),
    [
        ("json", COLS, "sink.rejected.format=json is unsupported"),
        (
            "parquet",
            "columns: [{name: __floe_errors, type: string}]",
            "schema.columns[0].name=__floe_errors is reserved (names starting with __floe_ are reserved when sink.rejected is set)",
        ),
    ],
)
def test_1153_rejected_errors(tmp_path: Path, fmt: str, schema: str, message: str) -> None:
    sink = f"{{accepted: {{format: parquet, path: out}}, rejected: {{format: {fmt}, path: rej}}}}"
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{schema}}}", sink=sink)
    assert str(err.value) == f"entity.name=orders {message}"


def test_1166_reserved_prefix_applies_to_the_normalized_output_name(
    tmp_path: Path,
) -> None:
    sink = "{accepted: {format: parquet, path: out}, rejected: {format: parquet, path: rej}}"
    schema = "normalize_columns: {enabled: true, strategy: lower}, columns: [{name: __FLOE_RUN_ID, type: string}]"
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{schema}}}", sink=sink)
    assert (
        str(err.value)
        == "entity.name=orders schema.columns[0].name=__FLOE_RUN_ID normalizes to __floe_run_id, which is reserved (names starting with __floe_ are reserved when sink.rejected is set)"
    )


ICEBERG_ACCEPTED = "accepted: {format: iceberg, path: out, iceberg: {catalog: c}}"


def rejected_sink(extra: str = "") -> str:
    return f"{{{ICEBERG_ACCEPTED}, rejected: {{format: iceberg, path: rej{extra}}}}}"


def test_1158_rejected_iceberg_validates(tmp_path: Path) -> None:
    check(tmp_path, f"{{{COLS}}}", sink=rejected_sink(), catalogs=CATALOG + "\n")


@pytest.mark.parametrize(
    ("catalogs", "extra", "message"),
    [
        (
            CATALOG.replace("default: c, ", ""),
            "",
            "sink.rejected.iceberg.catalog is required (or set catalogs.default)",
        ),
        (
            CATALOG,
            ", iceberg: {table: ORDERS}",
            "sink.rejected.iceberg must not write to the accepted table",
        ),
        (
            CATALOG,
            ", iceberg: {table: dlq, location: rej/}",
            "sink.rejected.iceberg.location must differ from sink.rejected.path (raw file copies are written to the path)",
        ),
    ],
)
def test_1158_rejected_iceberg_errors(tmp_path: Path, catalogs: str, extra: str, message: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", sink=rejected_sink(extra), catalogs=catalogs + "\n")
    assert str(err.value) == f"entity.name=orders {message}"


def test_pii_drop_is_refused_for_a_rejected_iceberg_sink(tmp_path: Path) -> None:
    path = tmp_path / "config.yml"
    path.write_text(
        CATALOG
        + textwrap.dedent(f"""
        version: "0.2"
        entities:
        - name: orders
          source: {{format: csv, path: in.csv}}
          sink: {{accepted: {{format: parquet, path: out}}, rejected: {{format: iceberg, path: rej}}}}
          policy: {{severity: reject}}
          schema: {{{COLS}}}
          pii: {{columns: [{{name: amt, strategy: drop}}]}}
        """)
    )
    with pytest.raises(FloeConfigError) as err:
        validate_entities(parse_config(path))
    assert str(err.value) == (
        "entity.name=orders pii.columns[name=amt].strategy=drop is not supported with "
        "sink.rejected.format=iceberg because the sink enforces the full declared schema"
    )


WAREHOUSE = (
    "storages: {default: s, definitions: [{name: s, type: s3, bucket: b, region: r}, {name: loc, type: local}]}\n"
    "catalogs: {default: c, definitions: [{name: c, type: rest, uri: u, warehouse_storage: s}]}"
)


def test_rejected_location_and_path_are_compared_in_the_same_storage(tmp_path: Path) -> None:
    """The same string names two places when the warehouse storage (S3) is not the rejected one (local)."""
    same = ", iceberg: {table: dlq, location: rej}"
    check(tmp_path, f"{{{COLS}}}", sink=rejected_sink(", storage: loc" + same), catalogs=WAREHOUSE + "\n")
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", sink=rejected_sink(", storage: s" + same), catalogs=WAREHOUSE + "\n")
    assert (
        str(err.value)
        == "entity.name=orders sink.rejected.iceberg.location must differ from sink.rejected.path (raw file copies are written to the path)"
    )


def test_a_rest_catalog_takes_an_adls_warehouse_storage_and_glue_does_not(tmp_path: Path) -> None:
    adls = WAREHOUSE.replace("type: s3, bucket: b, region: r", "type: adls, account: a, container: c") + "\n"
    sink = "{accepted: {format: iceberg, path: out, storage: loc, iceberg: {}}}"
    check(tmp_path, f"{{{COLS}}}", sink=sink, catalogs=adls)
    glue = adls.replace("type: rest, uri: u", "type: glue, region: r, database: d")
    with pytest.raises(FloeConfigError, match=r"must reference s3 storage for glue catalog \(got adls\)"):
        check(tmp_path, f"{{{COLS}}}", sink=sink, catalogs=glue)


def test_compare_columns_is_refused_for_merge_scd1(tmp_path: Path) -> None:
    sink = (
        "{write_mode: merge_scd1, accepted: {format: iceberg, path: out, iceberg: {}, merge: {compare_columns: [amt]}}}"
    )
    with pytest.raises(
        FloeConfigError,
        match=r"entity.name=orders sink.accepted.merge.compare_columns with sink.write_mode=merge_scd1 is not supported \(see CHANGELOG\)",
    ):
        check(tmp_path, f"{{{COLS}, primary_key: [id]}}", sink=sink, catalogs=CATALOG)


@pytest.mark.parametrize(
    ("schema", "code"),
    [
        (f"{{{COLS}, primary_key: [zz]}}", "config_unknown_reference"),
        (f"{{{COLS}, primary_key: [id, id]}}", "config_duplicate"),
        (f"{{{COLS}, primary_key: []}}", "config_invalid_value"),
        (f"{{{COLS}, schema_evolution: {{mode: add_columns}}}}", "config_conflict"),
    ],
)
def test_validation_errors_carry_a_code(tmp_path: Path, schema: str, code: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, schema)
    assert err.value.code == code


def test_a_too_new_version_has_the_version_code(tmp_path: Path) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", version="99.0")
    assert err.value.code == "config_version"


ADLS = "storages: {{default: s, definitions: [{{name: s, type: adls{fields}}}]}}\n"


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        (
            ", container: c",
            "storages.definitions name=s requires account for type adls",
        ),
        (
            ", account: a",
            "storages.definitions name=s requires container for type adls",
        ),
    ],
)
def test_an_adls_storage_requires_account_and_container(tmp_path: Path, fields: str, message: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", catalogs=ADLS.format(fields=fields))
    assert str(err.value) == message and err.value.code == "config_missing_key"


def test_adls_is_accepted_for_parquet_and_iceberg_and_refused_for_delta(tmp_path: Path) -> None:
    adls = ADLS.format(fields=", account: a, container: c")
    sink = "{accepted: {format: parquet, path: out, storage: s}}"
    check(tmp_path, f"{{{COLS}}}", sink=sink, catalogs=adls)
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", sink=sink.replace("parquet", "delta"), catalogs=adls)
    assert str(err.value) == "entity.name=orders sink.accepted.format=delta is not supported on adls storage yet"
    catalogs = adls + "catalogs: {default: c, definitions: [{name: c, type: rest, uri: u}]}\n"
    check(
        tmp_path,
        f"{{{COLS}}}",
        sink=sink.replace("parquet", "iceberg").replace("}}", ", iceberg: {}}}"),
        catalogs=catalogs,
    )


GCS = "storages: {{default: s, definitions: [{{name: s, type: gcs{fields}}}]}}\n"


def test_a_gcs_storage_requires_a_bucket(tmp_path: Path) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", catalogs=GCS.format(fields=""))
    assert str(err.value) == "storages.definitions name=s requires bucket for type gcs"
    assert err.value.code == "config_missing_key"


def test_gcs_is_accepted_for_parquet_and_iceberg_and_refused_for_delta(tmp_path: Path) -> None:
    gcs = GCS.format(fields=", bucket: b")
    sink = "{accepted: {format: parquet, path: out, storage: s}}"
    check(tmp_path, f"{{{COLS}}}", sink=sink, catalogs=gcs)
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", sink=sink.replace("parquet", "delta"), catalogs=gcs)
    assert str(err.value) == "entity.name=orders sink.accepted.format=delta is not supported on gcs storage yet"
    catalogs = gcs + "catalogs: {default: c, definitions: [{name: c, type: rest, uri: u}]}\n"
    check(
        tmp_path,
        f"{{{COLS}}}",
        sink=sink.replace("parquet", "iceberg").replace("}}", ", iceberg: {}}}"),
        catalogs=catalogs,
    )


def test_rule_severity_scope(tmp_path: Path) -> None:
    ok = "{primary_key: [id], columns: [{name: id, type: int64, rule_severity: {not_null: warn, cast_error: warn}}]}"
    check(tmp_path, ok)
    bad = ok.replace("primary_key: [id], ", "").replace("int64", "string")
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, bad)
    assert err.value.code == "config_conflict"
    assert (
        str(err.value)
        == "entity.name=orders schema.columns[name=id].rule_severity.cast_error is not applicable: a string column has no cast check"
    )


PREDICATE_COLUMNS = (
    "columns: [{name: start_date, type: date}, {name: end_date, type: date}, {name: created_at, type: datetime},"
    " {name: amount, type: 'decimal(18,2)'}, {name: discount, type: int32}, {name: status, type: string},"
    " {name: flag, type: boolean}, {name: other_flag, type: bool}]"
)


def predicates(*checks: str) -> str:
    return f"{{{PREDICATE_COLUMNS}, checks: [{', '.join(checks)}]}}"


def test_schema_checks_accepted(tmp_path: Path) -> None:
    check(
        tmp_path,
        predicates(
            "{name: end_after_start, left: end_date, op: ge, right: start_date}",
            "{name: discount_within_amount, left: discount, op: le, right: amount, severity: warn}",
            "{name: no_cancelled_with_amount, when: {left: status, op: eq, value: cancelled}, left: amount, op: eq, value: 0}",
            "{name: flags_agree, when: {left: flag, op: not_null}, left: flag, op: ne, right: other_flag}",
            "{name: recent, left: created_at, op: gt, value: '2024-01-01T00:00:00'}",
        ),
    )


W = "schema.checks[name=x]"


@pytest.mark.parametrize(
    ("checks", "code", "message"),
    [
        (
            "{name: End Date, left: amount, op: not_null}",
            "config_invalid_value",
            "schema.checks[0].name=End Date is invalid (use lower snake_case)",
        ),
        (
            "{name: 1st, left: amount, op: not_null}",
            "config_invalid_value",
            "schema.checks[0].name=1st is invalid (use lower snake_case)",
        ),
        (
            "{name: end_after_start, left: amount, op: not_null}, {name: end_after_start, left: amount, op: is_null}",
            "config_duplicate",
            "schema.checks: check name end_after_start is duplicated",
        ),
        (
            "{name: unique, left: amount, op: not_null}",
            "config_conflict",
            "schema.checks[name=unique].name is reserved for a built-in rule",
        ),
        (
            "{name: x, left: amount, op: ge, right: start_dt}",
            "config_unknown_reference",
            f"{W}.right=start_dt is not a column in schema.columns",
        ),
        (
            "{name: x, left: amt, op: not_null}",
            "config_unknown_reference",
            f"{W}.left=amt is not a column in schema.columns",
        ),
        (
            "{name: x, left: amount, op: ge}",
            "config_conflict",
            f"{W} needs exactly one of right or value for op=ge",
        ),
        (
            "{name: x, left: amount, op: ge, right: discount, value: 1}",
            "config_conflict",
            f"{W} needs exactly one of right or value for op=ge",
        ),
        (
            "{name: x, left: amount, op: is_null, value: 1}",
            "config_conflict",
            f"{W} takes neither right nor value for op=is_null",
        ),
        (
            "{name: x, left: end_date, op: ge, right: created_at}",
            "config_conflict",
            f"{W} compares end_date (date) with created_at (datetime)",
        ),
        (
            "{name: x, left: status, op: eq, right: amount}",
            "config_conflict",
            f"{W} compares status (string) with amount (number)",
        ),
        (
            "{name: x, left: flag, op: eq, right: status}",
            "config_conflict",
            f"{W} compares flag (boolean) with status (string)",
        ),
        (
            "{name: x, left: status, op: lt, value: b}",
            "config_conflict",
            f"{W}.op=lt is not applicable to string column status (allowed: eq, ne, is_null, not_null)",
        ),
        (
            "{name: x, left: flag, op: ge, right: other_flag}",
            "config_conflict",
            f"{W}.op=ge is not applicable to boolean column flag (allowed: eq, ne, is_null, not_null)",
        ),
        (
            "{name: x, left: start_date, op: ge, value: 2024-13-01}",
            "config_invalid_value",
            f"{W}.value=2024-13-01 is not a valid date value",
        ),
        (
            "{name: x, left: discount, op: ge, value: 1.5}",
            "config_invalid_value",
            f"{W}.value=1.5 is not a valid int32 value",
        ),
        (
            "{name: x, left: flag, op: eq, value: 'true'}",
            "config_invalid_value",
            f"{W}.value is not supported for boolean column flag (compare with right, or use is_null or not_null)",
        ),
        # the same checks inside `when`
        (
            "{name: x, left: amount, op: not_null, when: {left: start_dt, op: not_null}}",
            "config_unknown_reference",
            f"{W}.when.left=start_dt is not a column in schema.columns",
        ),
        (
            "{name: x, left: amount, op: not_null, when: {left: amount, op: eq, right: status}}",
            "config_conflict",
            f"{W}.when compares amount (number) with status (string)",
        ),
        (
            "{name: x, left: amount, op: not_null, when: {left: amount, op: eq}}",
            "config_conflict",
            f"{W}.when needs exactly one of right or value for op=eq",
        ),
        (
            "{name: x, left: amount, op: not_null, when: {left: status, op: gt, right: status}}",
            "config_conflict",
            f"{W}.when.op=gt is not applicable to string column status (allowed: eq, ne, is_null, not_null)",
        ),
        (
            "{name: x, left: amount, op: not_null, when: {left: start_date, op: eq, value: 2024-13-01}}",
            "config_invalid_value",
            f"{W}.when.value=2024-13-01 is not a valid date value",
        ),
    ],
)
def test_schema_checks_errors(tmp_path: Path, checks: str, code: str, message: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, predicates(checks))
    assert (err.value.code, str(err.value)) == (code, f"entity.name=orders {message}")


@pytest.mark.parametrize("name", BUILTIN_RULES)
def test_schema_checks_refuse_builtin_names(tmp_path: Path, name: str) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, predicates(f"{{name: {name}, left: amount, op: not_null}}"))
    assert (err.value.code, str(err.value)) == (
        "config_conflict",
        f"entity.name=orders schema.checks[name={name}].name is reserved for a built-in rule",
    )


def test_schema_checks_abort_needs_rejected_sink(tmp_path: Path) -> None:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, predicates("{name: x, left: amount, op: not_null, severity: abort}"))
    assert (err.value.code, str(err.value)) == (
        "config_missing_key",
        "entity.name=orders sink.rejected is required when schema.checks[name=x].severity=abort",
    )


def test_a_min_rows_abort_needs_no_rejected_sink_and_passes_the_pii_check(tmp_path: Path) -> None:
    policy = "{severity: warn, min_rows: 5, rule_severity: {min_rows: abort}}"
    pii = "  pii: {columns: [{name: id, strategy: hash}]}\n"
    check(tmp_path, f"{{{COLS}}}", policy=policy, extra=pii)


def test_min_rows_is_never_named_as_the_level_source(tmp_path: Path) -> None:
    policy = "{severity: warn, rule_severity: {min_rows: abort, unique: reject}}"
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{{COLS}}}", policy=policy)
    assert str(err.value) == "entity.name=orders sink.rejected is required when policy.rule_severity.unique=reject"


def _column_error(tmp_path: Path, column: str) -> FloeConfigError:
    with pytest.raises(FloeConfigError) as err:
        check(tmp_path, f"{{columns: [{column}]}}")
    return err.value


def test_value_checks_accepted(tmp_path: Path) -> None:
    check(
        tmp_path,
        "{columns: [{name: a, type: 'decimal(18,2)', min: 0, max: '99999999.99', rule_severity: {out_of_range: warn}},"
        " {name: d, type: date, min: 2000-01-01}, {name: t, type: datetime, max: '2030-01-01T00:00:00+02:00'},"
        " {name: f, type: float64, min: -1.5, max: 1e3}, {name: q, type: int64, min: 1, max: 1, allowed_values: [1, 2]},"
        " {name: c, type: string, allowed_values: [FR, DE], pattern: '[A-Z]{2}', min_length: 2, max_length: 2,"
        " rule_severity: {not_allowed: warn, pattern_mismatch: warn, length: warn}}]}",
    )


@pytest.mark.parametrize(
    ("column", "code", "message"),
    [
        (
            "{name: qty, type: int64, pattern: x}",
            "config_conflict",
            "schema.columns[name=qty].pattern is not applicable: column type int64 is not string",
        ),
        (
            "{name: qty, type: int64, max_length: 2}",
            "config_conflict",
            "schema.columns[name=qty].max_length is not applicable: column type int64 is not string",
        ),
        (
            "{name: x, type: date, allowed_values: [a]}",
            "config_conflict",
            "schema.columns[name=x].allowed_values is not applicable: column type date is not int or string",
        ),
        (
            "{name: x, type: boolean, min: 0}",
            "config_conflict",
            "schema.columns[name=x].min is not applicable: column type boolean is not int, float, decimal, date or datetime",
        ),
        (
            "{name: x, type: string, max: a}",
            "config_conflict",
            "schema.columns[name=x].max is not applicable: column type string is not int, float, decimal, date or datetime",
        ),
        (
            "{name: x, type: date, min: 2024-13-01}",
            "config_invalid_value",
            "schema.columns[name=x].min=2024-13-01 is not a valid date value",
        ),
        (
            "{name: x, type: int64, max: 1.5}",
            "config_invalid_value",
            "schema.columns[name=x].max=1.5 is not a valid int64 value",
        ),
        (
            "{name: x, type: 'decimal(4,2)', max: '1.234'}",
            "config_invalid_value",
            "schema.columns[name=x].max=1.234 is not a valid decimal(4,2) value",
        ),
        (
            "{name: x, type: float64, min: .nan}",
            "config_invalid_value",
            "schema.columns[name=x].min=nan is not a valid float64 value",
        ),
        (
            "{name: x, type: float64, max: .inf}",
            "config_invalid_value",
            "schema.columns[name=x].max=inf is not a valid float64 value",
        ),
        (
            "{name: x, type: int64, min: 10, max: 5}",
            "config_conflict",
            "schema.columns[name=x].min=10 is greater than max=5",
        ),
        (
            "{name: x, type: date, min: '2024-02-01', max: 2024-1-31}",
            "config_conflict",
            "schema.columns[name=x].min=2024-02-01 is greater than max=2024-1-31",
        ),
        (
            "{name: x, type: string, min_length: 3, max_length: 2}",
            "config_conflict",
            "schema.columns[name=x].min_length=3 is greater than max_length=2",
        ),
        (
            "{name: x, type: int64, allowed_values: ['1', a]}",
            "config_invalid_value",
            "schema.columns[name=x].allowed_values[1]=a is not a valid int64 value",
        ),
        (
            "{name: x, type: int8, allowed_values: [1, 300]}",
            "config_invalid_value",
            "schema.columns[name=x].allowed_values[1]=300 is not a valid int8 value",
        ),
        (
            "{name: x, type: int64, rule_severity: {out_of_range: warn}}",
            "config_conflict",
            "schema.columns[name=x].rule_severity.out_of_range is not applicable: the column has no min or max",
        ),
        (
            "{name: x, type: string, rule_severity: {not_allowed: warn}}",
            "config_conflict",
            "schema.columns[name=x].rule_severity.not_allowed is not applicable: the column has no allowed_values",
        ),
        (
            "{name: x, type: string, rule_severity: {pattern_mismatch: warn}}",
            "config_conflict",
            "schema.columns[name=x].rule_severity.pattern_mismatch is not applicable: the column has no pattern",
        ),
        (
            "{name: x, type: string, rule_severity: {length: warn}}",
            "config_conflict",
            "schema.columns[name=x].rule_severity.length is not applicable: the column has no min_length or max_length",
        ),
    ],
)
def test_value_check_errors(tmp_path: Path, column: str, code: str, message: str) -> None:
    err = _column_error(tmp_path, column)
    assert (err.code, str(err)) == (code, f"entity.name=orders {message}")


def test_invalid_pattern_shows_the_polars_error(tmp_path: Path) -> None:
    err = _column_error(tmp_path, "{name: x, type: string, pattern: '('}")
    assert err.code == "config_invalid_value"
    assert str(err).startswith("entity.name=orders schema.columns[name=x].pattern is invalid: ")
    assert "regex" in str(err)


UNFILLED = "has unfilled placeholder {{%s}} ({{VAR}} is filled only in the fields listed in docs/guides/variables.md)"


@pytest.mark.parametrize(
    ("sink", "catalogs", "message"),
    [
        (
            "{accepted: {format: iceberg, path: out, iceberg: {catalog: c, table: 't_{{DEV}}'}}}",
            CATALOG,
            "entity.name=orders sink.accepted.iceberg.table " + UNFILLED % "DEV",
        ),
        (
            unity_sink("{catalog: u, schema: s, table: 'orders_{{DEV}}'}"),
            UNITY,
            "entity.name=orders sink.accepted.delta.table " + UNFILLED % "DEV",
        ),
        (
            unity_sink("{catalog: u, schema: 's_{{DEV}}', table: t}"),
            UNITY,
            "entity.name=orders sink.accepted.delta.schema " + UNFILLED % "DEV",
        ),
        (
            "{accepted: {format: parquet, path: out}}, state: {path: 'st/{{X}}/state.json'}",
            "",
            "entity.name=orders state.path " + UNFILLED % "X",
        ),
    ],
)
def test_1668_an_unfilled_placeholder_in_an_untemplated_field_fails(
    tmp_path: Path, sink: str, catalogs: str, message: str
) -> None:
    """Only paths are templated: elsewhere `{{VAR}}` routes every profile to its literal text."""
    (tmp_path / "config.yml").write_text(
        catalogs
        + textwrap.dedent(f"""
        version: "0.8"
        env: {{vars: {{DEV: alice, X: x}}}}
        entities:
        - {{name: orders, source: {{format: csv, path: in.csv}}, sink: {sink}, policy: {{severity: warn}}, schema: {{{COLS}}}}}
        """)
    )
    with pytest.raises(FloeConfigError) as e:
        validate_config(parse_config(tmp_path / "config.yml"))
    assert str(e.value) == message
    assert e.value.code == "config_invalid_value"


def test_1668_filled_paths_and_partition_tokens_still_validate(tmp_path: Path) -> None:
    (tmp_path / "config.yml").write_text(
        textwrap.dedent("""
        version: "0.8"
        env: {vars: {DEV: alice}}
        entities:
        - name: orders
          source:
            format: csv
            path: "in/{{DEV}}"
            partitioning: {pattern: "{yyyy}/{MM}/{dd}", date_column: d}
          sink: {accepted: {format: parquet, path: "out/{{DEV}}/{{entity.name}}"}}
          policy: {severity: warn}
          schema: {columns: [{name: id, type: string, pattern: "^a{2}$"}]}
        """)
    )
    validate_config(parse_config(tmp_path / "config.yml"))


def test_1668_data_literals_may_hold_double_braces(tmp_path: Path) -> None:
    """Read options, column checks, pii and metadata are data, not routes: `{{...}}` there is a literal."""
    (tmp_path / "config.yml").write_text(
        textwrap.dedent("""
        version: "0.8"
        entities:
        - name: orders
          metadata: {description: "{{not a var}}"}
          source: {format: csv, path: in.csv, options: {null_values: ["{{NULL}}"]}}
          sink: {accepted: {format: parquet, path: out}}
          policy: {severity: warn}
          schema: {columns: [{name: id, type: string, allowed_values: ["{{x}}"]}]}
        """)
    )
    validate_config(parse_config(tmp_path / "config.yml"))


def test_1668_an_unfilled_secret_is_named_never_quoted(tmp_path: Path) -> None:
    secret = "client_credentials:my-id:s3cr3t-{{TAIL}}"
    catalogs = CATALOG.replace("uri: u}", f"uri: u, credential: '{secret}'}}")
    (tmp_path / "config.yml").write_text(
        catalogs
        + textwrap.dedent(f"""
        version: "0.8"
        entities:
        - {{name: orders, source: {{format: csv, path: in.csv}}, sink: {{accepted: {{format: parquet, path: out}}}}, policy: {{severity: warn}}, schema: {{{COLS}}}}}
        """)
    )
    with pytest.raises(FloeConfigError) as e:
        validate_config(parse_config(tmp_path / "config.yml"))
    assert (
        str(e.value)
        == "catalogs.definitions[name=c].credential has an unfilled placeholder ({{VAR}} is filled only in the fields listed in docs/guides/variables.md)"
    )
    assert "s3cr3t" not in str(e.value) and "TAIL" not in str(e.value)


def test_1668_a_local_storage_prefix_fails(tmp_path: Path) -> None:
    storages = "storages: {default: w, definitions: [{name: w, type: local, prefix: p}]}"
    with pytest.raises(FloeConfigError) as e:
        check(tmp_path, f"{{{COLS}}}", catalogs=storages)
    assert str(e.value) == "storages.definitions name=w prefix is not supported on local storage; put it in the path"
    assert e.value.code == "config_invalid_value"


_PATHS = {"source": "in", "accepted": "out", "rejected": "bad", "archive": "arch", "report": "rep"}


def _paths_config(tmp_path: Path, storage: str, **paths: str) -> Path:
    p = _PATHS | paths
    path = tmp_path / "config.yml"
    path.write_text(
        f"""version: "0.3"
report: {{path: "{p["report"]}", storage: {storage}}}
storages: {{default: loc, definitions: [{{name: loc, type: local}}, {{name: s, type: s3, bucket: b, region: r}}]}}
entities:
- name: orders
  source: {{format: csv, path: "{p["source"]}", storage: {storage}}}
  sink:
    accepted: {{format: parquet, path: "{p["accepted"]}", storage: {storage}}}
    rejected: {{format: csv, path: "{p["rejected"]}", storage: {storage}}}
    archive: {{path: "{p["archive"]}"}}
  policy: {{severity: reject}}
  schema: {{columns: [{{name: id, type: string}}]}}
"""
    )
    return path


@pytest.mark.parametrize("where", list(_PATHS))
@pytest.mark.parametrize(
    ("storage", "path", "message"),
    [
        ("s", "s3://other/x", "storage s bucket mismatch: other"),
        ("s", "gs://b/x", "must use an s3:// uri for s3 storage s"),
        ("loc", "s3://b/x", "must be a local path"),
    ],
)
def test_a_path_outside_its_storage_is_refused(
    tmp_path: Path, where: str, storage: str, path: str, message: str
) -> None:
    with pytest.raises(FloeConfigError, match=message):
        validate_config(parse_config(_paths_config(tmp_path, storage, **{where: path})))


@pytest.mark.parametrize("where", list(_PATHS))
def test_a_full_uri_inside_its_storage_is_accepted(tmp_path: Path, where: str) -> None:
    # the archive has no storage of its own: it lives on the source's, not on the default
    validate_config(parse_config(_paths_config(tmp_path, "s", **{where: "s3://b/x"})))
