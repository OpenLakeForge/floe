---
name: building-floe-contracts
description: >-
  Create and maintain Floe YAML data contracts (entities) for file ingestion:
  schema, nullability, keys, value checks, severities, rejected-row quarantine,
  Parquet/Iceberg/Delta sinks, incremental files and SCD merges. Use when asked
  to add a Floe entity, import a business-contract workbook, react to a source
  file that changed shape, tune checks from run reports, or troubleshoot a
  Floe run or a rejected file.
license: MIT
---

# Building and maintaining Floe contracts

Floe (1.x, `pip install floe-python`) is a **single-node file validation and
ingestion gate**. A contract (an *entity*) says what an input file must look
like; each run routes valid rows to the accepted sink, invalid rows to the
rejected sink, and writes a JSON report. Floe does not extract from APIs,
transform data (joins, aggregations and business logic belong in dbt) or
orchestrate jobs.

## Rules

- **Facts, not guesses.** Types, nullability, keys and allowed values come from
  real sample files, the data owner, or a business-contract workbook.
- **Never weaken a contract to make a run pass.** Do not broaden nullability,
  drop a check, lower a severity, switch `cast_mode` to `coerce` or `mismatch`
  to `ignore`/`fill_nulls` without the data owner's approval. Report the
  rejected rows instead.
- **Respect ownership.** A file starting with `# floe-contract: sha256:` is
  generated from a workbook: see [Workbook-managed entities](#workbook-managed-entities).
- **Scratch runs are free; real runs need approval.** Run freely against a
  scratch copy with local outputs (see [Test against data](#test-against-data)).
  Ask before any command that writes to the project's real sinks, state or
  tables: `floe run` on the real config, `floe state reset|forget`,
  `floe maintain`, `--full-refresh`, `floe contract import --accept-breaking`.
- **Environment stays out of contracts.** Storage, catalogs and credentials go
  in profiles (`-p`) or `${VAR}` references, never literal secrets.
- **Never print raw row values** from inputs or rejected output in reports or
  PR text; quote rule names, columns and counts.

## Create a contract

### 1. Start from a sample

```bash
floe add-entity -c config.yml --input ./in/orders.csv --name orders --dry-run
```

It detects the CSV separator, infers types, and writes
`schema.mismatch.missing_columns: reject_file`. Review it before keeping it:

- Nullability comes from the sample: a column with a null in it is
  `nullable: true`, one without is `nullable: false`, and every Parquet column
  is `nullable: true`. A small sample gets both wrong; check each column
  against what the owner requires.
- Types are inferred too: dates often come out as `string`. Retype from
  evidence, not habit.
- Pick precise types: `decimal(p,s)` for money (a bare `decimal` is refused),
  `date`/`datetime` for time, `int64`, `boolean`, `string` only for text.
- Without `--dry-run` it edits `config.yml` (or `<domain folder>/<name>.yml`
  with `--domain`).

### 2. Minimal standalone contract

```yaml
version: "1.1"                 # oldest Floe the contract needs; add-entity writes the running one
domains:
  - name: sales
entities:
  - name: orders
    domain: sales
    source:
      format: csv
      path: "./in/orders.csv"
      options: {header: true, separator: ","}   # the CSV default separator is ";"
      cast_mode: strict
    schema:
      mismatch: {missing_columns: reject_file, extra_columns: ignore}
      primary_key: [order_id]
      columns:
        - {name: order_id, type: string, nullable: false, pattern: "ORD[0-9]{7}"}
        - {name: amount, type: "decimal(18,2)", nullable: false, min: 0}
        - {name: status, type: string, allowed_values: [open, shipped, cancelled]}
    sink:
      write_mode: overwrite
      accepted: {format: parquet, path: "./out/accepted/orders"}
      rejected: {format: csv, path: "./out/rejected/orders"}
    policy: {severity: reject}
report:
  path: "./report"
```

Traps:

- **Separator:** CSV defaults to `";"`. A comma file read with the default is
  one column, so every row fails.
- **Missing columns:** the default `missing_columns: fill_nulls` turns a
  missing column into nulls instead of rejecting the file. Prefer
  `reject_file` unless the owner says columns may be absent.
- **Uniqueness** is `schema.unique_keys: [[col], [a, b]]` or
  `schema.primary_key` (which implies not-null). The per-column `unique: true`
  of 0.x fails validation in 1.x.
- **File headers that differ from the column name:** set `source: "CUST-ID"`
  on the column, or `schema.normalize_columns`.

### 3. Checks and severities

| Need | Keys | Rule name |
|---|---|---|
| Required value | `nullable: false` | `not_null` |
| Valid type | `type` + `cast_mode: strict` | `cast_error` |
| Unique key | `schema.unique_keys`, `schema.primary_key` | `unique` |
| Range (int, float, decimal, date, datetime) | `min`, `max` (inclusive; quote exact decimals and dates) | `out_of_range` |
| Enumeration (int, string) | `allowed_values` | `not_allowed` |
| Format (string) | `pattern` (full match, Rust/Polars regex: no lookaround) | `pattern_mismatch` |
| Length (string) | `min_length`, `max_length` | `length` |
| Cross-column rule | `schema.checks` (`left`, `op`, `right` or `value`, optional `when`, `severity`) | the check's `name` |
| Enough rows | `policy.min_rows`, `policy.min_rows_per_file` | `min_rows`, `min_rows_per_file` |
| Too many rejects | `policy.max_rejection_rate` (`reject` only) | — |

A null passes every value check and `schema.checks` comparison; `nullable`
decides nulls.

Severity is `policy.severity`, overridden per rule by `policy.rule_severity`
(`not_null`, `cast_error`, `unique`, `schema_mismatch`, value rules,
`min_rows*`) and per column by `columns[].rule_severity`:

- `warn`: keep the row, count a warning.
- `reject`: quarantine the row in `sink.rejected` (needs `sink.rejected`).
- `abort`: copy the file whole to `sink.rejected`, accept none of its rows nor
  those of later files, keep the files already written, end the entity
  `aborted` (exit `2`). Refused with `pii` and with a Delta `append`.

For a new, unknown source start in `warn`, read the report, then tighten to
`reject`. Full syntax: [`docs/concepts/checks.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/concepts/checks.md).

### 4. Sinks and write modes

- `write_mode: overwrite` for full snapshots; `append` for new files, usually
  with `incremental_mode: file` so each input is read once (state in
  `state.path`).
- `merge_scd1` / `merge_scd2` need `sink.accepted.format: iceberg` and
  `schema.primary_key`; `--full-refresh` is refused for SCD2.
- Delta supports `overwrite` and `append` only.
- What is tested on which backend: [`docs/reference/support-matrix.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/reference/support-matrix.md).

### 5. Projects with many entities

Root `config.yml` with `include.domains: ["domains/*/_domain.yml"]`; each
`_domain.yml` holds the domain's `defaults` (source, sink, policy) and its
entity files sit beside it (or under `entities: "contracts/*.yml"`). Shared
`sources:` paths use `{{resource}}`, filled by each entity's
`source.resource`. `schema.columns` and `schema.primary_key` are never
inherited. See [`docs/guides/projects.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/guides/projects.md).

## Test against data

`floe validate` checks the YAML without reading data, and
`floe run --dry-run` only lists inputs (`rows=0`). Neither tells you whether
the data fits the contract. To find out, run on a scratch copy:

1. Copy the config (and its included files) and a sample input into a
   temporary directory. Do not pass the project's profile (`-p`). Set
   `report.formatter: json` so `__floe_errors` can be parsed.
2. Make every input and output local. A path alone is not enough: a
   `storage:` binding (on the source, a sink, `report`, or inherited from
   `storages.default` or domain defaults) turns the path into a key in that
   bucket. Remove those bindings, then point `source.path`, `sink.*.path`,
   `state.path` and `report.path` at paths inside the temporary directory.
3. Make the accepted sink `format: parquet` and the rejected sink
   `format: csv`, and drop what they refuse: use `write_mode: overwrite`
   instead of `merge_scd1`/`merge_scd2`, and remove `schema.schema_evolution`,
   `sink.accepted.iceberg|delta|merge|partition_by|partition_spec` and
   `sink.rejected.iceberg`. If `floe validate` still names a backend-only key,
   remove it too. This tests the row checks, not merge or schema-evolution
   behaviour. The scratch target also starts empty, so key checks against rows
   already accepted (`append` with keys) and the merge modes' handling of
   duplicate keys are not reproduced: judge those against the production write
   mode and target, and say so in the summary.
4. Check with `floe run -c config.yml --dry-run` first: if it shows an
   `s3://`, `gs://` or `abfss://` URI, a binding is left; stop and fix it.
   Then `floe validate -c config.yml && floe run -c config.yml` there.

Then read the entity report
`<entity>/run.json` inside the run folder; `run.summary.json` sits in the
run folder itself:

- every selected entity in one domain:
  `<report.path>/<domain>/run_<run_id>/<domain>/<entity>/run.json`
- several domains: `<report.path>/run_<run_id>/<domain>/<entity>/run.json`
- no domains: `<report.path>/run_<run_id>/<entity>/run.json`

- `results`: `rows_total`, `accepted_total`, `rejected_total`.
- `files[].status` and `files[].mismatch`: `missing_columns`,
  `extra_columns`, `mismatch_action`. A large `missing_columns` list usually
  means a wrong separator or header row, not a contract change.
- `files[].validation.rules[]`: `rule`, `severity`, `violations`, and per
  column `column` and `source`.
- Rejected rows: `__floe_errors` (with `report.formatter: json`, a JSON list
  of `{rule, column, message}`; `text` and `csv` give a string),
  `__floe_row_index`, `__floe_source_uri`. Summarize them; do not paste values.

Exit codes: `0` success (rows may still be rejected; check the report), `2`
an entity aborted by policy, `1` an error (`error_code` in the message and in
`run.failure.json`; codes in [`docs/reference/errors.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/reference/errors.md)).

## Maintain a contract

Use a new sample, a failing or high-reject run, or a changed workbook as the
trigger. For a new sample, start with
`floe contract diff -c config.yml --entity E --input <sample> --format json`: it
lists the missing and extra columns, values the declared type does not cast and
nulls in `nullable: false` columns, each with its class (`breaking`, `loosening`,
`additive`), and exits non-zero on a breaking one. Under `cast_mode: coerce` a
value that does not cast is reported only as a null in a `nullable: false`
column, never on a nullable one. XML entities are not supported yet (#1621).
Then reproduce it with a scratch run. Also run an older sample against the unedited contract, from a
fresh scratch directory, and keep its report as the baseline. Then classify the
change:

| Observed | Change | Who decides |
|---|---|---|
| New column in the file, not needed downstream | none (`extra_columns: ignore`) | agent |
| New column, needed | add it nullable; on Iceberg also `schema.schema_evolution.mode: add_columns` | agent proposes, owner approves |
| Column missing, renamed or retyped | **breaking**: report it; Iceberg/Delta refuse drops, renames and type changes | owner |
| Rows fail a check because the data is wrong | none: the contract works, report the rejects | owner of the source |
| Rows fail a check because the rule is wrong | loosen the rule | owner |
| Owner wants a stricter rule | tighten it; existing accepted rows are not re-checked (rebuilding needs `--full-refresh`, ask first) | owner |
| A corrected file was re-sent (`already_ingested_changed` warning) | `floe state forget -c config.yml --entity E --file <uri> --yes`. The old rows stay: with `append` they are duplicated or the new ones rejected by the key unless removed first; with merges, forget newer files too to replay in order; with `merge_scd2` the replay adds versions stamped at replay time and cannot restore the original history ([`docs/concepts/incremental.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/concepts/incremental.md)) | ask first, with that plan |

Then:

1. Edit the smallest set of keys; keep comments and unrelated keys as they are.
2. `floe validate -c config.yml` (add `-p <profile>` if the project uses one).
3. Scratch run on the new and on an older sample, each from a fresh scratch
   directory (or with `state.path` emptied): with `incremental_mode: file` a
   second run skips a file it has already recorded. Check that both runs read
   rows (`rows_total > 0`). Compare the old sample with its baseline: it must not
   start failing unless the change is meant to be breaking.
4. If the project ships manifests, regenerate them:
   `floe manifest generate -c config.yml --deterministic -o <manifest path>`.
5. Summarize for review: what changed, which class, the before/after counts of
   the scratch runs (baseline vs. edited contract).

## Workbook-managed entities

`floe contract import` (needs `floe-python[xlsx]`) turns a business-owned
Excel workbook (`Guide`, `Tables`, `Columns` tabs) into one entity file per
table plus a `_domain.yml` scaffold. In these files the **business owns**:
`name`, `domain`, `metadata.owner`, `metadata.description`,
`source.resource`, `policy.severity`, `policy.rule_severity`,
`schema.columns`, `schema.primary_key`, `schema.unique_keys`. The engineer
owns everything else (sinks, mismatch, schema evolution, incremental mode,
`schema.checks`) and `_domain.yml`, which the importer never rewrites.

- **Never edit a business-owned key in a generated file.** `floe validate`
  and `floe run` accept the edit, but the next import refuses the file as
  `blocked`. Propose the workbook change to its owner instead.
- Check that YAML and workbook agree (CI should run this):
  `floe contract import <workbook.xlsx> --output-dir <domain dir> --check -c config.yml`.
- Preview a workbook change: same command with `--dry-run`. It lists changes
  as `breaking`, `tightening`, `loosening`, `additive` or `metadata`.
- Apply it without `--dry-run`/`--check`. A breaking change needs
  `--accept-breaking`: ask first. Nothing is ever deleted.
- First import: complete the `TODO_` values in `_domain.yml` and add the
  domain to `include.domains`; `floe validate` fails until then.

Full mapping: [`docs/guides/business-contract.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/guides/business-contract.md),
[`example/business-contract/README.md`](https://github.com/OpenLakeForge/floe/blob/main/example/business-contract/README.md).

## Reference

- Every config key: [`docs/reference/config.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/reference/config.md)
- Checks and severities: [`docs/concepts/checks.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/concepts/checks.md)
- Write modes and schema evolution: [`docs/concepts/write-modes.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/concepts/write-modes.md)
- Incremental state: [`docs/concepts/incremental.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/concepts/incremental.md)
- Report fields: [`docs/reference/report.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/reference/report.md); rejected envelope:
  [`docs/reference/rejected.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/reference/rejected.md)
- Commands and flags: [`docs/reference/cli.md`](https://github.com/OpenLakeForge/floe/blob/main/docs/reference/cli.md) (`floe <cmd> --help` lists
  flags without descriptions)
