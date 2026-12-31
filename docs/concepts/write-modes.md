# Write modes

Floe resolves the accepted write behavior from `sink.write_mode`; rejected output always appends (see
[Rejected output behavior](#rejected-output-behavior)). Which sink and storage each mode is tested on, and what
is atomic when a run fails or is retried, is in the [support matrix](../reference/support-matrix.md#tested-combinations).

Supported values:
- `overwrite` (default): existing output parts are replaced before writing new output.
- `append`: new output parts are added without deleting existing ones.
- `merge_scd1`: SCD1 upsert keyed by `schema.primary_key` on Iceberg accepted sinks (D2).
- `merge_scd2`: SCD2 merge keyed by `schema.primary_key` on Iceberg accepted sinks.

Parquet and Delta accepted sinks support `overwrite` and `append` only (see the
[Delta sink](../sinks/delta.md)). The DuckDB sink was dropped in 0.8 (D1).

## An `overwrite` that accepts no row

When a run accepts no row, rejects at least one row or file, and the accepted output already holds rows, Floe does
not replace the output. This is what a renamed required column does: every row fails `not_null`. Then:

- the accepted output stays as it was, and the entity ends `aborted` (exit `2`), or `failed` (exit `1`) if a file of the run failed;
- the rejected rows are written, so you can see the cause;
- the input files are not archived, and `incremental_mode: file` releases them, so a retry reads them again.

A `--full-refresh` writes as an `overwrite`, so it does the same for an `append` or `merge_scd1` entity, and the incremental state stays
as it was before the refresh. Retry with `--full-refresh` too: a normal run skips the files it ingested before. The output is still replaced by one without rows when nothing was rejected (a file with a header
and no rows), or when it held no rows before.

## Standard Iceberg writes (`append`, `overwrite`)

Each entity's accepted rows land in one Iceberg catalog commit.

- `schema.schema_evolution.mode: strict` (default): the incoming schema must match the table.
- `schema.schema_evolution.mode: add_columns` enables additive-only schema evolution (D13).
  - New source columns are added to the table as nullable columns.
  - Existing columns must remain compatible; missing columns, type changes and
    non-nullable → nullable changes are rejected.
  - Partition spec changes are rejected.
- `append` commits carry a fingerprint of the claimed input files, so a retry after a crash
  finds the batch already committed and skips the write (D5, D35).

## `merge_scd1` semantics

- Accepted sink format must be `iceberg`.
- `schema.primary_key` is required and is used as merge key.
- Source rows are validated for merge-key uniqueness during row checks.
  In `policy.severity=warn`, duplicate merge-key rows are rejected before merge so only unambiguous rows are merged.
  A row with a null in a merge key column is rejected the same way, even when `not_null` resolves to `warn`: a null
  key never matches the table, so the merge would insert it again on every run. A key column declared
  `nullable: false` keeps failing the run on a null instead, as does any other `nullable: false` column, even when the row
  also has a null in a nullable key column.
  A key repeated across the run's input files keeps the row from the latest file (in file order);
  the older rows are rejected as duplicates. Within one file the first row wins. The same holds
  for `merge_scd2`. Under `policy.severity: abort` a repeated key aborts the later file instead.
- On key match: update non-key columns from source, only when a value changed, so rerunning a
  batch writes nothing.
- `sink.accepted.merge.ignore_columns` can exclude additional business columns from SCD1 update sets.
- On missing key: insert source row.
- The batch is staged as Parquet, then merged with one DuckDB `MERGE INTO` (merge-on-read:
  position delete files), in one catalog commit.
- Commit conflicts are retried a few times, then fail the entity.
- Strict schema handling remains the default behavior.
- `schema.schema_evolution.mode: add_columns` applies as for standard writes; merge-key columns
  cannot be introduced by schema evolution.
- `--full-refresh` replaces the table with the inputs' rows in one commit (written as `overwrite`, with the
  merge-key checks above), so rows deleted at the source leave the table. `merge_scd2` rejects it.
- Merge-on-read leaves position delete files; `floe maintain` expires old snapshots and removes
  orphan files (see [CLI](../reference/cli.md)).

## `merge_scd2` semantics

Runs on Iceberg accepted sinks through a DuckDB `MERGE`. The table carries three system columns,
named by `sink.accepted.merge.scd2` (`__floe_is_current`, `__floe_valid_from`, `__floe_valid_to` by
default; custom names must be non-empty, unique, and must not collide with schema columns). A changed
row closes its current version (`valid_to` set, `is_current` false) and inserts the new one as current;
unchanged rows are left alone. `compare_columns` and `ignore_columns` choose which columns count as a
change. The report adds `closed_count` and `unchanged_count` to the merge metrics.

### Sizing merge pods

Merges and compaction run DuckDB with `memory_limit=4GB`, spilling to a temporary directory capped at
`max_temp_directory_size=50GB` (removed when the run ends). DuckDB's resident memory overshoots its limit
by 0.2-1.9 GiB, more as delete files accumulate, so size the pod at `memory_limit` + 2 GiB (6 GiB), and give
it ephemeral disk for the spill.

## Rejected output behavior

Rejected CSV and Parquet output always appends, whatever `sink.write_mode`: a run for a different input never deletes an earlier run's rejected rows, so they stay available to inspect or replay. Reprocessing the same input file (a retry, or a full refresh) rewrites that file's rejected CSV or Parquet part, so its earlier rows can be replaced; the Iceberg quarantine appends instead. This matches the append-only Iceberg quarantine. `write_mode` applies to the accepted sink only (merge logic too). The Iceberg quarantine table appends too. What a retry does to each output is in [Transactional guarantees](../reference/support-matrix.md#transactional-guarantees).

A rejected part is named from the entity and its input file (name, size and modification time). A retry of the same input rewrites its own part instead of duplicating it.
