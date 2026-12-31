# Decision — Is a `floe replay` command needed?

## Status

Proposed (#1926, parent #264). The maintainer decides; merging the PR of this record accepts it. Docs only. Every result
below comes from real `floe` commands on `main` at `7728f51`.

## Decision

**No.** Do not build `floe replay`. Fixing the contract and loading the original file again repairs every write mode with
what Floe has today: `floe state forget`, `--full-refresh`, or a small file that holds only the rejected rows. The steps
are in [Repair rejected rows](../../docs/guides/repair-rejected-rows.md).

**Why.** One case is left that needs more than two commands: `append` without a unique key when a full refresh is not
possible. A repair file, written with a few lines of Polars, covers it. By the estimates in #1927 to #1929, a command
needs more than 500 lines in about five PRs, and a new durable record of accepted rows for Parquet, Delta and Iceberg.
No user has asked for it.

**What would change it.** One real pipeline that has all three: an `append` output with no usable key (one that is never
null), a full refresh that is too expensive or impossible (older source files are gone), and repairs often enough that a
person should not do them. The first step would then be a command that only **writes the repair file** (the selection of #1927), not one that writes to
the output. See [If this is reopened](#if-this-is-reopened).

## What was run

Contract 1 allows the regions `eu` and `us`. `a.csv` holds ids 1, 2, 3, and id 2 has region `uk`: 2 rows accepted, 1
rejected. `b.csv` arrives in a second run and holds id 1 with a newer amount, and id 4. Contract 2 also allows `uk`. The
merges ran the real DuckDB `MERGE` on the in-process REST catalog of the unit tests. All commands exit `0` unless noted.

### `incremental_mode: file`: `floe state forget`, then `floe run`

| Write mode | Forgotten | Accepted rows, before → after | Right? |
|---|---|---|---|
| `append`, unique key (Parquet, Delta) | a | 3 → 4 | Yes, if the key is never null and rejects duplicates. Ids 1 and 3 are rejected again, as `unique`. An accepted row with a null key was added twice. |
| `append`, no key (Parquet, Delta) | a | 4 → 7 | **No.** Ids 1 and 3 are there twice. `--full-refresh` gives the right 5. |
| `overwrite` (Parquet, Delta) | a | 2 → 3 | **No.** The older `a.csv` replaces the newer `b.csv`. |
| `overwrite`, a and b loaded in one run | a, then a and b | 4 → 3 → 5 | Only when every file of the last run is forgotten. |
| `merge_scd1` | a | 3 → 4 | **No.** Id 1 goes back to its older amount. |
| `merge_scd1` | a and b | 3 → 4 | Yes. |
| `merge_scd2` | a | 4 → 6 | **No.** Id 1 has a third version, with the older amount as current. |
| `merge_scd2` | a and b | 4 → 5 | Yes. The history of id 1 is unchanged. |

An Iceberg `append` of `a.csv` alone behaves the same: 2 → 3 with a key, 2 → 5 without one.

### Other modes

`floe state forget` is refused, exit `1` (`needs incremental_mode: file`).

| Mode | Steps | Result |
|---|---|---|
| `archive` | Move the archived copy back to its first name, `floe run` | As in the table above, for each write mode. |
| `archive` | `--full-refresh`, nothing moved | Right for `append`, with and without a key. |
| `none`, `append`, Parquet | `floe run` | Right with a key. Without one, ids 1 and 3 are there twice. |
| `none`, `append`, Delta or Iceberg | `floe run` | **Nothing happens**: the same files are skipped as `already_committed`, exit `0`. `--full-refresh` works. |
| `none`, `overwrite` or merges | `floe run` | Right. |

### Repair file

The rejected rows, copied from the original file by `__floe_row_index` into a new source file. It gave the right rows for
`append` without a key (Parquet and Delta, `file` and `archive`) and for both merges, and touched no other row. It also
worked for a PII entity, for two identical rejected rows, and for a second repair after another contract fix. Running
again adds nothing, because the file has its own entry in the state. Left in the source, its rows are doubled by a later
`--full-refresh`. It does not suit `overwrite`, where the output then held only the repaired row, or a `source.path` or
glob that does not match the new file, which is then never read.

## Where the issue was wrong or incomplete

- **"The newer files must be forgotten too" is not enough for merges.** One batch merges in file name order. With
  `orders_9.csv` (older) and `orders_10.csv` (newer), forgetting both put the older amount back.
- **The duplicates do not only add to the rejected output.** When the file is unchanged, its CSV or Parquet part
  keeps its name, so they **replace** its first rejection. If the replay rejects nothing, the old part stays. An Iceberg quarantine
  keeps both.
- **`append` without a key is not a gap by itself**: `--full-refresh` repairs it when all source files still exist.
- **The rows rejected again can fail the run.** With `max_rejection_rate: 0.5` the keyed `append` exits `2`, although the
  repaired row is written.
- **No replay can fix a column type.** Delta and Iceberg refuse `int64` → `decimal(10,2)` on an existing table, exit `1`,
  also with `--full-refresh`. A command would write to the same table and fail the same way, so the first criterion of
  #1929 (the right type in the accepted output) can't always hold.

## Options weighed

| Option | Verdict |
|---|---|
| `floe replay` | Refused. The issue limits it to `append`, where a key or a full refresh already works. The rest is one narrow case. |
| Docs page | **Chosen.** It covers every write mode, and it is where the merge and overwrite traps must be explained anyway. |
| "Add a unique key" as the only answer | Advice in the page, not the answer. Some data has no key. A key over all columns is not a safe substitute: a row with a null in it is not checked, and was added twice. |

## Accepted limits

- A person must choose the files, and a wrong choice in a merge or an `overwrite` replaces newer data. Floe has no
  ordering column to detect it (`reprocess-changed-file.md`, R2). `floe state forget` prints a warning for merges.
- If the original file is gone, nothing can be repaired. A command would have the same limit
  (`pii-rejected-replay.md`).
- `merge_scd2` with `source.partitioning`: a file older than the listing window can't be forgotten, and `--full-refresh`
  is refused. Only a repair file in a current partition is left, and its rows get that partition's date (not run).
- A repair file has the crash guarantees of any input file (`entity-commit-guarantees.md`): without a key, a Parquet
  `append` that dies after publishing can write its rows twice.

## If this is reopened

The open question of #1926, how a second replay of the same rows knows which were accepted, needs no new record if the
command only writes a repair file. The file is then an ordinary input, with its own state entry, rejects and retry guard.
That replaces #1928 and #1929.
