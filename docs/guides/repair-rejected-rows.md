# Repair rejected rows

A contract was too strict, you fixed it, and rows it rejected should now be accepted. Floe has no replay command: load
the original file again, in the way that suits the entity's `sink.write_mode`. The original file must still exist.

First find the file: `__floe_source_uri` in the rejected output, or `files[].input_file` in the run report. Fix the
contract and run `floe validate`. Then:

| `sink.write_mode` | With `incremental_mode: file` | Result |
| --- | --- | --- |
| `append` with a unique or primary key that is never null and rejects duplicates | `floe state forget` the file, then `floe run` | Only the repaired rows are added. The file's other rows are rejected as duplicates (`unique`). |
| `append` without such a key | `floe run --full-refresh`, or a [repair file](#load-only-the-rejected-rows) | The output is rebuilt from every source file. `floe state forget` would add the accepted rows a second time. |
| `overwrite` | `floe state forget` **every** file of the last run, then `floe run` | The output holds only the files this run reads. |
| `merge_scd1`, `merge_scd2` | `floe state forget` the file **and every newer file** in one command, then `floe run` | The repaired rows are merged, and newer values stay. |

```bash
floe state inspect -c floe.yml --entity orders      # prints the exact URIs
floe state forget -c floe.yml --entity orders --file <uri> --file <newer uri> --yes
floe run -c floe.yml --entities orders
```

With another `incremental_mode` there is no state to forget:

- `archive`: move the files from `files[].output.archived_path` back to their first name in the source folder, then
  run. `--full-refresh` reads the archive itself, so move nothing.
- `none`: run again, as every run reads every file. For `append`, use `--full-refresh`: a normal run on the same files
  is skipped (`already_committed`) on Iceberg and Delta, and adds every row again on Parquet without a key.

## Before you run

- **`--full-refresh` drops the rows of a source file that is gone.** Check that all of them are still there, in the
  source or in the archive. `merge_scd2` refuses it.
- **Merges read a batch in file name order, not by age.** `orders_10.csv` sorts before `orders_9.csv`, so forgetting both
  puts the older values back. If your names do not sort by age, use a repair file.
- **Keep a copy of the rejected output if you need the first reasons.** A CSV or Parquet part is replaced when the same
  unchanged file has rejected rows again, and then lists only the new ones. If no row is rejected this time, the old
  part stays. An Iceberg quarantine keeps both.
- **Duplicates count as rejected rows**, so `policy.max_rejection_rate` can end the run with exit code `2`. The repaired
  rows are written all the same.
- **A new column type is refused by an existing Iceberg or Delta table**, also with `--full-refresh`. On Parquet, use
  `--full-refresh`: an `append` would mix files of the old and the new type.

## Load only the rejected rows

For `append` and the merges, with `incremental_mode: file` or `archive`: copy the rejected rows from the original file to
a new file that the entity's `source.path` and `glob` match, and run. Floe treats it as any other new file, so running
again does not add the rows twice. Take the rows from the original file, not from the rejected output, where personal
data is masked.

- Not for `overwrite`: the output would hold only the repaired rows.
- Not for a `source.path` that names one file: Floe never reads the new one.

For CSV files with a header row, on a local disk (without a header row, this script picks the wrong rows):

```python
import glob

import polars as pl

SOURCE, REPAIR = "in/orders_001.csv", "in/orders_001_repair.csv"
SEPARATOR = ";"  # source.options.separator
RUN_ID, URI = "<run_id>", "<input_file>"  # from the run report

COLUMNS = ["__floe_row_index", "__floe_run_id", "__floe_source_uri"]
parts = [pl.read_csv(p, columns=COLUMNS, infer_schema=False) for p in glob.glob("out/rejected/orders/part-*.csv")]
rejected = pl.concat(parts).filter(pl.col("__floe_run_id") == RUN_ID, pl.col("__floe_source_uri") == URI)
index = rejected["__floe_row_index"].cast(pl.UInt32)
rows = pl.read_csv(SOURCE, separator=SEPARATOR, infer_schema=False).with_row_index("__row")
rows.filter(pl.col("__row").is_in(index.implode())).drop("__row").write_csv(REPAIR, separator=SEPARATOR)
```

- If some rows are rejected again, start the next repair from the repair file, not from the first file: their row numbers
  are those of the repair file. The run still exits `0`, so check its rejected count.
- Delete the repair file from the source or the archive once none of its rows is rejected, or once the next repair file
  is written. It holds unmasked values, and a later `--full-refresh` would read its rows twice, once from each file.
- With a merge, a repaired row replaces the current row of its key. Leave out the keys that a newer file has updated.

If the rows have a natural key that is never null, declare it in `schema.unique_keys`: the next repair
is then the first line of the table.
