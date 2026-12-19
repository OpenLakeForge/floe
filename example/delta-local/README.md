# Local CSV to Delta

The smallest way to try the [Delta sink](../../docs/sinks/delta.md): one CSV in, a Delta table
on the local filesystem out, with no cloud account.

`in/customers.csv` has five rows. One has an empty `customer_id`, which the `nullable: false`
check rejects. The other four are accepted.

## Install

```bash
pip install "floe-python[delta]"
```

## Run

```bash
cd example/delta-local

floe validate -c config.yml
floe run -c config.yml
```

Expected output: `rows=5 accepted=4 rejected=1`. Status is `rejected` and the exit code is `0`,
as for the other examples under the `reject` policy.

## Inspect

```bash
python -c "import polars as pl; print(pl.read_delta('out/accepted/customers'))"
cat out/rejected/customers/*.csv
```

The Delta table holds customers `1`, `2`, `3` and `5`. The rejected CSV holds the Dmitri row
with its `not_null` error.

## Notes

- `sink.write_mode: append` adds one Delta commit per run. Running the same file again is
  skipped (`reason=already_committed`): the Delta table records the batch, so `floe state reset`
  does not reload it. To reload on purpose, delete `out/`.
- `out/` and `report/` are generated and gitignored. Delete them to start over.
