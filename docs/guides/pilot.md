# Pilot playbook

Try Floe on a small synthetic project, then on your own files, and record what happened. The page is for a data team that
ingests files and wants to compare Floe with its current pipeline. You need no OpenLakeForge.

New to Floe? Do the [Quickstart](../get-started/quickstart.md) first. For Delta on a local disk, use
[`example/delta-local`](../../example/delta-local/README.md).

| Variant | Source | Accepted output | You need |
| --- | --- | --- | --- |
| [A](#variant-a-local-csv-to-parquet) | local CSV | Parquet | Python 3.11 or later, git |
| [B](#variant-b-s3-to-iceberg-through-polaris) | CSV on S3 | Iceberg, through a Polaris REST catalog | the same, and Docker, `curl` and `jq` |
| [C](#variant-c-s3-to-delta) | CSV on S3 | Delta | as B |

Start with A. All three use the contracts and files of
[`example/business-contract/project`](../../example/business-contract/project/README.md): a `sales` domain with three CSV
exports (`customers`, `orders`, `order_lines`). **The data is synthetic**: 13 rows, 4 of them wrong on purpose. It shows
behaviour. It says nothing about speed.

## Set up

Note the time before the first command: the [checklist](#success-checklist) asks for it.

```bash
git clone --depth 1 --branch v1.9.1 https://github.com/OpenLakeForge/floe
python -m venv .venv
. .venv/bin/activate
pip install 'floe-python[s3,iceberg,delta]==1.9.1'   # variant A needs only floe-python==1.9.1
```

## Variant A: local CSV to Parquet

```bash
cp -r floe/example/business-contract/project pilot
cd pilot
floe validate -c config.yml
floe run -c config.yml
```

The run ends with these totals and exits `0`:

```text
Totals: files=3 rows=13 accepted=9 rejected=4
Overall: rejected (exit_code=0)
```

### Diagnose and repair a reject

Read the rejected customers:

```bash
cat out/rejected/sales/customers/part-*.csv
```

Each row has its raw values, its position in the file (from 0) and the rule it broke. The first one, without its last two
columns (run id and source file):

```text
4,not-an-email,ES,Dan Rossi,1982-01-15,3,"[{""rule"":""pattern_mismatch"",""column"":""email"",""source"":""EMAIL"",""message"":""value does not match pattern""}]"
```

Decide who is wrong. If it is the data, fix the source file. If it is the contract, [change the
contract](#roll-out-a-new-contract-version). Here it is the data: in `in/sales/customers_export.csv`, replace
`not-an-email` with `dan@example.com`. This is also the **corrected source file** test. Run the entity again:

```bash
floe run -c config.yml --entities sales.customers
```

```text
Totals: files=1 rows=5 accepted=4 rejected=1
```

- These entities use `write_mode: overwrite`, so the corrected file replaces the accepted output.
- Rejected output is never deleted: the part of the first run is still there. Tell runs apart by `__floe_run_id`.
- With `incremental_mode: file`, a corrected file under the same name is skipped by default. If your feed works that way,
  test [Re-ingest a changed file](../concepts/incremental.md#re-ingest-a-changed-file) instead.

### Schema drift

In the header of `in/sales/customers_export.csv`, rename `EMAIL` to `MAIL`. Compare the file with the contract before you
run it:

```bash
floe contract diff -c config.yml --entity sales.customers --input in/sales/customers_export.csv
```

It exits `1`:

```text
breaking:
  customers: schema.columns[email]: missing from the file
additive:
  customers: schema.columns[MAIL]: extra in the file
```

See what a run would do, without touching the real output:

```bash
floe run -c config.yml --entities sales.customers --local scratch
```

```text
Totals: files=1 rows=5 accepted=0 rejected=5
Overall: rejected (exit_code=0)
```

> **With Floe 1.9.1, a real run here would empty the accepted customers and still exit `0`.** Every row is rejected, and
> `overwrite` replaces the output with nothing. So run `contract diff` before `floe run` and stop when it fails. Or set
> `not_null: abort` in the `rule_severity` of the `email` column: the run then exits `2` and the accepted output stays.
> See [Checks and severity](../concepts/checks.md). Later versions do that
> [without the setting](../concepts/write-modes.md#an-overwrite-that-accepts-no-row), but only when no row is accepted.

Rename the column back to `EMAIL` and run `contract diff` again. It exits `0`:

```text
customers: in/sales/customers_export.csv matches the contract
```

### Roll out a new contract version

A contract has no version number of its own. Keep it in git: a version is a commit. (`version:` in `config.yml` is the
oldest Floe release the config needs.)

1. The source adds a column. Append `,PHONE` to the header of `in/sales/customers_export.csv`, and `,+33100000000` to
   each row. `contract diff` reports it and exits `0`; a run ignores the column.

   ```text
   additive:
     customers: schema.columns[PHONE]: extra in the file
   ```

2. Declare it. In `domains/sales/customers.yml`, add this at the end of `schema.columns`:

   ```yaml
       - name: phone
         type: string
         source: PHONE
         nullable: true
   ```

   In this example the file is generated from a workbook, so a hand edit blocks the next import. With a workbook, change
   the workbook ([Business contract](business-contract.md)).
3. Check it on a branch, then compare the accepted and rejected counts with the last real run:

   ```bash
   floe validate -c config.yml
   floe contract diff -c config.yml --entity sales.customers --input in/sales/customers_export.csv
   floe run -c config.yml --entities sales.customers --local scratch
   ```

4. Merge, then run the entity:

   ```bash
   floe run -c config.yml --entities sales.customers
   python -c "import polars as pl; print(pl.read_parquet('out/accepted/sales/customers').columns)"
   ```

   ```text
   ['customer_id', 'email', 'country_code', 'full_name', 'birth_date', 'phone']
   ```

On Parquet with `overwrite`, roll back by reverting the commit and running again. A table format needs one more step to
add the column: see [Iceberg](#variant-b-s3-to-iceberg-through-polaris) and [Delta](#variant-c-s3-to-delta).

## Variant B: S3 to Iceberg through Polaris

These steps use local emulators (SeaweedFS for S3, and Polaris), started as Floe's own CI starts them. The keys below are
throwaway local values. The steps were not run on AWS S3 or a hosted Polaris; the
[support matrix](../reference/support-matrix.md) says what is tested.

From the directory that holds `floe`, write the two CI steps to a script and run it:

```bash
python -c "import yaml; [print(s['run']) for s in yaml.safe_load(open('floe/.github/workflows/python-integration.yml'))['jobs']['polaris']['steps'] if s.get('name', '').startswith(('Start', 'Bootstrap'))]" > harness.sh
bash -e harness.sh
export AWS_ACCESS_KEY_ID=spike AWS_SECRET_ACCESS_KEY=spike-s3-secret
export POLARIS_CLIENT_ID=spike-client POLARIS_CLIENT_SECRET=spike-secret
cp -r floe/example/business-contract/project pilot-s3
cd pilot-s3
```

Upload the three exports:

```bash
curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" \
  -T 'in/sales/{customers,orders,order_lines}_export.csv' http://localhost:8333/warehouse/spike/in/sales/
```

Add this at the end of `config.yml`:

```yaml
storages:
  default: local
  definitions:
    - { name: local, type: local }
    - name: lake
      type: s3
      bucket: warehouse
      prefix: spike
      region: us-east-1
      endpoint: http://localhost:8333
      path_style_access: true
catalogs:
  default: polaris
  definitions:
    - name: polaris
      type: rest
      uri: http://localhost:8181/api/catalog
      warehouse: spike
      credential: "client_credentials:${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}"
      scope: "PRINCIPAL_ROLE:ALL"
```

Replace `domains/sales/_domain.yml`. The three contracts do not change:

```yaml
name: sales
defaults:
  source:
    format: csv
    storage: lake
    path: "in/sales/{{resource}}.csv"
    options: { separator: "," }
  sink:
    accepted: { format: iceberg, storage: lake, path: "sales/{{entity.name}}", iceberg: {} }
    rejected: { format: csv, storage: lake, path: "rejected/{{entity.name}}" }
```

```bash
floe validate -c config.yml
floe run -c config.yml
```

The totals are those of variant A: `files=3 rows=13 accepted=9 rejected=4`. Read a table without Floe:

```bash
python - <<'PY'
import os
from pyiceberg.catalog import load_catalog

catalog = load_catalog(
    "polaris",
    uri="http://localhost:8181/api/catalog",
    warehouse="spike",
    credential=f"{os.environ['POLARIS_CLIENT_ID']}:{os.environ['POLARIS_CLIENT_SECRET']}",
    scope="PRINCIPAL_ROLE:ALL",
    **{
        "s3.endpoint": "http://localhost:8333",
        "s3.region": "us-east-1",
        "header.X-Iceberg-Access-Delegation": "",  # use the AWS_* keys, not keys from the catalog
    },
)
print(catalog.load_table("sales.customers").scan().to_arrow().num_rows)
PY
```

It prints `3`. For the drift and correction steps of variant A, edit the local file and upload it again before the run.

**New column.** The table keeps its columns by default, so the run of the new contract exits `1` and the table stays as
it was:

```text
Error: entity.name=customers iceberg schema evolution is not supported (column count differs: existing=5, incoming=6)
```

Allow new columns: add this at the end of `domains/sales/_domain.yml`, under `defaults`, and run again.

```yaml
  schema:
    schema_evolution: { mode: add_columns }
```

## Variant C: S3 to Delta

Keep the emulators and the environment variables of variant B. Take a fresh copy of the project with the two files you
wrote there (Delta does not use the catalog):

```bash
cd ..
cp -r floe/example/business-contract/project pilot-delta
cp pilot-s3/config.yml pilot-delta/
cp pilot-s3/domains/sales/_domain.yml pilot-delta/domains/sales/
cd pilot-delta
```

Upload the exports again with the `curl` command of variant B. In `domains/sales/_domain.yml`, change the accepted line,
and remove `schema_evolution` if you added it:

```yaml
    accepted: { format: delta, storage: lake, path: "delta/{{entity.name}}" }
```

```bash
floe validate -c config.yml
floe run -c config.yml
```

The totals are the same. Read a table without Floe:

```bash
python - <<'PY'
import polars as pl

options = {"aws_endpoint_url": "http://localhost:8333", "aws_region": "us-east-1", "aws_allow_http": "true"}
print(pl.read_delta("s3://warehouse/spike/delta/customers", storage_options=options).height)
PY
```

It prints `3`.

**New column.** Floe never alters a Delta table, so the run of the new contract exits `1` and the table stays as it was:

```text
Error: entity.name=customers delta schema evolution failed: columns differ from the table (missing: none; new: phone)
```

Write the new version to a new path, then point its readers there. In `domains/sales/customers.yml`, add:

```yaml
sink:
  accepted: { path: "delta/customers_v2" }
```

To stop the emulators and delete their data:

```bash
docker rm -f seaweedfs polaris
docker network rm harness
```

## Use your own files

Take one feed that breaks now and then, and work on a copy of its files. Keep your current pipeline running.

1. `floe add-entity -c config.yml --input <file> --dry-run` prints a first contract from a real file. Tighten it:
   [Design a contract](../concepts/data-contracts.md#design-a-contract).
2. Run it, and repeat the reject, corrected file, drift and new version steps on it.
3. Add a second feed.

## Success checklist

Set your own target for each line before you start. Record misses too.

| Question | Measure | How to record it |
| --- | --- | --- |
| Time to the first batch | From the first set-up command to the first run of your own file with accepted and rejected rows | Your clock, and `run.finished_at` in `run.summary.json` |
| Effort for a second entity | Minutes, lines of YAML, and documentation pages you had to open | Your clock, `git diff --stat` |
| Schema drift | Was it caught before the accepted output changed? By which command? | Exit code and output of `contract diff` |
| Corrected source file | Are the accepted rows right after the rerun, with no duplicate and none missing? | Row and key counts from your own reader |
| Diagnose and repair a reject | Minutes from the end of the run to the cause, then to the rerun that accepts the row | Your clock, `run.finished_at` of both runs |
| New contract version | Minutes, files changed, and manual steps on the table | Your clock, `git diff --stat` |
| CPU, memory and disk against your pipeline | Same input files, same machine, several runs of each. Skip it if the two do not do the same work | `/usr/bin/time -v floe run -c config.yml` on Linux (user and system time, maximum resident set size), and `du -sk` on each output |

The [run report](../reference/report.md) also has the rows, the duration and, per entity, the time of each phase.

## Collect evidence

This prints one line per run, with no path, entity name or row value:

```bash
python - <<'PY'
import glob, json

for path in sorted(glob.glob("report/**/run.summary.json", recursive=True)):
    summary = json.load(open(path))
    print(summary["tool"]["version"], summary["run"]["status"], summary["run"]["duration_ms"], "ms", summary["results"])
PY
```

Share:

- the Floe version, OS, CPU count, memory, storage and catalog types;
- the number, size and format of the input files, and the row and column counts;
- a config with neutral names that still shows the behaviour, and a few made-up input rows for it;
- each problem: what you expected, what happened, the error message, and how you got past it.

Never share source files, rejected files, credentials, hostnames, bucket names or paths. Rejected files hold raw source
values. Reports and error messages hold paths and names: share the lines above, and edit the messages. Read everything
once more before you post it.

## Feedback form (optional)

We ask two or three outside teams for this. Copy it into a
[GitHub discussion](https://github.com/OpenLakeForge/floe/discussions), which is public. Leave out what you cannot share.
We name your organisation only if you say so.

```text
Variant (A, B, C or your own storage and catalog):
Floe version, OS, CPU count, memory:
Input: files, total size, format, rows, columns:
Current pipeline (tool, rough size):

Time to the first accepted and rejected batch:
Effort for the second entity:
Schema drift: what changed, was it caught, by what:
Corrected file: right result after the rerun?
Reject: time to the cause, time to the repair:
New contract version: time, files changed, manual steps:
CPU, memory, disk for both pipelines (all runs), or "not comparable":

What blocked you or cost the most time:
What your current pipeline does better:
Would you continue? What has to change first?
May we quote this, and under what name:
```

## Results

**Pending.** No outside team has reported a pilot yet. This section will link to reports that a team has sent and that
others can check. Until then, the only result here is the synthetic run above. Changes to product priorities will come
from recorded feedback.
