# Floe + Dagster

This folder contains the Dagster connector for Floe.

For local setup of both Dagster and Airflow with isolated virtual environments, see:
- `orchestrators/LOCAL_DEV.md`

Current model:
- Parse-time reads Floe manifests (`floe.manifest.schema.json`), not Floe YAML.
- Supports single manifest and multi-manifest directory loading.
- Builds one asset per entity and one job per manifest.
- Runs Floe with manifest execution contract and JSON logs.
- Publishes run/entity metadata from NDJSON + summary.

## What Is Implemented

- Manifest-first orchestration (`floe.manifest.schema.json`).
- Strict schema validation at manifest load time.
- Asset generation from `entities[]` (`asset_key`, `group_name` respected).
- One upstream source asset per entity (`<entity>_source`), or one shared `sources/<project>/<name>` asset per
  named source of the manifest `sources` index (group `sources`; `<project>` is `manifest_name`, else `manifest_id`).
- Manifests load from a local path or a bucket URI (`s3://...` with the `floe` extra's boto3, other schemes with the
  `remote` extra; AWS default credential chain).
- One Dagster job per manifest (stable job names).
- Multi-manifest loading (`*.manifest.json`) with collision checks.
- `local_process`, `kubernetes_job` and `databricks_job` runners.
- `execution.defaults.env` and `execution.defaults.workdir` support.
- Floe quality outcomes exposed as Dagster native Asset Checks (`cast_error`, `not_null`, `unique`, `schema_mismatch`, `file_status`) from Floe reports.

## Install

Prereqs:
- Floe 0.8.3 or newer, and at least the version that generated the manifest: see
  [Supported Floe versions](#supported-floe-versions) (`pip install floe-python`, **or** Docker with the `ghcr.io/openlakeforge/floe` image).
- A `databricks_job` runner needs the Floe installed on the cluster to accept `floe run --env` (Floe 1.4.0 or newer):
  the connector passes the Dagster lineage parent with it, and an older Floe rejects the flag, so every run fails.
  Upgrade the cluster's Floe before the connector.
- Python 3.10+.

```bash
pip install dagster-floe
pip install "dagster-floe[floe]"   # also installs floe-python, for the in-process runner
```

## Supported Floe versions

| dagster-floe | Floe | Manifest `spec_version` |
| --- | --- | --- |
| 0.16.1 | 0.8.3 or newer (the `floe` extra installs 1.9; a `databricks_job` runner needs 1.4 or newer on the cluster) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4`, `1.5`, `1.6`, `1.7`, `1.8`, `1.9` |
| 0.16.0 | 0.8.3 or newer (the `floe` extra installs 1.9 or a later 1.x; a `databricks_job` runner needs 1.4 or newer on the cluster) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4`, `1.5`, `1.6`, `1.7`, `1.8`, `1.9` |
| 0.15.0 | 0.8.3 or newer (the `floe` extra installs 1.8 or a later 1.x; a `databricks_job` runner needs 1.4 or newer on the cluster) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4`, `1.5`, `1.6`, `1.7`, `1.8` |
| 0.14.0 | 0.8.3 or newer (the `floe` extra installs 1.7 or a later 1.x; a `databricks_job` runner needs 1.4 or newer on the cluster) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4`, `1.5`, `1.6`, `1.7` |
| 0.13.0 | 0.8.3 or newer (the `floe` extra installs 1.6 or a later 1.x; a `databricks_job` runner needs 1.4 or newer on the cluster) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4`, `1.5`, `1.6` |
| 0.12.0 | 0.8.3 or newer (the `floe` extra installs 1.5 or a later 1.x; a `databricks_job` runner needs 1.4 or newer on the cluster) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4`, `1.5` |
| 0.11.0 | 0.8.3 or newer (the `floe` extra installs 1.4 or a later 1.x; a `databricks_job` runner needs 1.4 or newer on the cluster) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4` |
| 0.10.0 | 0.8.3 or newer (the `floe` extra installs 1.3 or a later 1.x) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2`, `1.3` |
| 0.9.0 | 0.8.3 or newer (the `floe` extra installs 1.2 or a later 1.x) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1`, `1.2` |
| 0.8.0 | 0.8.3 or newer (the `floe` extra installs 1.1 or a later 1.x) | `0.8`, `0.9`, `0.10`, `1.0`, `1.1` |
| 0.7.0 | 0.8.3 or newer (the `floe` extra installs 1.x; the new rule asset checks only see violations in Floe 1.0 reports) | `0.8`, `0.9`, `0.10`, `1.0` |
| 0.6.1 | 0.8.3 or newer (the `floe` extra installs 0.10.2; per-entity streaming and the rejection threshold need 0.10.2) | `0.8`, `0.9`, `0.10` |
| 0.6.0 | 0.8.3 or newer (the `floe` extra installs 0.10) | `0.8`, `0.9`, `0.10` |
| 0.5.0 | 0.8.3 or newer (the `floe` extra installs 0.9) | `0.8`, `0.9` |
| 0.4.3 | 0.8.3 or newer (the `floe/full_refresh` run tag on a `merge_scd1` entity needs 0.8.6) | `0.8` |
| 0.4.2 | 0.8.3 or newer | `0.8` |
| 0.4.1 | 0.8.3 or newer (`kubernetes_job` runs pass the profile as `-p env:FLOE_PROFILE_CONTENT`) | `0.8` |
| 0.4.0 | 0.8.1 or newer (a Glue `{domain}` database needs 0.8.2) | `0.8` |
| 0.3.1 | 0.8.1 or newer (`job_scope: domain` Jobs run `floe run --domain`) | `0.8` |
| 0.3.0 | 0.8 | `0.8` |
| 0.2.x | 0.7 and earlier | see 0.2.x docs |

With a `kubernetes_job` runner and `job_scope: domain`, an entity's checks and outputs are written as soon as Floe
reports that entity finished, while the Job still runs, so the Dagster event writes overlap the run. This needs a Floe
image 0.10.2 or newer (its `entity_finished` carries `report_uri`); an older image reports every entity at run end.
A streamed output does not carry the run-level metadata (`summary_uri`, `status`, `exit_code`, `backend_*`), and a
failed or aborted entity is reported at run end as before.

With the `kubernetes_job` runner, a config-mode run (`config_path=`) compiles the config and profile in the Dagster run
pod into one manifest, as `floe manifest generate` does, and the Job runs `floe run --manifest` on it. The run image
holds neither file, so a changed config needs no new image. The manifest goes in a ConfigMap `<job name>-manifest` that
the Job owns, so Kubernetes deletes it with the Job. The Dagster service account needs `create` on `configmaps` in the
Job's namespace for these runs, and the Job image needs at least the Floe minor version of the Dagster image. Secrets
stay `${VAR}` references, which the Job expands. Local paths resolve as they do in the run pod; local data files are
not copied. A ConfigMap holds at most 1 MiB, about 350 entities of 30 columns; the run of a bigger project fails.

With the `kubernetes_job` runner, a run of a manifest whose arguments name a profile (`-p`) reads the profile in the
run pod and hands its text to the Job as the `FLOE_PROFILE_CONTENT` env var, with `-p env:FLOE_PROFILE_CONTENT`
in place of the pod-local path. The text goes in a Secret `<job name>-profile` (key `profile.yml`) that the Job
owns, so Kubernetes deletes it with the Job; the Job spec only references it, so `get jobs` does not show the
profile's values. The Dagster service account needs `create` on `secrets` in the Job's namespace for these runs.
`${VAR}` references stay unexpanded: the Job expands them. The Job image needs Floe 0.8.3 or newer for these runs.
A profile that is already a URI such as `s3://...` is passed as is.

## Development install (from this repo)

```bash
python3 -m venv orchestrators/dagster-floe/.venv
source orchestrators/dagster-floe/.venv/bin/activate
pip install -e orchestrators/dagster-floe[dev]
```

## Generate a manifest

```bash
floe manifest generate \
  -c orchestrators/dagster-floe/example/config.yml \
  --output orchestrators/dagster-floe/example/manifest.dagster.json
```

## Manifest file or config: two ways to load

```python
from floe_dagster.assets import load_floe_assets
from floe_dagster.definitions import build_definitions, build_job_run_config_from_manifest

# 1. A manifest file generated beforehand (`floe manifest generate`)
assets = load_floe_assets(manifest_path="manifests/sales.json", runner=runner, domains=["sales"])

# 2. The Floe config (+ profile): the manifest is built in memory (`pip install "dagster-floe[floe]"`)
assets = load_floe_assets(config_path="/app/floe.yml", profile_path="/app/prod.yml", runner=runner, domains=["sales"])
run_config = build_job_run_config_from_manifest(config_path="/app/floe.yml", profile_path="/app/prod.yml")
defs = build_definitions(config_path="/app/floe.yml", profile_path="/app/prod.yml")
```

`manifest_path=` and `config_path=` are mutually exclusive, and both give the same assets and jobs.

- **Manifest file**: for CI/CD promotion (generate the manifest once, deploy it as an artifact), for Airflow, or
  when the Dagster image does not ship the Floe config or the `floe` Python core.
- **Config**: for an image that ships its config and the `floe` Python core. There's no separate
  `manifest generate` and upload step. The manifest is built in memory with `floe.build_manifest`, the same
  code path as `floe manifest generate`. Runs take `floe run -c <config> [-p <profile>] --entities ...` in
  place of `--manifest <uri>`, both in process and as a local subprocess. A `kubernetes_job` pod gets a manifest that
  the run pod compiles from them (see above), so its image needs neither file.

In config mode, pass `manifest_name="sales"` (to `load_floe_assets`, `build_definitions` or
`build_job_run_config_from_manifest`) to keep the op name of a `job_scope: domain` asset stable. Without it the name
derives from the config's path and checksum, so every edit of the config renames the op and breaks its history in
Dagster. The job name (`floe_<manifest_id>_job`) still derives from the manifest id; pin it with
`build_definitions(job_name=...)`.

## Choose each entity's upstream key

Entities of a source named in the manifest `sources` index share one `sources/<project>/<source>` dependency.
Pass `source_key_fn` to `load_floe_assets` or `build_definitions` to give each entity its own upstream asset
instead (for example, to depend on `crm/orders` and `crm/accounts` in domain mode). `entity.source_ref` and
`entity.source_resource` carry the entity's `source.ref` and `source.resource` (`None` when absent):

```python
from dagster import AssetKey

defs = build_definitions(
    manifest_path="manifests/sales.json",
    source_key_fn=lambda e: AssetKey([e.source_ref, e.source_resource]) if e.source_resource else None,  # None: default key
)
```

The function receives each manifest entity and returns an `AssetKey`, or `None` for the default. The key is a
dependency of the entity's asset like the default one, so Dagster still orders the asset after its upstream.
You own the asset behind a key you choose: Floe registers no `SourceAsset` for it, so define it in your code.

## Run the example (repo-only)

```bash
cd orchestrators/dagster-floe
FLOE_MANIFEST_DIR=./example/manifests dagster dev
```

The example workspace loads `example/definitions.py`, which wires local example files/manifest to the reusable connector APIs.
The repository example includes two manifests by domain:
- `example/manifests/hr.manifest.json`
- `example/manifests/sales.manifest.json`

## Asset checks

Every accepted-output asset automatically gets quality checks registered in Dagster — no extra config needed. After each run, the connector reads the Floe run report and publishes pass/fail results for each entity.

| Check | Fails when |
| --- | --- |
| `file_status` | One or more input files had a failed or error-level processing status (e.g., unreadable file, parse failure) |
| `cast_error` | Type-casting failures exceeded the entity's policy threshold |
| `not_null` | Null values found in non-nullable columns |
| `unique` | Duplicate values found in uniqueness-constrained columns |
| `schema_mismatch` | Incoming file schema is incompatible with the declared schema |
| `out_of_range`, `not_allowed`, `pattern_mismatch`, `length` | Values broke the column's `min`/`max`, `allowed_values`, `pattern` or length checks |
| `min_rows_per_file` | A file had fewer rows than `policy.min_rows_per_file` |
| `row_predicates` | Rows broke a `schema.checks` predicate; `predicate_violations` in the metadata counts each predicate |
| `min_rows` | The run read fewer rows than `policy.min_rows` (`min_rows_evaluated: false` when the run did not evaluate it) |

Checks appear in the Dagster UI under each asset, linked to the run that produced them. A `WARN`-severity violation marks the check as a warning; `REJECT` or `ABORT` marks it as a failure.

## Reading manifests and reports from S3

`dagster-floe` reads `s3://` manifests and Floe run reports with boto3, which the `floe` extra installs
(without boto3 it falls back to `fsspec` and the `remote` extra). It configures S3 the same way the Floe
run does, from the environment:

| Variable | Effect |
| --- | --- |
| `AWS_ENDPOINT_URL_S3`, else `AWS_ENDPOINT_URL` | Custom endpoint (MinIO, SeaweedFS, Ceph, ...). |
| `AWS_S3_FORCE_PATH_STYLE=true` (or `1`) | Path-style addressing, which most S3-compatible stores need. |
| `AWS_REGION`, `AWS_ACCESS_KEY_ID`, ... | The standard AWS chain, as for any boto3 client. |

Set these on the code-location pod (and on the run pods) so Dagster reads exactly where Floe wrote.
There is no need to replace the connector's reader: earlier versions (0.2.x) passed no endpoint or
path-style options, which is why some deployments patched `floe_dagster.assets._fsspec_read_text`.
From 0.3.0, remove that patch and set the variables above.

## Lineage integration

The connector injects two environment variables into every floe run it starts as a `kubernetes_job` or as a `databricks_job` (there as `floe run --env` flags, since the task gets no per-run environment):

- `DAGSTER_RUN_ID` — the current Dagster run ID
- `DAGSTER_JOB_NAME` — the Dagster job name

A run it starts locally (subprocess or in-process) gets only `DAGSTER_JOB_NAME`. Dagster does not set `DAGSTER_RUN_ID` in the process that runs an op, so a local run has no parent facet unless `DAGSTER_RUN_ID` is in the Dagster process's environment or in the manifest's `execution.defaults.env`.

When lineage is enabled and both variables are present, floe attaches a **parent facet** to its OpenLineage run event. This facet declares that the Floe run is a child of the Dagster run, making the lineage graph show the full Dagster → Floe pipeline hierarchy.

The Floe run event's own `job.name` is derived from `lineage.job_name` in the embedded manifest lineage config, or from the config file stem. To control it explicitly, add `job_name` to your lineage block when generating the manifest:

```yaml
# prod.yml (profile)
lineage:
  url: "http://marquez:5000"
  namespace: "my-data-platform"
  job_name: "orders-pipeline"   # sets job.name on the Floe OpenLineage run event
```

```bash
floe manifest generate -c orders.yml -p prod.yml --output manifests/orders.json
```

See [docs/guides/lineage.md](../../docs/guides/lineage.md) for the full lineage config reference.

## Full refresh for one run

Tag a Dagster run `floe/full_refresh=true` (in the Launchpad, with `dagster job launch --tags '{"floe/full_refresh": "true"}'`,
or in a schedule's `tags`) and every entity it materializes runs `floe run ... --full-refresh`, whatever the runner
(in-process, `local_process`, `kubernetes_job`, `databricks_job`, either `job_scope`). Runs without the tag
are unchanged. See [docs/reference/cli.md](../../docs/reference/cli.md) for what `--full-refresh` does in each write mode.

## Output metadata

Every accepted and rejected asset carries `floe/entity` (the manifest entity name) and `floe/output` (`"accepted"` or `"rejected"`) in its asset metadata, so tooling can tell the two apart without parsing dagster-floe's output names: `spec.metadata["floe/output"]` on each `AssetSpec` of `multi_asset.specs`.

Materialization metadata also carries, from the entity report (older reports without these keys simply add nothing):

- `floe/timings/<phase>_ms` (accepted asset): one integer per phase of the report's `timings_ms` that ran (`list_ms`, `download_wait_ms`, `read_validate_ms`, `rejected_write_ms`, `accepted_write_ms`, `archive_ms`). The phases overlap; see [docs/reference/report.md](../../docs/reference/report.md).
- `floe/max_rejection_rate`, `floe/rejection_rate`, `floe/max_rejection_rate_exceeded` (accepted asset, the Failure of an aborted entity and the `floe_file_status` check): the report's `policy` rejection-threshold keys, present only when the contract sets `policy.max_rejection_rate`.
- `entity_report_uri` (accepted and rejected asset), and on the rejected asset `floe/rejected_format` (`csv` or `parquet`) and `floe/rejected_uri`, as the report recorded them. Rejected rows are never loaded into Dagster.

When a run fails, the step failure's metadata adds what `run.failure.json` says: `floe/failure_report_uri`, `floe/error_type`, `floe/error_code` and `floe/entity_states` (qualified entity id to `completed`, `failed`, `not_started` or `unknown`; only `completed` means the entity finished). If the file cannot be found or read, `floe/failure_evidence` says `unavailable: <reason>` and the failure is raised as before.

## Notes

- This connector does **not** parse YAML directly; it consumes Floe manifests (see [Supported Floe versions](#supported-floe-versions)), read from a file or built by `floe.build_manifest` in config mode.
- Connector logic lives under `src/floe_dagster/`; local wiring for demo lives in `example/definitions.py`.
- For local development without an installed `floe` command, you can point `LocalRunner` to a custom command, e.g.:
  - `LocalRunner("python -m floe")`
- An entity runs on its `entities[].runner`, else on `runners.default`. `local_process`, `kubernetes_job` and `databricks_job` are supported; another type fails the step.
- `build_runner_from_env()` runs Floe in-process (`InProcessRunner`, through `floe.run_manifest`) when the `floe` Python core is installed in the Dagster environment, otherwise as a `floe` subprocess (`LocalRunner`). Set `FLOE_RUNNER=local` to force the subprocess. A timeout (`FLOE_RUN_TIMEOUT_SECONDS`) also runs as a subprocess, which can be killed. In-process runs are serialized within a process.
- For local setup commands, use `orchestrators/LOCAL_DEV.md`.

## What Is Not Implemented Yet

- An ECS runner.

## Releasing

This repo is a monorepo. Floe and this connector are versioned and tagged independently:

- Floe CLI release tags: `vX.Y.Z`
- Dagster connector release tags: `dagster-floe-vX.Y.Z` (triggers the PyPI publish workflow)

Example:

```bash
git checkout main
git pull
git tag dagster-floe-v0.1.0
git push origin dagster-floe-v0.1.0
```
