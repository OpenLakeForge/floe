# Floe + Airflow (MVP example)

This folder contains:

- a reusable Python connector package (`src/airflow_floe`)
- example DAGs (`dags/`) that consume the package

For local setup of both Dagster and Airflow with isolated virtual environments, see:

- `orchestrators/LOCAL_DEV.md`

airflow-floe is a supported Floe connector (Beta), linted and type-checked in CI like dagster-floe.

The tests run on a real Airflow. From the repo root, in an environment with the package installed
(`pip install -e orchestrators/airflow-floe`):

```bash
python -m unittest discover -s orchestrators/airflow-floe/tests -p "test_*.py"
```

## Supported Floe versions

| airflow-floe | Floe |
| --- | --- |
| 0.14.x | 0.8, 0.9, 0.10, 1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8 or 1.9 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.13.x | 0.8, 0.9, 0.10, 1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7 or 1.8 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.12.x | 0.8, 0.9, 0.10, 1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6 or 1.7 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.11.x | 0.8, 0.9, 0.10, 1.0, 1.1, 1.2, 1.3, 1.4, 1.5 or 1.6 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.10.x | 0.8, 0.9, 0.10, 1.0, 1.1, 1.2, 1.3, 1.4 or 1.5 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.9.x | 0.8, 0.9, 0.10, 1.0, 1.1, 1.2, 1.3 or 1.4 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.8.x | 0.8, 0.9, 0.10, 1.0, 1.1, 1.2 or 1.3 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.7.x | 0.8, 0.9, 0.10, 1.0, 1.1 or 1.2 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.6.x | 0.8, 0.9, 0.10, 1.0 or 1.1 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.5.x | 0.8, 0.9, 0.10 or 1.0 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.4.x | 0.8, 0.9 or 0.10 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.3.x | 0.8 or 0.9 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.2.x | 0.8 (`pip install floe-python`, or the `ghcr.io/openlakeforge/floe` image) |
| 0.1.x | 0.7 and earlier |


## Contents

- `schemas/`: JSON Schemas for XCom payloads
- `src/airflow_floe/manifest.py`: manifest loader
- `src/airflow_floe/manifest_model.py`, `src/airflow_floe/schemas/`: the manifest classes and schema, copied from dagster-floe and `orchestrators/schemas/`
- `src/airflow_floe/runtime.py`: shared runtime helpers (manifest context, run event parsing, summary loading)
- `src/airflow_floe/hooks.py`: reusable manifest hook (`FloeManifestHook`)
- `src/airflow_floe/operators.py`: reusable run hook/operator (`FloeRunHook`, `FloeRunOperator`)
- `example/config.yml`: small Floe config for demo
- `dags/floe_example_operator_dag.py`: example DAG using `FloeRunOperator`

## Configuration

The connector is driven entirely by environment variables. No code changes are needed to switch between single-manifest, multi-manifest, or fallback mode.

| Env var | What it does |
| --- | --- |
| `FLOE_MANIFEST` | Primary: path to a Floe manifest JSON of a [supported version](#supported-floe-versions) — enables asset registration at parse time |
| `FLOE_MANIFEST_DIR` | Multi-manifest mode: directory of `*.manifest.json` files; one DAG per file |
| `FLOE_CONFIG` | Config path that replaces the manifest's `config_uri`, and the fallback run config when the manifest file does not exist — the DAG then still executes `floe run`, but no assets are registered |
| `FLOE_CMD` | Override the `floe` binary path (default: `floe` on `$PATH`) |

**No manifest file:** If `FLOE_MANIFEST` points to a file that does not exist, `build_dag_manifest_context_or_empty` logs a warning and returns an empty asset context — one task on the Airflow worker runs `floe run` for every entity of `FLOE_CONFIG`, and no assets are registered or materialized.

**Manifest that cannot be loaded:** A manifest file that exists but is invalid (cut short, schema error, written by a newer Floe) raises, and Airflow shows an import error with its path and the cause. An import error covers the whole DAG file: with `FLOE_MANIFEST_DIR`, one invalid manifest stops every DAG of the example DAG file until it is fixed. Validate manifests before you deploy them, or use one DAG file per manifest.

> **Note:** Setting only `FLOE_CONFIG` without a valid `FLOE_MANIFEST` does not guarantee "no assets". When `FLOE_MANIFEST` is unset, the example DAG defaults to the bundled example manifest (`example/manifest.airflow.json`), which registers its own assets. To run with no assets, either point `FLOE_MANIFEST` to a path that does not exist, or remove the default fallback from your DAG code.

**Multi-manifest mode:** Each JSON file in `FLOE_MANIFEST_DIR` becomes a separate DAG. The DAG ID is derived from the manifest file name — for example `orders.manifest.json` → DAG `floe_orders`. Entity tasks within the DAG are generated from the manifest's `entities[]` list.

## Manifest settings

The example DAG calls `build_floe_tasks(context)` and passes `orchestration_max_active_tasks(context)` as the DAG's `max_active_tasks`. The settings follow dagster-floe.

| Manifest setting | Airflow behaviour |
| --- | --- |
| `execution.orchestration` | `strategy: sequential` sets the DAG's `max_active_tasks` to 1 (whatever `max_concurrent_entities` says); otherwise `max_concurrent_entities` is the cap; unset leaves Airflow's default. `max_active_tasks` counts across the DAG's runs, and the order of tasks is not fixed. |
| `entities[].runner` | The runner of the entity, else `runners.default`. `local_process`, `kubernetes_job` and `databricks_job` are supported; another type fails the task. One `FloeRunOperator` takes entities of one runner only. |
| `execution.log_format` | Must be `json` for a `local_process` run. |
| `runners.definitions.*.job_scope` | `domain` on a `kubernetes_job` runner makes one task (one Job) per domain and runner, running its entities one after another; otherwise one task per entity. |
| `runners.definitions.*.domain_resources` | A domain-scoped task is sized from `domain_resources[<domain>]`, which replaces `resources` wholesale; a domain not listed keeps `resources`. |
| `runners.definitions.*.job_resources` | Every task of a DAG listed in `job_resources[<dag_id>]`, per-entity or domain-scoped, is sized from it instead of `domain_resources` and `resources` (wholesale); a DAG not listed is sized as above. |
| `resources.cpu_limit`, `resources.memory_limit_mb` | The pod's limits. `cpu` and `memory_mb` are only the requests: a pod with no limit fields has no limits. |
| `labels`, `annotations`, `image_pull_policy`, `security_context`, `node_selector`, `tolerations`, `backoff_limit`, `env_from` | Set on the Job's pod as written; `backoff_limit` is the Job's `backoffLimit` (default 0). The connector's own labels (`app`, `floe-job`, `floe-task`) win on a clash. |

## Lineage parent run

Floe sets the OpenLineage `parent` facet from `AIRFLOW_CTX_DAG_RUN_ID`, `AIRFLOW_CTX_DAG_ID` and
`AIRFLOW_CTX_TASK_ID` in the environment of `floe run` ([lineage guide](../../docs/guides/lineage.md)).
Only the `local_process` runner gets them: Airflow 3 exports them into the task process, and the `floe run`
subprocess inherits its environment. A `kubernetes_job` or `databricks_job` run gets no parent facet: the
connector does not pass these variables to the Job or the Databricks run. A fixed value can be set with the
runner's `env` (Kubernetes) or `floe run --env KEY=VALUE` in `execution.base_args` (Databricks; the cluster's Floe must be 1.4.0
or newer, the first to accept `floe run --env`), but not the current DAG run's id.

## Quick usage

1. Make sure `floe` is available in PATH (or set `FLOE_CMD`).

2. (Optional but recommended) install the connector package:

   ```bash
   python -m pip install -e orchestrators/airflow-floe
   ```

3. Point Airflow DAGs folder to `orchestrators/airflow-floe/dags`.

4. Set env vars:

   ```bash
   export FLOE_CMD="floe"
   export FLOE_MANIFEST="/absolute/path/to/orchestrators/airflow-floe/example/manifest.airflow.json"
   # optional multi-manifest mode (1 manifest => 1 DAG):
   # export FLOE_MANIFEST_DIR="/absolute/path/to/orchestrators/airflow-floe/example/manifests"
   # optional fallback (no assets registered):
   # export FLOE_CONFIG="/absolute/path/to/orchestrators/airflow-floe/example/config.yml"
   ```

5. Generate manifest from Floe config:

   ```bash
   floe manifest generate \
     -c orchestrators/airflow-floe/example/config.yml \
     --output orchestrators/airflow-floe/example/manifest.airflow.json
   ```

   For multi-manifest mode (one DAG per manifest), generate domain manifests:

   ```bash
   floe manifest generate \
     -c orchestrators/airflow-floe/example/config.hr.yml \
     --output orchestrators/airflow-floe/example/manifests/hr.manifest.json

   floe manifest generate \
     -c orchestrators/airflow-floe/example/config.sales.yml \
     --output orchestrators/airflow-floe/example/manifests/sales.manifest.json
   ```

6. Trigger DAG `floe_example_operator`.
   In multi-manifest mode (`FLOE_MANIFEST_DIR`), DAGs are generated as `floe_<manifest_name>`.

## Notes

- The DAG uses Floe CLI contracts directly and expects:
  - run log schema: `floe.log.v1`
  - terminal event: `run_finished`
- Assets are created at parse time from `FLOE_MANIFEST` and materialized when run tasks finish.
- `floe_example_operator` also publishes asset events when manifest assets are available.
- The returned task payload shape follows `floe.airflow.run.v1`.
- Local run summaries emitted as `local://...` are resolved and loaded by the connector runtime helpers.
- Floe NDJSON stdout/stderr are streamed into task logs (Audit/Task Log view) and still parsed for `run_finished`.
