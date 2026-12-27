# OpenLineage

Floe can emit run and entity lifecycle events to any
[OpenLineage](https://openlineage.io)-compatible HTTP endpoint (Marquez,
Atlan, OpenMetadata, Astronomer, etc.).

## Configuration

Add a `lineage` block at the root of your config file:

```yaml
lineage:
  url: "https://marquez:5000"
  endpoint: "api/v1/lineage"         # optional, default shown
  namespace: "my-floe-namespace"
  dataset_namespace: "my-floe-namespace"  # optional, defaults to namespace
  api_key: "${OPENLINEAGE_API_KEY}"    # optional — Bearer token, read from the environment
  timeout_secs: 5                       # optional, default 5
  producer: "https://github.com/myorg/floe"  # optional
  job_name: "orders_ingestion"          # optional
```

| Field          | Required | Description |
|----------------|----------|-------------|
| `url`          | yes      | Base URL of the OpenLineage-compatible endpoint |
| `endpoint`     | no       | Path joined to `url` for POST requests (default: `api/v1/lineage`) |
| `namespace`    | yes      | OpenLineage namespace used for job identity |
| `dataset_namespace` | no   | Namespace for Iceberg output datasets, accepted and rejected; defaults to `namespace` |
| `api_key`      | no       | Bearer token for the `Authorization` header. `${VAR}` reads it from environment variable `VAR` at run time; if `VAR` is unset or empty, no key is sent. When `api_key` is not set at all, Floe falls back to the `OPENLINEAGE_API_KEY` environment variable at run time. |
| `allow_plain_http_api_key` | no | `true` sends the key over plain `http://` to a non-loopback host (default: `false`; see below) |
| `timeout_secs` | no       | HTTP request timeout in seconds (default: `5`) |
| `producer`     | no       | URI identifying this producer. Defaults to the versioned release URL for the current build (e.g. `https://github.com/OpenLakeForge/floe/releases/tag/v0.4.2`). |
| `max_failures` | no       | Consecutive failures before the circuit opens (default: `3`) |
| `job_name`     | no       | Stable OpenLineage job name for top-level `RunStarted`/`RunFinished` events. Defaults to the config file stem (e.g. `orders.yml` → `orders`), fallback `floe-run`. Use this to group multiple runs under the same Marquez job node. |

`api_key: "${VAR}"` is read from environment variable `VAR` when the run starts,
so the key never appears in the config, a profile or a generated manifest. If
`VAR` is unset or empty, Floe prints a `warn: lineage:` line and sends events
without a key: it does not fall back to `OPENLINEAGE_API_KEY`, since the config
named another variable. `VAR` must be a plain variable name (letters, digits and
`_`, not starting with a digit).

Floe never sends the key over plain `http://`: unless `url` is `localhost`, `127.0.0.1` or
`::1`, it prints a `warn: lineage:` line and sends events without a key. Use an `https://` URL.
For a trusted network such as an in-cluster service, set `allow_plain_http_api_key: true` (default `false`) to send the key over plain `http://` anyway; Floe still prints a `warn: lineage:` line at start-up.
A request that carries the key to a loopback `url` (`localhost`, `127.0.0.1`, `::1`) goes direct, never through an `http_proxy`, so the key does not reach a proxy.
`api_key` also supports `{{VAR}}` placeholder expansion via the same profile and
env-vars mechanism used for the rest of the config, but the expanded value is a
literal key: `floe manifest generate` refuses to write it into a manifest.

### Runtime credential resolution (`OPENLINEAGE_API_KEY`)

When `lineage.api_key` is not set, Floe resolves the Bearer token from the
`OPENLINEAGE_API_KEY` environment variable when the lineage observer is
constructed — the same variable the OpenLineage Python client and `dbt-ol` read.
Resolution order:

1. An explicit `lineage.api_key` is used: a `${VAR}` reference is read from the
   environment (unset or empty: no key, and steps 2-3 are skipped), anything else
   is used as-is, except an unresolved `{{VAR}}` placeholder, which counts as
   absent and falls through to step 2.
2. Otherwise, `OPENLINEAGE_API_KEY` from the process environment is used.
3. If neither is present, events are sent unauthenticated.

**Recommended for orchestrated runners and manifest replay.** Omit
`lineage.api_key` from configs and profiles and inject `OPENLINEAGE_API_KEY` into
the runner environment (for example, from a Kubernetes Secret). The credential
then stays in the pod environment and is never serialized into a generated
manifest, Git, or object storage. This mirrors how OpenLineage-based tools such
as `dbt-ol` supply the OpenMetadata ingestion token.

> An unresolved `{{VAR}}` placeholder that survives into a generated manifest —
> for example a profile-only `api_key` that was never templated — is treated as
> absent, so replay falls back to `OPENLINEAGE_API_KEY` instead of sending the
> literal placeholder as the token.

## Events emitted

For each Floe run, Floe posts OpenLineage `RunEvent` objects to
`POST <url>/<endpoint>`, where `endpoint` defaults to `api/v1/lineage`:

For OpenMetadata's native OpenLineage endpoint:

```yaml
lineage:
  url: http://openmetadata:8585
  endpoint: api/v1/openlineage/lineage
  namespace: dagster            # stable job identity
  dataset_namespace: iceberg    # catalog-service dataset namespace
```

`dataset_namespace` governs the Iceberg output datasets, accepted and rejected; source and
non-Iceberg sink datasets retain their physical storage namespaces. An Iceberg dataset is named
`<namespace>.<table>` after the table the run writes, with the Glue database in place of the namespace
on a Glue catalog (see [Table location](../sinks/iceberg.md#table-location)).

| Floe lifecycle        | OpenLineage event type | Notes                                                                  |
|-----------------------|------------------------|------------------------------------------------------------------------|
| Run begins            | `START`                | Top-level run job                                                      |
| Entity begins         | `START`                | Per-entity job `<namespace>.<entity>`                                  |
| Entity finishes (ok)  | `COMPLETE`             | Inputs = source dataset; outputs = accepted (+ rejected) sink datasets |
| Entity finishes (err) | `FAIL`                 | Same input/output structure as COMPLETE                                |
| Run finishes (ok)     | `COMPLETE`             | Top-level run job                                                      |
| Run finishes (err)    | `FAIL`                 | Top-level run job                                                      |

### Datasets on entity COMPLETE/FAIL events

Each entity event carries the actual data movement as OpenLineage datasets:

- **`inputs`** — one dataset named after `source.path`; a path on an S3, GCS or ADLS storage is named by its
  URI, with the bucket or container as the namespace, and a local path as it is in the config, under `file`
- **`outputs`** — one dataset named after the accepted sink; plus one named
  after the rejected sink when a rejected sink is configured

This produces a lineage graph in Marquez (and compatible tools) of the form:

```text
source path  →  <namespace>.<entity> job  →  accepted sink path
                                          →  rejected sink path (when present)
```

Manifest replay (`floe run --manifest`) emits the same `inputs`/`outputs`
datasets as a direct config run — the entities embedded in the manifest carry
the resolved source and sink identities used to build them.

### Facets on entity COMPLETE/FAIL events

Attached to the **accepted output dataset**:

- **`SchemaDataset`** (`schema`) — column names and types from `schema.columns`
- **`DataQualityMetrics`** (`dataQualityMetrics`) — accepted row counts for the output dataset
- **`FloeQualityRun`** — `entity`, `rejectionRate`, `files`, `rows`, `warnings`, `errors`. It does not carry accepted/rejected counts; those live in the `DataQualityMetrics` facets (accepted on the accepted output dataset, rejected on the rejected one).
- **`ColumnLineageDatasetFacet`** (`columnLineage`) — output columns mapped to
  source fields when configured, or to the same source field name by default

When a rejected sink is configured, the rejected output dataset carries its own
`DataQualityMetrics` facet with rejected row counts.

### ParentRun facet (Airflow / Dagster)

Floe reads the parent run from the environment of the `floe run` process and
attaches it as a `parent` run facet to all run events — both the top-level run
(`START`/`COMPLETE`/`FAIL`) and each entity-level job (`START`/`COMPLETE`/`FAIL`):

| Orchestrator | Environment variables read                                                    |
|--------------|-------------------------------------------------------------------------------|
| Airflow      | `AIRFLOW_CTX_DAG_RUN_ID`, `AIRFLOW_CTX_DAG_ID`, `AIRFLOW_CTX_TASK_ID`       |
| Dagster      | `DAGSTER_RUN_ID`, `DAGSTER_JOB_NAME`                                          |

The facet is set only when the run id variable (`AIRFLOW_CTX_DAG_RUN_ID` or
`DAGSTER_RUN_ID`) is present; the Airflow variables win when both are. Whether
they reach `floe run` depends on the connector's runner:

| Connector | Runner | Parent facet set? |
|-----------|--------|-------------------|
| airflow-floe | `local_process` | Yes. Airflow 3 exports `AIRFLOW_CTX_*` into the task process's environment before `execute`, and the `floe run` subprocess inherits it. |
| airflow-floe | `kubernetes_job` | No. The Job's container gets only the runner's `env` and `secrets`. |
| airflow-floe | `databricks_job` | No. Nothing passes the Airflow variables to the Databricks run. |
| dagster-floe | local / in-process | No, unless `DAGSTER_RUN_ID` is already in the environment of the Dagster process or set in the manifest's `execution.defaults.env`. dagster-floe sets only `DAGSTER_JOB_NAME` here, and Dagster does not set `DAGSTER_RUN_ID` for the process that runs an op. |
| dagster-floe | `kubernetes_job` | Yes. dagster-floe sets both variables on the Job. |
| dagster-floe | `databricks_job` | Yes. A Databricks `spark_python_task` gets no per-run environment, so dagster-floe passes both variables with `floe run --env KEY=VALUE` (see [cli.md](../reference/cli.md)). The cluster's Floe must be 1.4.0 or newer: Floe 1.3 rejects `--env` and the run fails. |

Where the connector does not pass them, you can set the variables yourself: in
the runner's `env` for a `kubernetes_job`, or with `floe run --env KEY=VALUE` in
the manifest's `execution.base_args` for a `databricks_job` (the cluster's Floe must
be 1.4.0 or newer, the first to accept `floe run --env`). Both come from the
manifest, so they are the same for every run. The manifest has no token for the
Airflow DAG run id (airflow-floe's `{run_id}` is Floe's run id, built from the
DAG run id and the task id), so a per-run parent cannot be set this way today.

## Resilience: circuit breaker and retry

Floe uses a circuit breaker to avoid blocking long pipelines when the lineage
endpoint is down or slow.

**Retry behaviour** — transient failures (connection errors, HTTP 5xx, 429) are
retried up to 3 times with 0 / 100 / 500 ms backoff before counting as a
failure. Non-retryable 4xx errors (e.g. 401 bad API key) are counted immediately
without retrying.

**Circuit breaker** — after `max_failures` consecutive failures (default 3,
configurable via `lineage.max_failures`), the circuit opens for the remainder of
the run. Subsequent events are skipped immediately with no HTTP calls. A single
`lineage_circuit_open` warning is emitted when the circuit trips.

**Recovery** — the circuit resets at the start of each new run (`RunStarted`),
so a recovered endpoint is retried in the next pipeline execution without
restarting the process.

A `lineage_http_error` warning is emitted whenever an event is dropped (whether
retried or not) so silent event loss is always visible in operator logs.

## Fail-silent behaviour

HTTP errors that do not trip the circuit breaker are emitted as `warn`-level
log events and do not affect the run outcome. The ingestion continues normally.

Warnings are always surfaced to stderr even when `--log-format off` is used,
so misconfigured endpoints are always visible in operator logs.

## Lifecycle correctness

Floe ensures every run produces a well-formed OpenLineage lifecycle:

- A `START` event is always emitted before any `COMPLETE` or `FAIL` event for
  both the top-level run and each entity job.
- If `run_with_base` fails during config validation or context construction
  (before execution begins), a `START` event is emitted in the failure path so
  consumers never see a bare `FAIL` without a prior `START`.
- If `run_with_base` fails after the run has already started (e.g. during
  input resolution), the existing `START` is not re-emitted.

## Log format and lineage

Lineage emission is independent of `--log-format`. Even with
`--log-format off` (the default), OpenLineage events are posted normally.

## Example config

```yaml
version: "0.8"
lineage:
  url: "http://localhost:5000"
  namespace: "data-platform"
  api_key: "{{MARQUEZ_API_KEY}}"
  timeout_secs: 10

entities:
  - name: orders
    source:
      format: csv
      path: /data/orders/
    sink:
      accepted:
        format: parquet
        path: /lake/orders/
      rejected:
        format: csv
        path: /lake/orders/rejected/
    policy:
      severity: reject
    schema:
      columns:
        - name: order_id
          type: string
        - name: amount
          type: number
```
