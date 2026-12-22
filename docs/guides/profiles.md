# Environment profiles

Environment Profiles let you define per-environment configuration values
(variables, runner settings) in a standalone YAML file.
Profile variables feed into the same `{{VAR}}` placeholder substitution used in
Floe config files, giving you a clean separation between logic (the config) and
environment-specific values (the profile).

## Machine-readable schema

A JSON-Schema-compatible YAML schema is provided at [`schemas/profile.schema.yaml`](../../schemas/profile.schema.yaml).
It covers every field defined in this document with types, `required` /
`additionalProperties` constraints, and inline descriptions.

**AI-assisted authoring** — paste the contents of `schemas/profile.schema.yaml` into
your AI assistant (or point it at the file) and ask it to generate a valid
profile for your environment.  The schema enumerates all allowed values (e.g.
`runner.type: local|kubernetes_job|databricks_job`) and marks required fields, so generated output can be
validated immediately with a JSON Schema validator or `floe validate --profile <file>`.

## Schema v1

```yaml
apiVersion: floe/v1          # required; must be exactly "floe/v1"
kind: EnvironmentProfile     # required; must be exactly "EnvironmentProfile"
metadata:                    # required
  name: dev                  # required; non-empty string identifier
  description: "..."         # optional
  env: dev                   # optional; free-form environment label
  tags: [development, local] # optional; string list
execution:                   # optional
  runner:
    type: local              # required when execution is present
  orchestration:             # optional; see "Running entities in parallel"
    strategy: parallel       # optional; "sequential" (default) or "parallel"
    max_concurrent_entities: 4  # optional; integer >= 1
variables:                   # optional; flat string → string map
  KEY: value
report:                      # optional; see "Fixing where run reports go"
  storage: ops               # required when report is present
  prefix: activations/uat    # optional
state:                       # optional; see "Giving each developer their own state"
  storage: dev_lake          # required when state is present
  prefix: alice/state        # optional
```

### Required fields

| Field | Notes |
|-------|-------|
| `apiVersion` | Must equal `floe/v1`. |
| `kind` | Must equal `EnvironmentProfile`. |
| `metadata.name` | Non-empty string. |

All other fields are optional.

---

## Profile location

A profile is a local path, an `s3://`, `gs://` or `abfss://` URI or `env:NAME`, for `-p` / `--profile` on every command and for `profile_path=`
in the Python API. On the command line it can also be a bare name, `-p dev`, with no `/` or `\` and no `.yml` / `.yaml` suffix.
An existing file of that name in the working directory still wins; otherwise Floe looks for `dev.yml` or `dev.yaml` in
`.floe/profiles/` of the project (the nearest directory above the working directory, itself included, that has a `.floe/` directory),
then in `$XDG_CONFIG_HOME/floe/profiles/` (default `~/.config/floe/profiles/`). A name found in both fails as ambiguous, and an
unknown name fails with the locations searched and the names available there. `floe manifest generate -p dev` records the file it
resolved as `profile_uri`, not the name. `profile_path=` takes no names:

```bash
floe run -c config.yml -p s3://my-bucket/profiles/prod.yml
```

An `s3://` profile is read with the AWS default credential chain (`AWS_ENDPOINT_URL_S3` and
`AWS_S3_FORCE_PATH_STYLE` for S3-compatible stores), as an `s3://` manifest is. A missing object fails with
`profile not found: <uri>`. `floe manifest generate -p s3://...` records the URI as `profile_uri`, and the
SHA-256 of the object as `profile_checksum`. The config (`-c`) is still a local path.

A `gs://<bucket>/<key>` or `abfss://<container>@<account>.dfs.core.windows.net/<key>` profile is read the same way, with
credentials and endpoint from the environment: `GOOGLE_*` (Application Default Credentials), or `AZURE_STORAGE_ACCOUNT_KEY`
and `AZURE_CLIENT_*`. For Azurite set `AZURE_STORAGE_ENDPOINT` (and `AZURE_ALLOW_HTTP=true` for `http://`); these are
obstore's variables, Floe adds none. `az://`, `abfs://` and `gcs://` spellings are refused.

`-p env:NAME` reads the profile YAML from environment variable `NAME`, so a container or Job needs no profile file:

```bash
FLOE_PROFILE_CONTENT="$(cat profile.yml)" floe run -c config.yml -p env:FLOE_PROFILE_CONTENT
```

An unset or empty variable fails with a `FloeConfigError` naming it. The profile behaves exactly as a file one
(`${VAR}` references are expanded the same way). A profile never rebases paths, so a relative path it supplies
(e.g. through `variables`) resolves against the config's directory, as for a file profile; there is no profile
directory to resolve against. `execution.runner` is validated only: `floe run` always runs in-process and never launches
a runner, so a Job started with its own profile does not start another Job. `floe manifest generate -p env:NAME`
records `env:NAME` as `profile_uri` and the SHA-256 of the variable's content as `profile_checksum`.

### Active profile

With no `-p`, the commands that take `-p` use the profile named by `FLOE_PROFILE` (a name or any `-p` location), else the one
saved in `<project>/.floe/active`, else none. `-p` always wins. When the profile comes from either, Floe prints
`Using profile <name> (from <source>)` to stderr. `floe manifest generate` and `floe run --manifest` never use them: a compiled or
deployed artifact must not pick up a personal target. The Python API and the orchestrator connectors do not either.
An empty `FLOE_PROFILE` means no profile and skips `.floe/active`; the Dagster and Airflow connectors set it when they pass no `-p`.

```bash
floe profile list          # names in the project and user directories; * marks the active one
floe profile show         # the profile a command would use; references stay unresolved, literal secrets print as ***
floe profile show -c config.yml   # which side (profile or config) sets each variable and block
floe profile use dev       # local development: save dev in .floe/active (git-ignored)
floe validate -c config.yml
floe profile use --unset   # clear it
FLOE_PROFILE=prod floe run -c config.yml   # CI: no .floe/active needed
```

`floe profile use` creates `.floe/` in the working directory when there is no project yet. A saved name that no longer resolves
fails the command with the not-found error, naming `.floe/active`.

---

## Variable precedence and resolution

When variable sources are merged at runtime the following precedence applies
(highest wins):

```
config variables  >  env file variables  >  profile variables
```

- **Profile variables** – defined in `variables:` of the profile file.
- **Env file variables** – loaded from the YAML file named by `env.file:` in the main Floe YAML config.
- **Config variables** – defined in `env.vars:` of the main Floe YAML config.

Profile variable values may themselves contain `${VAR}` references, to profile or
config variables, that are expanded recursively (nested resolution); `env.file` and
`env.vars` values are used as written, and a `${` in one is an error. Unresolved placeholders and
circular references both produce an immediate, actionable error before
the run begins.

Only some config fields accept `{{VAR}}`, and no profile field does: see
[Fields that accept `{{VAR}}`](variables.md#fields-that-accept-var). A `{{VAR}}` left anywhere
else, such as `sink.accepted.iceberg.table: orders_{{DEV}}` or `state.prefix: "{{USER}}/state"`,
fails `floe validate` with `config_invalid_value` instead of sending every profile to one literal target.

For the full resolution rules and nested reference examples see
**[Variable resolution](variables.md)**.

---

## Examples

### dev.yml

```yaml
apiVersion: floe/v1
kind: EnvironmentProfile
metadata:
  name: dev
  env: dev
execution:
  runner:
    type: local
variables:
  CATALOG: dev_catalog
  SCHEMA: dev_bronze
  TABLE_PREFIX: dev
  INCOMING_DIR: /tmp/floe/incoming
  OUTPUT_DIR: /tmp/floe/output
  REPORT_DIR: /tmp/floe/reports
```

### uat.yml

```yaml
apiVersion: floe/v1
kind: EnvironmentProfile
metadata:
  name: uat
  env: uat
execution:
  runner:
    type: local
variables:
  CATALOG: uat_catalog
  SCHEMA: uat_bronze
  TABLE_PREFIX: uat
  INCOMING_DIR: /data/uat/incoming
  OUTPUT_DIR: /data/uat/output
  REPORT_DIR: /data/uat/reports
```

### prod.yml

```yaml
apiVersion: floe/v1
kind: EnvironmentProfile
metadata:
  name: prod
  env: prod
execution:
  runner:
    type: local
variables:
  CATALOG: prod_catalog
  SCHEMA: prod_bronze
  TABLE_PREFIX: prod
  INCOMING_DIR: /data/prod/incoming
  OUTPUT_DIR: /data/prod/output
  REPORT_DIR: /data/prod/reports
```

### Named runners

Add `execution.runners` beside `execution.runner` to define overrides. Each
named runner inherits unset fields from the default runner, including nested
resource fields. Select a name with `runner` on a domain or entity.

```yaml
execution:
  runner:
    type: kubernetes_job
    image: registry.example/floe:0.10
    namespace: floe
    resources: {memory_mb: 512}
  runners:
    large:
      resources: {memory_limit_mb: 4096}
```

### databricks.yml (runner MVP)

```yaml
apiVersion: floe/v1
kind: EnvironmentProfile
metadata:
  name: prod-dbx
  env: prod
execution:
  runner:
    type: databricks_job
    workspace_url: https://adb-1234.5.azuredatabricks.net
    existing_cluster_id: 1111-222222-abc123
    config_uri: dbfs:/floe/configs/prod.yml         # passed to floe CLI as `-c`
    python_file_uri: dbfs:/floe/bin/floe_entry.py   # spark_python_task python_file
    job_name: floe-{domain}-{env}                   # rendered before job lookup/create
    auth:
      service_principal_oauth_ref: env://DATABRICKS_TOKEN
variables:
  CATALOG: prod_catalog
```

`config_uri` and `python_file_uri` are intentionally separate: the first is the
floe YAML config the CLI is invoked with (`-c`), the second is the Python entry
script Databricks executes as `spark_python_task.python_file`. They are usually
distinct artifacts.

Databricks auth expectations for orchestrator runtimes:

- `auth.service_principal_oauth_ref` is required in the profile/manifest
  contract and must be of the form `env://<VAR>` (schema-enforced). When set,
  it is the source of truth and **takes precedence** over any
  `FLOE_DATABRICKS_OAUTH_TOKEN` fallback.
- If `auth.service_principal_oauth_ref` is not set, the runtime falls back to
  `FLOE_DATABRICKS_OAUTH_TOKEN`.
- Other reference schemes (for example `secret://...`) are rejected at runtime
  and at schema-validation time. Resolve them upstream into an env var before
  the orchestrator process starts.

Delta on Databricks: a `sink.accepted.format: delta` entity writes a path-based Delta table on S3
(see [Delta sink](../sinks/delta.md)), which Databricks can read by its path. With a `type: unity`
catalog and `sink.accepted.delta`, Floe also registers it in Unity Catalog as an external table
(see [Unity Catalog](../sinks/delta.md#unity-catalog)).

Runs of the domain job: the connectors create one Databricks job per domain, `floe-{domain}-{env}`, and start
each entity's run with `jobs/run-now`, sending that run's `floe run` arguments as `python_params`. A run's
arguments must be ASCII and at most 10,000 bytes as JSON, or the run fails before it is submitted. A run started
while another run of the job is active waits in the Databricks queue (`queue.enabled: true`) instead of being
skipped; the time it waits counts against the runner's `timeout_seconds` (default 3600).

Per-run env vars and `existing_cluster_id`:

- Databricks does not allow per-run OS env vars on a `spark_python_task`
  attached to an existing cluster. `runner.env_parameters` is therefore not
  delivered per-run; values that the floe CLI reads from the environment
  (e.g. `FLOE_ENV`) must be configured at cluster level. The orchestrator
  process still reads `env_parameters.FLOE_ENV` to render `{env}` in
  `job_name`, but does not push it to the running task.

### kubernetes.yml (pod options)

A `kubernetes_job` runner can shape the Job's pod. Every option is optional and is carried into the
manifest runner definition only when set; dagster-floe applies them (airflow-floe ignores them).

```yaml
execution:
  runner:
    type: kubernetes_job
    image: registry/floe:0.8
    namespace: floe-prod
    command: [python, -m, floe]              # container command, a string or a list
    labels: {olf.io/flow: ingest}            # added to the defaults (`app`, `floe-job`), which win on a clash
    annotations: {team: data}                # pod template annotations
    image_pull_policy: IfNotPresent
    security_context: {runAsNonRoot: true}   # container securityContext, verbatim
    node_selector: {pool: batch}
    tolerations: [{key: batch, operator: Exists, effect: NoSchedule}]   # verbatim
    backoff_limit: 2                         # Job backoffLimit, default 0
    poll_interval_seconds: 2                 # seconds between Job status reads, default 10
    env_from: [{secretRef: {name: floe-env}}]   # container envFrom, verbatim
```

`labels`, `annotations` and `node_selector` are string maps, `backoff_limit` is a non-negative integer,
and `security_context`, `tolerations` and `env_from` are copied as written: Kubernetes validates them.

The options above are the only pod options a `kubernetes_job` runner accepts. Floe copies their values into
the manifest as written and rejects only values JSON cannot carry: a mapping key that is not a string, or
`.inf` and `.nan`. When dagster-floe loads the manifest, it rejects an option with the wrong type
(`backoff_limit: two`). Any other key, such as a typo (`node_selectr`) or the Kubernetes spelling
(`securityContext`), fails `floe validate` with `unknown field profile.execution.runner.<key>`: no orchestrator
would apply it, so the pod would silently run without it.

A `local` or `databricks_job` runner still accepts the options above and leaves them out of the manifest,
so a profile copied from a `kubernetes_job` keeps loading. It rejects any other unknown key.

`poll_interval_seconds` is an integer of at least 1 (default 10): dagster-floe reads the Job's status that
often, so a Job that finishes early is only noticed at the next poll. A lower value such as `2` shortens
short Jobs at the cost of more Kubernetes API reads.

`job_scope` (`entity` by default, or `domain`) sets how many Jobs a run launches. `entity` starts one Job
per entity: each pays pod start and one poll interval, but they are isolated and run in parallel through
Dagster's executor. `domain` starts one Job per domain: pod start and polling are paid once, but its
entities run one after another.

`domain_resources` and `job_resources` size Jobs differently from `resources`, keyed by domain name and by
orchestrator job name (the Dagster job name, or the Airflow DAG id). Each value has the shape of `resources`
and replaces it wholesale. A Job takes `job_resources[<job>]` when the job that launched it is listed, else
`domain_resources[<domain>]` for a `job_scope: domain` Job, else `resources`.

```yaml
    resources: {cpu: "1", memory_mb: 1024}
    job_resources:
      silver_maintenance: {cpu: "4", memory_mb: 8192}
```

---

## Using profile variables in a Floe config

Profile variables are consumed by the standard `{{VAR}}` placeholder syntax in
the main config file.  The example below shows how catalog and schema values
defined in a profile can drive path construction.

```yaml
version: "0.8"
report:
  path: "{{REPORT_DIR}}"
entities:
  - name: customers
    source:
      format: csv
      path: "{{INCOMING_DIR}}/customers.csv"
    sink:
      accepted:
        format: parquet
        path: "{{OUTPUT_DIR}}/{{TABLE_PREFIX}}_customers.parquet"
    policy:
      severity: warn
    schema:
      columns:
        - name: customer_id
          type: string
          nullable: false
```

---

## Validation errors

The parser and validator return actionable errors for common problems:

| Situation | Error message (example) |
|-----------|------------------------|
| Wrong `apiVersion` | `profile.apiVersion: expected "floe/v1", got "floe/v2"` |
| Wrong `kind` | `profile.kind: expected "EnvironmentProfile", got "SomethingElse"` |
| Missing `metadata` | `profile.metadata is required` |
| Missing `metadata.name` | `profile.metadata.name is required` |
| Unknown field | `unknown field profile.unknownField` |
| Unknown runner | `profile.execution.runner.type: unknown runner "kubernetes"; known runners: local, kubernetes_job, databricks_job` |
| Missing `python_file_uri` | `profile.execution.runner.python_file_uri is required for databricks_job` |
| Unresolved variable | `profile variable "PATH_VAR" contains unresolved placeholder: ${UNDEFINED}` |

---

## File layout convention

Place profiles alongside the main config or in a dedicated `profiles/`
directory:

```
my-project/
├── config.yml          # main Floe config
└── profiles/
    ├── dev.yml
    ├── uat.yml
    └── prod.yml
```

See `example/profiles/` in this repository for ready-to-use templates.
The machine-readable field reference is in `schemas/profile.schema.yaml`.

## Environment catalog overrides

Profiles can carry a `catalogs:` block with the same catalog definition shape as
main Floe configs. When a command is run with both `--config` and `--profile`,
the profile `catalogs:` block replaces the config-level `catalogs:` block for
that invocation. This keeps entity logic in the shared config while moving
Iceberg catalog endpoints and Glue databases (e.g. `database: dev_{domain}_silver`) into
environment-specific files.

```yaml
apiVersion: floe/v1
kind: EnvironmentProfile
metadata:
  name: prod
catalogs:
  default: prod_polaris
  definitions:
    - name: prod_polaris
      type: rest
      uri: https://polaris.example.com/api/catalog
      warehouse: bronze
      credential: "client_credentials:${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}"
      warehouse_storage: lake_s3
      warehouse_prefix: iceberg
```

Notes:

- `warehouse_storage` still references a storage definition from the main config.
- Profile-only validation (`floe validate --profile profiles/prod.yml`) checks the
  profile schema, known keys, runner contracts, variable placeholder syntax,
  duplicate catalog names, and `catalogs.default` references.
- Full config validation (`floe validate -c config.yml --profile profiles/prod.yml`)
  additionally checks catalog/storage compatibility and entity sink bindings.

## Fixing where run reports go

A profile's `report:` block fixes where every run report of the environment is written, so a
platform can grant each environment read access on one prefix it controls (#1237):

```yaml
report:
  storage: ops             # required: a storage name from the profile or the config
  prefix: activations/uat  # optional
```

- Reports use `report.storage`, and their base is `<prefix>/<project report.path>` (the project's
  `report.path` defaults to `report`). With `storages.definitions[ops].prefix: floe`, a project
  `report.path: team_a` writes under `s3://<bucket>/floe/activations/uat/team_a/`.
- This applies to every report of the run: `run.summary.json`, each entity's `run.json` and
  `run.failure.json`. The summary records the resolved location.
- The project cannot move reports out of that prefix. `floe validate` and `floe run` fail with
  `report.path must be a relative path under the profile's report prefix (got <path>)` for an
  absolute `report.path`, a URI or a path with `..`, and with
  `report.storage=<name> differs from the profile's report.storage=<name>` when the project names
  another storage.
- Without a profile `report:` block, `report.path` and `report.storage` behave as before.

## Giving each developer their own state

Without a profile, a file-mode entity's incremental state lives under its source root, so two developers
reading one shared source share one state file. A profile's `state:` block moves every entity's state
onto a storage of its own (#1664):

```yaml
state:
  storage: dev_lake   # required: a storage name from the profile or the config
  prefix: alice/state # optional
```

- State lives at `<prefix>/<tail>` on `state.storage`, where `<tail>` is the entity's relative
  `state.path`, else `.floe/state/<domain>/<name>/state.json` (`.floe/state/<name>/state.json`
  without a domain). The `.floe` directory keeps the file out of a source listing when the prefix
  is under the source; an entity `state.path` there has no such protection.
- `floe validate` fails with `entity.name=<name> state.storage references unknown storage <name>`
  when `state.storage` names no storage.
- An entity `state.path` that is a URI, absolute or contains `..` fails with
  `entity.name=<name> entity.state.path must be a relative path under the profile's state prefix (got <path>)`.
- `floe manifest generate -p` records the storage as the entity's `state_storage`, so an orchestrated run uses
  the same state as `floe run -p` on a cloud `state.storage`. On a local one, the path stays relative, like
  any manifest `state_path`: a local manifest resolves it against the config's directory, as `floe run -p`
  does, but a remote manifest resolves it against the run's work root.
  A manifest from a profile without `state:` has no `state_storage`.
- A `type: local` storage takes no `prefix`: `floe validate` fails with
  `storages.definitions name=<name> prefix is not supported on local storage; put it in the path`
  (`profile.storages.definitions ...` for a profile storage). Put the directory in `state.prefix` or the path instead.
- Without a profile `state:` block, state stays where it was.
- Adding or changing the block does not move existing state. The next run starts from an empty state
  and treats every file as new, which duplicates rows in an append sink. To keep the history, stop
  runs and copy `state.json` to the new location first.
- Two profiles that still share one state file, but read another source root or write another
  accepted sink, fail the entity with `run_state_conflict` instead of skipping files: the state
  records the source and sink it belongs to (#1665). Give every profile that stays in use its own
  `state:` block. Rebind a shared state only to hand it over for good, with a full refresh or
  `floe state reset`: a reset forgets every processed file, so the next run replays them all and an
  append sink duplicates their rows.
- An empty `state.storage`, or an empty entity `state.path` under the block, fails with
  `config_invalid_value`.

## What a profile does not enforce

A profile routes outputs; it does not enforce access. Floe cannot tell whether two profiles read the
same source or reach each other's outputs. Keeping a shared source read-only, and keeping developers
apart, is the job of storage and catalog permissions (bucket policies, IAM, catalog grants), not Floe.

- Give each developer their own outputs, reports and state: a `{{VAR}}` in the path fields, a
  profile `storages` block with its own `prefix` (on `s3`, `adls` or `gcs`), its own `catalogs`, and a
  `state:` block ([own state](#giving-each-developer-their-own-state)). Two profiles that share a
  state file are caught only when they differ: a run fails with `run_state_conflict` (#1665) when its
  resolved source root or accepted sink differs from the binding a non-empty state already records.
  Two profiles with the same source and sink share the state without an error.
- `sink.archive` deletes each source file after copying it, so one profile's run removes the file for
  every other profile, and a read-only source fails the run with `run_archive_failed` after the
  accepted sink was written. A shared or read-only source needs archive off: use
  `incremental_mode: file`. With a profile active, `floe validate` and `floe run` print, without failing:

  ```
  warn: entity.name=<name> sink.archive deletes source files under profile <profile>; turn it off when the source is shared or read-only
  ```

## Running entities in parallel

`execution.orchestration` also sets how many entities one `floe run` process runs at once
(`floe run -c … -p …`, `floe run --manifest …` generated with the profile, and `floe.run(…, profile_path=…)`).
Dagster reads the same fields to cap its own executor.

```yaml
execution:
  runner: {type: local}
  orchestration: {strategy: parallel, max_concurrent_entities: 4}
```

- **Opt-in.** Only `strategy: parallel` runs entities in parallel threads. `sequential`, no `orchestration`
  block, or `max_concurrent_entities: 1` run them one after another in config order, as before.
  `max_concurrent_entities` defaults to `min(4, CPU count)` when `strategy: parallel` leaves it unset.
- **Never at the same time:** entities with the same Iceberg table (catalog, namespace, table), the same
  accepted path or the same incremental state file; and `merge_scd1` / `merge_scd2` entities, which run
  one at a time. They wait for each other while other entities proceed.
- **Order.** `entity_started`, `file_*` and `entity_finished` events of different entities interleave, and
  observers (including your `set_observer` callback) are called from worker threads. The
  reports, the `run.summary.json` entity list and the console summary stay in config order.
  Every entity's inputs are still listed before the first `entity_started`.
- **Failure.** A policy `abort` fails only its entity. Any other error stops new entities from starting,
  lets the running ones finish (they release or promote their incremental claims), then raises the first
  error in config order. An interrupt (Ctrl-C) is handled the same way: the running entities finish first.
- **Ephemeral disk.** Each running entity may hold up to its download prefetch window (8 files, about
  512 MiB) in a temporary directory. Size ephemeral storage for `workers × 512 MiB` plus the largest file.
- **Memory.** Each running entity holds its own chunk (up to 1M rows) in memory, and a merge entity's DuckDB
  (`memory_limit` 4 GB) can run alongside non-merge entities. Peak memory grows with `max_concurrent_entities`:
  size the pod for `workers` × one entity's working set (plus DuckDB when merges are configured), not for a sequential run.

Existing profiles that already say `strategy: parallel` for Dagster now also run the entities of a
`domain` Job in parallel inside its `floe run`.

## Hardening assessment and plan

Current profile feature gaps and fixes:

1. **No standalone profile validation path** — previously `floe validate` always
   required a config. Fixed by allowing `floe validate --profile <file>` to parse
   and validate an `EnvironmentProfile` by itself.
2. **Environment-specific catalogs forced into shared configs** — catalog targets
   are often environment-specific. Fixed by adding `profile.catalogs` and applying
   it as an invocation-scoped replacement for config-level `catalogs`.
3. **Partial profile validation only** — profile parsing rejected unknown keys and
   checked runner/variable basics, but catalog duplicates/default references had
   no profile-level guard. Fixed with profile catalog validation.
4. **Validation order inconsistency** — manifest generation validated the config
   before loading the profile, so profile-provided catalogs could not satisfy
   catalog bindings. Fixed by loading the profile first and passing profile
   catalogs into config validation.
5. **Remaining hardening work** — profile paths are local-only while config supports URI resolution,
   and profile catalog validation cannot fully verify `warehouse_storage` without
   a config. Future work should reuse config URI
   resolution for profile loading, and add a combined validation report that
   clearly separates profile-only errors from config/profile integration errors.
