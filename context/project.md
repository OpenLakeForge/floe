# Floe — Project Context

## What it is

Floe is a Python data contract runtime (Polars, PyIceberg, DuckDB) for reliable file ingestion. You
describe a data contract in a YAML config file; Floe reads raw files or extracted
datasets, enforces schema and quality rules, and writes clean rows to a sink —
routing invalid rows to a separate rejected output.

It is designed for data platform teams who need reliable, auditable file ingestion without running a Spark or Flink cluster.

## Core value proposition

- **No JVM, no cluster.** A lightweight runtime. Runs on a laptop, a Lambda function, or a Kubernetes job.
- **Declarative contracts.** Schema, quality rules, and routing are expressed in YAML — not code.
- **Audit trail by default.** Every run produces a JSON report with row counts, rejected file paths, schema evolution info, and timing.
- **Cloud-native storage.** S3 (and S3-compatible stores), ADLS, GCS and local, treated uniformly.
- **Open table targets.** Accepted rows land in Parquet, Delta Lake or Apache Iceberg (REST catalog such as Polaris, or AWS Glue). Iceberg on a REST catalog also takes SCD1 and SCD2 merges.

## What it is NOT

- Not a streaming engine (no Kafka, no continuous processing).
- Not a transformation framework (no SQL, no dbt-style models).
- Not distributed — one process, one machine. Concurrency is handled via the CAS-based incremental state system, not worker coordination.

## Target users

- **Data engineers** building file ingestion pipelines (CSV drops, API exports, partner feeds).
- **Platform teams** standardising ingestion contracts across data products.
- **ML teams** needing validated, typed parquet landing zones.

## Supported formats

| Direction | Formats |
|---|---|
| Input | CSV · TSV · JSON · Parquet · ORC · Avro · XLSX · XML |
| Accepted output | Parquet · Apache Iceberg · Delta Lake (path-based) |
| Rejected output | CSV · Parquet · Apache Iceberg (quarantine table) |

## Supported storage

Local · AWS S3 (and S3-compatible stores) · Azure ADLS Gen2 and Google Cloud Storage (`adls` and `gcs` extras; no Iceberg merges or compaction on GCS, no Delta on either)

## Supported catalogs

Iceberg REST (Polaris) and AWS Glue (overwrite and append only). A Delta table on S3 can be registered in
Unity Catalog.

Floe has no DuckDB/MotherDuck sink, no fixed-width input and no Delta merges. The Rust implementation (0.7 and
earlier) had them; it is archived at [OpenLakeForge/floe-rust](https://github.com/OpenLakeForge/floe-rust).
`docs/reference/support-matrix.md` says which combinations are tested.

## Versioning

Floe follows semantic versioning. From 1.0, breaking changes wait for 2.0, minor releases only add, and patch releases only fix. `docs/reference/stability.md` is the user-facing promise: it lists the frozen surface (config YAML, manifest, run reports, events, the rejected row envelope, exit codes, error codes and exception classes, the CLI, `floe.__all__`), what a minor may add, and what is not promised. A config's `version:` is the minimum Floe major.minor it needs, and a manifest's `spec_version` is the Floe major.minor that generated it (D21, D22). See `context/bump-release.md`.
