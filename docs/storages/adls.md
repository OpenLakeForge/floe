# ADLS storage

This document describes current Azure Data Lake Storage Gen2 (ADLS) support in Floe. Floe reads and
writes through the Azure Blob endpoint of the storage account, with `obstore`.

## Requirements

Install the extra: `pip install 'floe-python[adls]'`. A config with a `type: adls` storage fails
validation without it.

Credentials come from the environment, never from the config. The `obstore` Azure store reads the
usual variables, for example:

- `AZURE_STORAGE_ACCOUNT_KEY` (account key)
- `AZURE_STORAGE_SAS_TOKEN` (shared access signature)
- `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET` (service principal)
- `AZURE_FEDERATED_TOKEN_FILE` (workload identity), or a managed identity on Azure compute

The identity needs read, write and delete on the container's blobs: Floe writes the incremental
state, archives sources by copy then delete, and removes superseded files.

## Temporary credentials

"Renewed" means that a run that outlives the credentials gets new ones and continues.

| Credentials | Works | Renewed |
|---|---|---|
| `az login` | only with `AZURE_USE_AZURE_CLI=true` in the environment | yes, for as long as `az` returns tokens |
| SAS token (`AZURE_STORAGE_SAS_TOKEN`) | yes | no |
| Service principal | yes | yes |

- Without `AZURE_USE_AZURE_CLI=true`, Floe ignores `az login` and asks the machine for a managed identity. If that
  fails, the error names the variable.
- An expired SAS token fails with `storage_access_denied`. When `az` returns no token the code is `storage_error`, because
  Floe cannot tell a login that is over from an outage; the message has the text of `az`. Log in again, or set a new token, and rerun.
- What a run leaves behind, and when a rerun reads the files again, is described for
  [S3](s3.md#when-credentials-expire-during-a-run). A SAS token that expired during a run on Azurite left the same.

How this was tested: SAS tokens with `floe run` into Parquet on Azurite. `az login` and the service principal per client
library, with a stand-in for `az` and a local server that expires its tokens after a few seconds. Not tested: Azure, a
real login, a managed identity, workload identity.

## Config example

```yaml
storages:
  default: local
  definitions:
    - name: local
      type: local
    - name: lake
      type: adls
      account: mystorageaccount
      container: raw
      prefix: data

entities:
  - name: customers
    source:
      format: csv
      path: inbox/customers
      storage: lake
    sink:
      accepted:
        format: parquet
        path: outbound/customers
        storage: lake
      rejected:
        format: csv
        path: outbound/customers_rejected
        storage: lake
    policy:
      severity: reject
    schema:
      columns:
        - name: customer_id
          type: string
```

`account` and `container` are required; `prefix` is optional. Resolved URIs are formed as:

```
abfss://<container>@<account>.dfs.core.windows.net/<prefix>/<path>
```

## URI forms

A path is relative to the storage (and its `prefix`), or an explicit `abfss://` URI of the same
container and account. Nothing else is accepted: `az://`, `abfs://` and `https://` URIs fail
validation, and an `abfss://` URI of another container or account fails with a mismatch error.

An object key has no leading `/` and no empty segment (`a//b`): Floe refuses such a path instead
of letting the store name another object.

## Emulators

`endpoint` points Floe at an Azure-compatible service such as Azurite, for example
`http://127.0.0.1:10000/devstoreaccount1`. Plain `http://` is allowed for an endpoint. The URIs
Floe reports stay `abfss://<container>@<account>.dfs.core.windows.net/...`. Without `endpoint`, Floe
uses `https://<account>.blob.core.windows.net`.

## Supported behavior

- Inputs: CSV, TSV, JSON (array/ndjson), ORC, Parquet, XLSX, Avro and XML, by prefix listing plus
  suffix filtering, downloaded to a temp directory and read locally.
- Outputs: accepted Parquet parts, rejected CSV or Parquet parts, and JSON reports, each built in
  memory then uploaded.
- Incremental state and `sink.archive`.
- The state file is coordinated by compare-and-swap on the blob's ETag, see
  [the decision record](https://github.com/OpenLakeForge/floe/blob/main/context/decisions/incremental-state-cas.md).

## Prefix matching

A source path without a glob is one file or one folder, as on S3, with or without a trailing `/`:
`data/inbox` reads `data/inbox/a.csv`, not `data/inbox_old/b.csv`. To read both folders, use a glob
such as `data/inbox*/**`. A glob in the path needs a non-empty literal prefix before the first
wildcard. Listing is recursive and sorted by key.

## Limitations

- Iceberg on ADLS writes through PyIceberg's fsspec FileIO (`adlfs`, installed with the `adls`
  extra). Merges and compaction attach DuckDB with an Azure secret. Against Azurite CI tests the FileIO
  settings, an `abfss://` read and write, DuckDB reaching the endpoint, and an `overwrite` and `append` run
  with an in-process catalog; no run with a real REST catalog and no merge is tested, so they are
  `untested` end to end.
- Delta on ADLS is refused with `config_not_supported`.
- `floe maintain` lists table locations on `adls` through the object-store client.
  `floe manifest generate` and `floe run --manifest` support `adls`: the manifest records the
  `abfss://` URIs the run writes, and a manifest run writes its report there.
- A manifest (`--manifest`, `manifest generate -o`) and a profile (`-p`) can be read and written at an
  `abfss://` URI, as at `s3://` and `gs://` (tested on Azurite, #1389).
- What is tested, and against which emulator: [support matrix](../reference/support-matrix.md#tested-combinations). Azurite is an emulator, not Azure.
- Parquet and ORC inputs use a temp download plus a local read, as on S3.

## Contributors

`python-integration.yml` runs the `adls` tests against Azurite in the `object-stores` job:
`uv run pytest -m adls tests/integration`, with `FLOE_AZURITE_ENDPOINT` and
`AZURE_STORAGE_ACCOUNT_KEY` set.
