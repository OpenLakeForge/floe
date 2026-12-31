# Decision — Storage credentials vended by an Iceberg REST catalog

## Status

Proposed (#1924, part of #1590). Docs only. The maintainer decides; merging this record accepts the recommendation.
References checked against `main` at `7728f51`.

## Recommendation

**No, not now.** Floe keeps asking the catalog for no storage credentials, and gets no config field for it.

- Sources, rejected files, reports, archive and state are not in the catalog. A setup that keeps any of them in the
  warehouse's store, as the pilot guide does, still needs the direct credential, so vending removes nothing there.
- PyIceberg does not renew a vended key, so an overwrite or append that outlives the key fails. With the AWS credential
  chain, which Floe uses today, it does renew.

It is not useless: with local sources, reports, rejected files and state, `floe run` worked with the catalog credential
alone. Neither #1590 nor #1924 names a deployment that needs this.

**What would change this:** a real deployment that may not hold a key for the warehouse, with its other files on local
disk or in a store it already has a key for. Then add one opt-in field on the catalog (see question 4).

## What was run

The Polaris 1.8.0 and SeaweedFS 4.48 images that CI uses, PyIceberg 0.12.0, DuckDB 2.0.1. Floe was patched in memory to
ask for vending in both places (`src/floe/iceberg/catalog.py:197` and `:290`) and to create no DuckDB S3 secret. No `AWS_*`
key was set, unless said otherwise. A proxy in front of the catalog and one in front of the store recorded each request
and its access key.

The CI catalog cannot vend: it is created with `stsUnavailable: true`. A second catalog on the same Polaris got a `roleArn`
and an `stsEndpoint`, and SeaweedFS got an IAM file with that role.

## 1. Which catalogs vend, and for which storages?

| Catalog | S3 | ADLS, GCS |
|---|---|---|
| Polaris, with an STS endpoint | Yes, run. The key could read, write and list its own table; another table and another prefix gave `AccessDenied` | Yes by its [documentation](https://polaris.apache.org/releases/1.7.0/vended-credentials/) (1.7.0); not run |
| Polaris as in CI (`stsUnavailable: true`) | No. Asking fails with HTTP 400: `Credential vending was requested for table ..., but no credentials are available` | Not run |
| Glue (`type: glue`) | No. Floe uses PyIceberg's Glue client, which calls the Glue API, not a REST catalog, and takes S3 keys from its own properties or the AWS chain (read in the PyIceberg code, not run) | Not applicable |

Glue also has a separate Iceberg REST endpoint that vends S3 keys by its
[documentation](https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html). A `rest` catalog in Floe has
no SigV4 option, only OAuth2. Not run, for lack of an AWS account.

So vending on S3 needs a store with STS. Whether a given S3-compatible provider has it must be checked first.

## 2. Do PyIceberg and DuckDB use vended credentials, and renew them?

Both use them, for reads and writes. `floe run` twice in each of `overwrite`, `append` (with a unique key),
`merge_scd1` and `merge_scd2` gave the right rows, and every S3 request carried a vended key.

Renewal: one run per S3 request, with the key refused as expired (HTTP 400 `ExpiredToken`) from that request on, and any
newly vended key accepted.

| Operation | Runs | Succeeded | Asked the catalog again |
|---|---|---|---|
| PyIceberg scan | 17 | 0 | No |
| PyIceberg append | 13 | 0 | No |
| PyIceberg overwrite | 39 | 0 | No |
| DuckDB scan | 7 | 7 | Yes, loads the table again and repeats the request |
| DuckDB merge (its own reads and writes; two table sizes, one with a multipart upload) | 48 | 48 | Yes, as above |

- A failed PyIceberg write committed nothing. A new `load_table` or `Table.refresh()` does bring a new key, and Floe loads
  the table just before each write. So the key must last from there to the commit, which includes reading and checking the
  inputs, because they are streamed into the write.
- After a merge, Floe reads the new manifests with PyIceberg, on a key vended just before. Refusing that key too failed
  the run after its commit, in 16 of 16 runs.
- Neither client renews ahead of time: a catalog answer that said the key had already expired changed no request.
- A rival commit during a merge was still seen as a conflict and retried correctly when the key was renewed at the same
  moment (6 points in the merge).
- For comparison, one PyArrow filesystem on the AWS chain (`credential_process`) picked up each new key after the old one
  expired. That is how PyIceberg gets its key today. DuckDB did not
  at `7728f51`; since #1935 it renews a key from the chain too.
- The table above simulates expiry. With real 900 s keys, the shortest that the store gives, used after 930 s idle, SeaweedFS
  answered HTTP 403. The PyIceberg scan and append failed, and the append worked after `Table.refresh()`. A DuckDB insert, in a transaction
  opened before the wait, renewed the key and committed.

**Fallback:** when `AWS_*` keys are also set and the catalog ignores the request (its keys were removed from the answer),
both clients silently used the `AWS_*` keys. #1590 asks for no fallback to broader credentials, so an implementation would
have to refuse an answer without keys.

## 3. What still needs direct storage credentials?

Everything that does not go through the catalog, when it is not on local disk:

| Access | Where |
|---|---|
| Sources: list and download | `run/sources.py:34`, `storage/inputs.py:206`, `:308` |
| Rejected CSV and Parquet; raw copies of refused files, also with an Iceberg rejected sink | `run/prepare.py:94`, `run/file.py:174`, `write/outputs.py:112` |
| Archive: copy, delete, mtime index, full refresh | `run/prepare.py:97`, `storage/archive.py:37-71`, `run/sources.py:111` |
| Incremental state (on the source storage by default) | `run/incremental.py:76`, `:84`, `state.py:151`, `:171` |
| Reports, summary, failure report | `run/__init__.py:159`, `:252`, `report/summary.py:173`, `:178` |
| Remote manifest or profile, and manifest output | `manifest_run.py:345`, `config/profile.py:550`, `manifest.py:483`, `_cli.py:297` |
| The Dagster connector: remote manifest and reports | `floe_dagster/manifest.py:30`, `:63`, `floe_dagster/reports.py:85` |
| Parquet and Delta accepted sinks | `run/prepare.py:98`, `run/sinks.py:183`, `delta/sink.py:40`, `:68` |
| `floe maintain` on an Iceberg table: the orphan scan lists the location itself | `maintain.py:68`, `:77`, `:80` |

Paths are under `src/floe/`, except the connector's.

- **All in one object store**, as in the pilot guide (`docs/guides/pilot.md:221-226`): the direct credential stays.
- **All local but the Iceberg tables:** no direct credential is needed for `floe run`. `floe maintain` failed with
  `s3 list objects failed for bucket warehouse: Unable to locate credentials`. With `--compact` that came after the
  compaction had been committed.
- **Sources and tables in stores with different keys:** Floe reads one AWS chain for every S3 storage
  (`storage/s3.py:76`), so this is not possible today. With `AWS_*` keys set and vending on, table requests carried only
  vended keys, so vending would allow it.

## 4. One opt-in field, or nothing?

Nothing now. If the trigger above occurs, one opt-in field on a `rest` catalog, off by default, that:

- sets the PyIceberg header and the DuckDB `ATTACH` option, and creates no DuckDB storage secret;
- fails when the catalog returns no keys;
- documents that one overwrite or append, with the reading of its inputs, must finish within the key's lifetime
  (Polaris asks for one hour by default), until PyIceberg renews;
- lists the table location through the table's own file access in `floe maintain`, or refuses it.

It must stay opt-in: on by default, it would break every catalog that cannot vend, the one in CI included.

## Not tested

Real AWS, ADLS, GCS, Glue's REST endpoint, and catalogs other than Polaris.
