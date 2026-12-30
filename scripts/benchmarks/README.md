# Ingestion benchmark

`ingest.py` measures one `floe run` of one entity with generated data. It is opt-in: nothing here runs on a PR except a
1,000-row smoke test (`tests/unit/test_benchmarks.py`).

This is the large-file side of Floe's performance. The 200-entity suite (`pytest -m scale tests/scale`) runs many tiny
entities of 20 rows each: it measures planning and orchestration overhead, not throughput. Don't compare the two.

## Run it

```bash
uv sync --all-groups --all-extras

# smoke run, a few seconds
uv run python scripts/benchmarks/ingest.py --rows 100000 --out /tmp/smoke.json

# the 1 GiB CSV baseline (17.5M rows, 8 files)
uv run python scripts/benchmarks/ingest.py --rows 17500000 --files 8 --formats csv,parquet,avro --out /tmp/baseline.json

# a 100,000-row append onto 10M rows, with and without a unique key
uv run python scripts/benchmarks/ingest.py --rows 100000 --sinks parquet,delta --keys none,id,composite \
  --history-rows 10000000 --reject-rate 0 --out /tmp/keys.json
```

For 10 GiB and 100 GiB, use `--rows 175000000` and `--rows 1750000000` on a machine with the disk for them: about twice
the input size, under `--workdir`. Neither size has been run yet.

The inputs are written in 1M-row pieces, except Avro, whose files are held in memory one at a time: raise `--files` with
the size. With a unique key, checking the counts takes about 8 bytes of memory per row, outside the measured process.

The Iceberg sinks and `--storage s3` need Polaris and an S3 endpoint. Start both as
`.github/workflows/python-integration.yml` does, then set `FLOE_POLARIS_URI`, `FLOE_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`
and `AWS_SECRET_ACCESS_KEY`.

`--help` lists every control: rows, files, formats, sinks, keys, history size, reject rate, distinct-key ratio, target
hits, storage, cold cache and repeats.

## What it records

The result is JSON: `environment` (Python, package versions, CPU, RAM, free disk) and one object in `results` per run.

- `seconds`, `rows_per_s`, `input_mib_per_s`: wall time of the run. Input rates use the size of the files as stored.
- `peak_rss_mib`: `VmHWM` of the run's own process. It includes file pages that Polars maps, not only allocations.
- `peak_temp_mib`: the largest size of the temporary directory, sampled.
- `timings_ms`: the phases of Floe's [run report](../../docs/reference/report.md).
- `unique_seed_ms`: time spent copying the output's existing keys. The run report has no phase for it.
- `commit_requests`, `commit_ms`: Iceberg append commits. More than one request means a retry. Null for other sinks.
- `files_written`, `small_files_count`, `total_bytes_written`: from the run report.

The input depends only on the arguments. Each run checks its accepted and rejected counts against the generated data and
fails if they differ.

## Limits

- Linux only: it reads `/proc`.
- One process on one machine. Runs share the page cache, so inputs are warm unless you pass `--cold`, which drops local
  files only.
- Polaris and SeaweedFS run on the same machine, so Iceberg numbers contain no network time and compete for its CPU.
  Don't compare them with the local Parquet and Delta numbers.
- Generated keys are sequential, so they compress well. Random keys will scan slower.
- Merges run DuckDB with Floe's own 4 GB memory limit, whatever the machine has.

## Results, 2026-12-30

Floe 1.9.1, Python 3.13, Polars 2.2.0, PyIceberg 0.12.0, deltalake 1.6.6, DuckDB 1.5.6, on 4 vCPU (Xeon 2.1 GHz) and
16 GB RAM. One run per row and a warm cache unless noted. 1% of the rows are bad, except in the 100,000-row table, where
all are good.

### Large files, append to an empty output

17.5M rows in 8 files. The CSV input is 1,010 MiB.

| Input | Output | Seconds | Rows/s | Input MiB/s | Peak RSS |
|---|---|---|---|---|---|
| CSV | Parquet | 14.3 | 1,224,000 | 71 | 1,702 MiB |
| CSV, one file (3 runs) | Parquet | 11.4–12.6 | 1,394,000–1,541,000 | 81–89 | 1,576–1,596 MiB |
| CSV, cold cache | Parquet | 11.3 | 1,549,000 | 89 | 1,682 MiB |
| CSV, unique key | Parquet | 15.7 | 1,112,000 | 64 | 1,975 MiB |
| Parquet (64 MiB) | Parquet | 4.1 | 4,253,000 | 16 | 1,562 MiB |
| Avro (901 MiB) | Parquet | 9.8 | 1,794,000 | 92 | 1,616 MiB |
| CSV | Delta | 15.4 | 1,133,000 | 65 | 1,203 MiB |
| CSV | Iceberg, local Polaris | 19.5 | 898,000 | 52 | 1,088 MiB |

The cold run was no slower than the warm one, so on this machine CSV is limited by CPU, not by disk. Runs vary by about
20%.

JSON was measured on 2M rows, because it is much slower:

| Input | Seconds | Rows/s | Input MiB/s | Peak RSS |
|---|---|---|---|---|
| CSV (111 MiB) | 1.7 | 1,206,000 | 68 | 464 MiB |
| NDJSON (234 MiB) | 51.6 | 39,000 | 4.5 | 542 MiB |
| JSON array (234 MiB) | 48.8 | 41,000 | 4.8 | 547 MiB |

### 1M rows onto 10M rows, unique key, half of them already in the output

| Output | Seconds | Peak RSS | Reading existing keys |
|---|---|---|---|
| Parquet append | 1.7 | 622 MiB | 125 ms |
| Delta append | 2.5 | 798 MiB | 800 ms |
| Iceberg append | 2.3 | 675 MiB | 254 ms |
| Iceberg SCD1 | 2.5 | 705 MiB | merge, no key read |
| Iceberg SCD2 | 3.0 | 977 MiB | merge, no key read |

### 100,000 rows onto a large output

| Output | Key | 10M rows: total (key read) | 100M rows: total (key read) |
|---|---|---|---|
| Parquet | none | 0.12 s | 0.12 s |
| Parquet | `id` | 0.34 s (0.12 s) | 2.29 s (1.38 s) |
| Parquet | composite | 0.48 s (0.23 s) | not run |
| Delta | none | 0.23 s | 0.25 s |
| Delta | `id` | 1.11 s (0.77 s) | 8.89 s (7.79 s) |
| Delta | composite | 1.74 s (1.32 s) | not run |
| Iceberg | none | 0.55 s | 0.60 s |
| Iceberg | `id` | 0.78 s (0.23 s) | 3.31 s (1.88 s) |
| Iceberg | composite | 0.89 s (0.31 s) | not run |

Without a unique key, the size of the output does not matter. With one, most of the rest of the difference is the
batch's join against the copied keys, inside `read_validate_ms`.

### Memory

There is no fixed ceiling to quote. Peak RSS for CSV to Parquet rose with the input, more slowly than the input did:

| CSV input | 111 MiB | 0.45 GiB | 1 GiB | 2 GiB |
|---|---|---|---|---|
| Peak RSS | 464 MiB | 1,111 MiB | 1,702 MiB | 2,010 MiB |

Rejected rows are not the cause: the 2 GiB run peaked at 1,968 MiB with none. For an append with a unique key, RSS
barely moves with the size of the output (309 MiB at 10M rows, 332 MiB at 100M), but temporary disk does: 97 MiB for
Parquet and Iceberg and 539 MiB for Delta at 100M rows.

### Bottlenecks found

- JSON and NDJSON read about 30 times slower than CSV ([#1907](https://github.com/OpenLakeForge/floe/issues/1907)).
- Copying the keys of a Delta output takes 4 to 6 times as long as for Iceberg or Parquet at 100M rows ([#1905](https://github.com/OpenLakeForge/floe/issues/1905)).
- An Iceberg append writes one file per chunk: 18 small files for 17.5M rows, against 4 for Parquet and Delta ([#1906](https://github.com/OpenLakeForge/floe/issues/1906)).
