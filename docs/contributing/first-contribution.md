# Your first contribution

A 15-minute path from a fresh clone to a pull request: set up, run a pipeline, run a test,
make one small change. It adds no rules of its own. The binding rules are in
[AGENTS.md](../../AGENTS.md) and [CONTRIBUTING.md](../../CONTRIBUTING.md); this page shows how to
follow them.

## 1. What Floe is, and is not

Floe is a data contract runtime for file ingestion. A YAML contract describes a dataset; Floe
reads the files, checks every file and row against the contract, writes the rows that pass to
Parquet, Apache Iceberg or Delta Lake, writes the rows that fail to a rejected output, and leaves
a JSON report of the run. One Python process on one machine.

Floe is not dbt, not a streaming engine, not distributed, and not an orchestrator (it is run
*by* Dagster or Airflow). The settled non-goals are in [AGENTS.md §7](../../AGENTS.md#7-non-goals):
a change that asks for one of them is closed.

Supported formats, storages and catalogs, and which features are `experimental` (Iceberg
compaction, for example), are listed in the [support matrix](../reference/support-matrix.md).

## 2. Set up (about 2 minutes)

You need git, Python 3.11 or later and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/openlakeforge/floe.git   # or your fork
cd floe
uv sync --all-groups --all-extras
uv run floe --version
```

`--all-extras` installs the optional Delta, ADLS, GCS and XLSX dependencies. `pyright` and the
golden suite need them, so do not drop it.

## 3. Run a pipeline (1 minute)

[`example/`](../../example/) holds a config with two entities and sample files, some of them
deliberately invalid.

```bash
cd example
uv run floe validate -c config.yml
uv run floe run -c config.yml
cat report/run_*/run.summary.json
cd ..
```

`validate` checks the config and moves no data. `run` ends with `Overall: rejected (exit_code=0)`:
the invalid rows went to `out/rejected/` as the contract asks, so the run still succeeds. The
outputs (`out/`, `report/`, `state/`) are git-ignored; delete them to run again from scratch.
[example/README.md](../../example/README.md) walks through the config.

## 4. Run one test (1 minute)

```bash
uv run pytest tests/unit/checks/test_rows.py -q   # one file
uv run pytest tests/unit/checks/test_rows.py::test_not_null_case_matches_rust_rejected_rows -q
uv run python conformance/check.py --case casts          # one golden case
```

Unit tests mirror the package layout (`tests/unit/checks/` tests `src/floe/checks/`). The golden
suite in `conformance/` runs one config per feature and diffs the output against `expected/`.
See [context/testing-strategy.md](../../context/testing-strategy.md) for which test a change needs.

## 5. Find your way around

A run reads, checks, runs, writes and reports. Where each step lives:

| Step | Path | Change it to |
| --- | --- | --- |
| Config | `src/floe/config/` (`entity.py` parses an entity) | add or validate a contract field |
| Read | `src/floe/read/<format>.py`, called from `src/floe/run/file.py` | fix a reader |
| Checks | `src/floe/checks/` (`cast.py`, `mismatch.py`, `rows.py`, `unique.py`, `values.py`, `predicates.py`) | change when a row or file is rejected |
| Run | `src/floe/run/entity.py` (one entity), `src/floe/run/file.py` (one file) | change the order of the steps |
| Write | `src/floe/write/outputs.py` (Parquet, rejected CSV), `src/floe/iceberg/`, `src/floe/delta/` | fix a sink |
| Report | `src/floe/report/entity.py` (`run.json`), `src/floe/report/summary.py` (`run.summary.json`, exit code) | change the run report |
| CLI | `src/floe/_cli.py` | change a command |
| Docs | `docs/` (published pages are listed in `docs/navigation.yaml`) | document a user-visible change |

[context/architecture.md](../../context/architecture.md) has the full module list and data flow.

## 6. Make a change and open a PR

1. Pick an open [good first issue](https://github.com/openlakeforge/floe/issues?q=is%3Aopen+label%3A%22good+first+issue%22),
   or open an issue first. One issue, one branch, one PR.
2. Branch from `main`: `git switch -c fix/<issue>-<short-name>` (`feat/`, `docs/`, ...).
3. Make the smallest change that closes the issue. A bug fix ships a test that fails without it.
4. Run the checks below.
5. Commit with a conventional title (`fix(checks): ...`, `docs: ...`) and open the PR with the
   template. It asks why the change is minimal, what you left out and which commands you ran.

### Checks: required for everyone

CI runs these and a PR does not merge until they pass ([AGENTS.md §5](../../AGENTS.md#5-checks-before-every-push)):

```bash
uv run ruff check
uv run ruff format --check
uv run pyright
uv run pytest
uv run python conformance/check.py   # a few minutes
```

CI also enforces the size budget (≤ 300 changed lines, ≤ 8 files of non-test code;
[AGENTS.md §3](../../AGENTS.md#3-hard-rules)).

### Ponytail: Claude Code agents only

The ponytail plugin and `/ponytail-review` ([AGENTS.md §2](../../AGENTS.md#2-ponytail-is-mandatory))
are for Claude Code. Everyone else applies the same ladder by hand (does this need to exist,
does it already exist, does the stdlib or an existing dependency do it) and ticks "ladder
applied" in the PR checklist.

## 7. Report a bug

Use the [bug report template](https://github.com/openlakeforge/floe/issues/new?template=bugfix.md). To make it reproducible
and safe to post:

- **Data:** a few synthetic rows that trigger the bug, never real or personal data.
- **Config:** the smallest config that fails, with credentials, tokens and private endpoints
  replaced by placeholders.
- **Versions:** `floe --version`, `python --version`, the OS, and the storage or catalog
  involved (local, S3, Polaris, ...).
- **Run report:** the entity `run.json` or `run.summary.json`, with bucket names, hosts and
  paths you consider private replaced.
