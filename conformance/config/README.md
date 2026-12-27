# Config conformance cases (`floe validate`)

Each case is a config (and optionally a profile) with the outcome of `floe validate`. See
[../README.md](../README.md) for checking and recording.

## Layout

```
conformance/config/<case>/
├── config.yml          run as `floe validate -c config.yml` from a temp copy of the case
├── profile.yml         optional: adds `--profile profile.yml`
├── <other files>       includes, sources and domain files of a project layout
└── expected/validate.json
```

`expected/validate.json` is `{"ok": true}` or `{"ok": false, "error": "<message>"}`. The message is the text after
`Error: ` on stderr, with absolute paths masked as `<ROOT>`. A successful validate
is not compared beyond `ok`: its summary output belongs to the CLI cases.

Cases under `conformance/config/` are `floe validate` cases; every other case is a `floe run` case.
`check.py` runs `uv run floe validate -c config.yml [--profile profile.yml]` and expects the same
`Error: <message>` line on stderr.

## Case names

| prefix | content |
|---|---|
| `val1_` | validation up to the sink write mode: version, entities, lineage, report, PII, state, source, sink |
| `val2_` | validation from the merge options on: merge, catalog binding, partitioning, schema, keys, storage and catalog registries, JSON selectors |
| `parse_` | parsing: YAML loading, includes, domains, sources, entity fields, templates |
| `prof_` | profiles: parsing, validation, variable expansion, and the profile's catalogs, storages and lineage applied to the config |
| `div_` | configs that the 0.7 parser and its JSON Schema judged differently (S1-S32 in #584); `_ctrl` is the counterpart that differs only by the fix |
| `d1_` | one case per feature that 0.8 dropped; some are back and pass |
| `example_` | every config under `example/`, plus its profiles |
| `manifest_` | valid configs whose `expected/manifest.json` is compared too |
| `refused_` | a key that Floe used to accept and ignore |

Controls (`*_ok`, `*_ctrl`) are valid configs that sit on the passing side of a rule.

## Not covered by this suite

- The error kind (the CLI prints only the message).
- Inputs the runner cannot express: a missing or unreadable `-c` file, a missing `--profile` file, a non-UTF-8
  file, `floe validate --profile` without `-c`, `--entities`, remote (`s3://`) config URIs.
- `floe validate`'s success summary and its `warn:` lines on stderr.
