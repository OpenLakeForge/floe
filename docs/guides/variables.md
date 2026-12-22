# Variable resolution

Floe supports a three-source variable system that lets you inject
environment-specific values into config files without editing the config
itself.

---

## Sources and precedence

Variables are collected from three sources and merged before any
placeholder substitution occurs.  When the same key appears in more than
one source the **highest-precedence** value wins:

```
config variables  >  env file variables  >  profile variables
    (highest)                                   (lowest)
```

| Source | Where defined | Precedence |
|--------|---------------|-----------|
| **Config variables** | `env.vars:` block in the main Floe YAML config | Highest |
| **Env file variables** | YAML map loaded from `env.file:` in the main Floe YAML config | Mid |
| **Profile variables** | `variables:` block in the environment profile | Lowest |

---

## Placeholder syntax

### In variable *values* — `${VAR}`

Variable values may themselves reference other variables using the
`${VAR}` syntax:

```yaml
# profiles/prod.yml
variables:
  BASE_PATH: /data/prod
  INCOMING:  ${BASE_PATH}/incoming   # expands to /data/prod/incoming
  OUTPUT:    ${BASE_PATH}/output     # expands to /data/prod/output
```

References are resolved recursively — a value may reference a variable
whose value also contains `${…}` placeholders — up to the built-in depth
limit (32 levels).

### In config fields — `{{VAR}}`

Once all variables are fully resolved, Floe substitutes them into the
main config using the `{{VAR}}` (double-brace) syntax:

```yaml
# config.yml
entities:
  - name: customers
    source:
      format: csv
      path: "{{INCOMING}}/customers.csv"
    sink:
      accepted:
        format: parquet
        path: "{{OUTPUT}}/customers.parquet"
```

### Fields that accept `{{VAR}}`

Only these config fields are filled, once, in a single pass:

| Field | Extra placeholders |
|-------|--------------------|
| `source.path` | `{{entity.name}}`, `{{domain.name}}`, `{{domain.incoming_dir}}`; `{{resource}}` for a `source.ref` or `source.resource` |
| `sink.accepted.path`, `sink.rejected.path`, `sink.archive.path` | `{{entity.name}}`, `{{domain.name}}`, `{{domain.incoming_dir}}` |
| `report.path` | |
| `domains[].incoming_dir` | |
| `lineage.url`, `lineage.endpoint`, `lineage.api_key`, `lineage.dataset_namespace` | |
| `storages.definitions[].bucket`, `region`, `account`, `container`, `prefix`, `endpoint` | |

Every other field is used as written. That includes catalog definitions, `sink.*.iceberg`
(`catalog`, `namespace`, `table`, `location`), `sink.accepted.delta` (`catalog`, `schema`, `table`),
`state.path`, the values of `env.vars` and `env.file`, and every field of a profile (its `storages`,
`catalogs`, `report.prefix` and `state.prefix`). A `{{VAR}}` left in any of them, or brought in
through a variable's value, fails `floe validate` and `floe run` with `config_invalid_value`
(#1668), for example:

```
entity.name=orders sink.accepted.iceberg.table has unfilled placeholder {{DEV}} ({{VAR}} is filled only in the fields listed in docs/guides/variables.md)
```

Without the check, every profile would write to the one table literally named `orders_{{DEV}}`.
Single-brace tokens are not placeholders: partition patterns keep `{yyyy}`, `{MM}`, `{dd}`, `{HH}` and
`{batch}`, and a Glue `database` keeps `{domain}`. An entity's data values (`source.options` such as `null_values`, `schema`, `pii` and `metadata`) and a profile's
`lineage` block are not checked; a profile `lineage.api_key` that is still `{{VAR}}` counts as absent
(see [Lineage](lineage.md)). To vary a catalog or table per environment, define the catalog in each
profile ([profile catalogs](profiles.md#environment-catalog-overrides)).

---

## Resolution rules

1. **Expand** – for every profile variable value, substitute `${KEY}` with the
   fully-resolved value of `KEY`, recursively. `KEY` may be a profile variable
   or a config variable.
2. **Merge** – build a single map from all three sources, higher-priority
   sources overwriting lower ones. Values from `env.file` and `env.vars` are
   used as written: they expand neither `${KEY}` nor `{{KEY}}`, and a `${` in
   one fails `floe validate` and `floe run` with `config_invalid_value`, naming
   the variable (`env.vars.TARGET` or `env.file.TARGET`) (#1670).
3. **Fail-fast** – any placeholder that cannot be resolved or forms a cycle
   produces an immediate, actionable error before the run begins.

---

## Fail-fast errors

| Situation | Error (example) |
|-----------|-----------------|
| Reference to undefined variable | `variable "${MISSING}" is referenced but not defined` |
| Unclosed placeholder | `variable "PATH": unclosed placeholder in value '/data/${UNCLOSED'` |
| Empty placeholder | `variable "VAR": empty placeholder ${}` |
| Circular reference | `circular variable reference detected: A -> B -> A` |
| Depth limit exceeded | `variable expansion exceeded maximum depth (32)` |
| `${` in a config variable | `env.vars.TARGET contains '${': env.vars values are used as written; ${KEY} expands only in profile variables` |

---

## Examples

### Simple value override

```yaml
# profiles/dev.yml
variables:
  ENV:     dev
  CATALOG: dev_catalog

# profiles/prod.yml
variables:
  ENV:     prod
  CATALOG: prod_catalog
```

### Nested references

```yaml
variables:
  ROOT:     /mnt/data
  ENV:      prod
  BASE:     ${ROOT}/${ENV}       # → /mnt/data/prod
  INCOMING: ${BASE}/incoming     # → /mnt/data/prod/incoming
  OUTPUT:   ${BASE}/output       # → /mnt/data/prod/output
```

### Cross-source reference

A profile variable can reference a config variable. The reverse does not work: a config
variable's value is used as written, and a `${` in it is an error.

```yaml
# config.yml
env:
  vars:
    ROOT: /mnt/data

# profiles/prod.yml
variables:
  INCOMING: ${ROOT}/prod/incoming   # → /mnt/data/prod/incoming
```

---

See also: [Environment profiles](profiles.md) for the full profile schema.
