# Floe YAML schemas

Select the schema for the document you are editing:

| Document | Schema |
|---|---|
| Full inline config or project root | `project.schema.yaml` |
| `sources.yml` containing named sources | `sources.schema.yaml` |
| One domain document, such as `_domain.yml` | `domains.schema.yaml` |
| One included sibling entity | `entity.schema.yaml` |
| Environment profile | `profile.schema.yaml` |

Each schema is self-contained: its `$ref` values point to its own `$defs`.
There is no shared config schema or version directory to copy alongside it.
A definition that several schemas need is copied into each. Edit it in `project.schema.yaml`,
then run `uv run python scripts/sync_schemas.py` to update the others; a test fails if a copy differs.

Config fields follow the models in `src/floe/config/` (`types.py`, `project.py`,
`storage.py`). The YAML parser supplies the wire names and authoring-only fields: `ref`, named
`sources`, domain `defaults`, includes, and the legacy `filesystem` alias.
Resolved fields such as entity IDs, config file lists and resolved incoming
paths are not YAML inputs. The regression suite checks the model field coverage.

The project schema supports a full config in one file and, from `version: "0.3"`, a project root with includes.
An inline entity can inherit from its declared domain. Included entity files
receive their domain from assembly and supply their own name and schema columns.
Domain defaults and named sources can be partial, because Floe merges them before
parsing complete entities. Domain source defaults may declare `ref` but not `resource`.

Schemas check local structure and expressible constraints on complete values.
Run `floe validate -c config.yml` to resolve includes and validate inherited
values, names, column references and storage/catalog relationships.

JSON Schema defines `integer` by numeric value, so a generic JSON Schema validator
may accept a YAML real scalar such as `1.0`. Floe's YAML parser accepts integer
scalars such as `1` for integer fields and rejects real scalars; `floe validate`
is the authoring check for a project's actual YAML files.

For the VS Code YAML extension, example schema associations are:

```json
{
  "yaml.schemas": {
    "./schemas/project.schema.yaml": ["/example/project/config.yml", "/example/standalone/config.yml"],
    "./schemas/sources.schema.yaml": ["/example/project/sources.yml"],
    "./schemas/domains.schema.yaml": ["/example/project/domains/*/_domain.yml"],
    "./schemas/entity.schema.yaml": ["/example/project/domains/*/accounts.yml"]
  }
}
```

Adapt the document paths to your project. Run
`uv run pytest tests/unit/config/test_editor_schemas.py` to check that the schemas have every
field of the config models, accept every config under `conformance/` and `example/` that Floe
accepts, and refuse the invalid configs listed in the test. CI runs it when a schema, the
config code or an example changes.
