"""`schemas/*.schema.yaml`, which editors use, agree with what Floe accepts."""

import dataclasses
import json
import shutil
import subprocess
import sys
from itertools import zip_longest
from pathlib import Path
from typing import Any, TypeAlias

import pytest
import yaml
from jsonschema import Draft202012Validator

import floe
from floe import pii
from floe.config import project, storage, types
from floe.config.parse import parse_config
from floe.config.yaml import load_single_doc
from floe.errors import FloeError

ROOT = Path(__file__).parents[3]
# Any: the stubs type an instance as JSON, and a parsed YAML document is an `object`
SCHEMAS: dict[str, Any] = {
    name: Draft202012Validator(yaml.safe_load((ROOT / f"schemas/{name}.schema.yaml").read_text()))
    for name in ("project", "sources", "domains", "entity", "profile")
}
CONFIGS = [path for top in ("conformance", "example") for path in sorted((ROOT / top).rglob("config*.yml"))]

Node: TypeAlias = "dict[Any, Node] | list[Node] | str | float | None"

# Configs Floe accepts, as the documents of a project. A case below changes one of them.
ORDERS = """
config:
  version: "1.8"
  entities:
    - name: orders
      source: {format: csv, path: in}
      sink: {write_mode: append, accepted: {format: parquet, path: out}}
      policy: {severity: warn}
      schema:
        primary_key: [id]
        columns: [{name: id, type: string}]
"""
INCLUDES = """
config:
  version: "1.8"
  include: {sources: sources.yml, domains: [domains.yml]}
sources:
  sources: [{name: crm, format: csv, path: "in/{{resource}}"}]
domains:
  name: sales
  entities: entity.yml
  defaults:
    sink: {accepted: {format: parquet, path: out}}
    policy: {severity: warn}
entity:
  name: orders
  source: {ref: crm, resource: orders}
  schema: {columns: [{name: id, type: string}]}
"""
CATALOG = """
  catalogs: {definitions: [{name: lake, type: rest, uri: "https://catalog.example", warehouse: w}]},
  storages: {default: lake, definitions: [{name: lake, type: s3, bucket: lake, region: eu-west-1}]}
"""
ICEBERG = "accepted: {format: iceberg, iceberg: {catalog: lake}}"
PARTITIONING = "pattern: 'year={yyyy}/{MM}/{dd}/{HH}/{batch}', date_column: day, batch_column: batch"
PROFILE = "apiVersion: floe/v1, kind: EnvironmentProfile, metadata: {name: dev}"
KUBERNETES = "type: kubernetes_job, image: i, namespace: n"
DATABRICKS = """
  type: databricks_job, workspace_url: u, existing_cluster_id: c, config_uri: f, python_file_uri: p,
  auth: {service_principal_oauth_ref: r}
"""
BASES = {
    "csv": (ORDERS, ""),
    "json": (ORDERS, "config: {entities: [{source: {format: json}}]}"),
    "xlsx": (ORDERS, "config: {entities: [{source: {format: xlsx}}]}"),
    "xml": (ORDERS, "config: {entities: [{source: {format: xml, options: {row_tag: order}}}]}"),
    "delta": (ORDERS, "config: {entities: [{sink: {accepted: {format: delta}}}]}"),
    "iceberg": (ORDERS, f"config: {{{CATALOG}, entities: [{{sink: {{{ICEBERG}}}}}]}}"),
    "scd1": (ORDERS, f"config: {{{CATALOG}, entities: [{{sink: {{write_mode: merge_scd1, {ICEBERG}}}}}]}}"),
    "scd2": (ORDERS, f"config: {{{CATALOG}, entities: [{{sink: {{write_mode: merge_scd2, {ICEBERG}}}}}]}}"),
    "partitioned": (ORDERS, f"config: {{entities: [{{source: {{partitioning: {{{PARTITIONING}}}}}}}]}}"),
    "pii": (
        ORDERS,
        "config: {entities: [{schema: {primary_key: null}, pii: {columns: [{name: id, strategy: hash}]}}]}",
    ),
    "lineage": (ORDERS, "config: {lineage: {url: 'https://lineage.example', namespace: floe}}"),
    "includes": (INCLUDES, ""),
    "profile": (ORDERS, f"profile: {{{PROFILE}}}"),
    "local": (ORDERS, f"profile: {{{PROFILE}, execution: {{runner: {{type: local}}}}}}"),
    "kubernetes": (ORDERS, f"profile: {{{PROFILE}, execution: {{runner: {{{KUBERNETES}}}}}}}"),
    "databricks": (ORDERS, f"profile: {{{PROFILE}, execution: {{runner: {{{DATABRICKS}}}}}}}"),
}


def accepted(path: Path, profile: Path | None = None) -> bool:
    try:
        floe.validate(str(path), profile_path=str(profile) if profile else None)
    except FloeError:
        return False
    return True


def documents(config: Path) -> list[tuple[str, Path]]:
    """The accepted config and the files it includes, each with the schema for it."""
    found = [("project", config)] if accepted(config) else []
    for path in parse_config(config).config_files[1:] if found else []:
        doc: Any = load_single_doc(path)
        found.append(("sources" if "sources" in doc else "entity" if "schema" in doc else "domains", path))
    profile = config.with_name("profile.yml")
    if profile.exists() and accepted(config, profile):
        found.append(("profile", profile))
    return found


def test_the_schema_accepts_what_floe_accepts() -> None:
    checked = [document for config in CONFIGS for document in documents(config)]

    refused = [
        f"{path.relative_to(ROOT)}: {error.json_path} {error.message[:200]}"
        for schema, path in checked
        for error in SCHEMAS[schema].iter_errors(load_single_doc(path))
    ]

    assert not refused
    assert {schema for schema, _ in checked} == set(SCHEMAS)


def changed(base: Node, change: Node) -> Node:
    """`base` with the values of `change`: mappings merge, lists of mappings merge item by item, the rest is replaced.

    A key with the value `<missing>` is left out.
    """
    if isinstance(change, dict):
        old = base if isinstance(base, dict) else {}
        merged = old | {key: changed(old.get(key), value) for key, value in change.items()}
        return {key: value for key, value in merged.items() if value != "<missing>"}
    if isinstance(base, list) and isinstance(change, list) and any(isinstance(item, dict) for item in change):
        return [before if after is None else changed(before, after) for before, after in zip_longest(base, change)]
    return change


def agree(directory: Path, base: str, change: str, included: bool = False) -> tuple[bool, bool]:
    """Whether Floe, and whether the schemas, accept the documents of `base` with `change`.

    With `included`, the entity of the config is in a file of its own.
    """
    documents: Any = {}
    for text in (*BASES[base], change):
        documents = changed(documents, yaml.safe_load(text) or {})
    if included:
        [documents["entity"]] = documents["config"].pop("entities")
        documents["config"]["include"] = {"domains": ["domains.yml"]}
        documents["domains"] = {"name": "sales", "entities": "entity.yml"}
    for name, document in documents.items():
        (directory / f"{name}.yml").write_text(yaml.safe_dump(document))
    profile = directory / "profile.yml" if "profile" in documents else None
    valid = all(SCHEMAS["project" if name == "config" else name].is_valid(doc) for name, doc in documents.items())
    return accepted(directory / "config.yml", profile), valid


def cases(changes: dict[str, list[str]]) -> list[tuple[str, str, bool]]:
    """Each change of the entity is a case for an inline and for an included entity."""
    return [
        (base, change, included)
        for base in changes
        for change in changes[base]
        for included in ((False, True) if change.startswith(ENTITY) else (False,))
    ]


ENTITY = "config: {entities: [{"
TOO_LONG = json.dumps([{"name": f"c{i}", "type": "string"} for i in range(1025)])


def entity(*changes: str) -> list[str]:
    return [f"{ENTITY}{change}}}]}}" for change in changes]


def runner(*changes: str) -> list[str]:
    return [f"profile: {{execution: {{runner: {{{change}}}}}}}" for change in changes]


# Changes to a base config after which Floe and the schemas both refuse it.
REFUSED: dict[str, list[str]] = {
    "csv": [
        *(f"config: {{version: {v}}}" for v in ("null", "'1'", "'0.0'", "abc", "'0.3.1'", "'-1.0'", '"1.8\\n"')),
        "config: {version: <missing>}",
        "config: {entities: null}",
        "config: {entities: <missing>}",
        "config: {entities: [], include: {domains: []}}",
        "config: {include: {sources: ' '}}",
        "config: {include: {domains: [' ']}}",
        "config: {sources: [{name: crm, format: csv}], include: {sources: sources.yml}}",
        "config: {domains: [{name: a/b}]}",
        "config: {version: '0.1', domains: [{name: sales}]}",
        "config: {version: '0.1', entities: [{schema: {schema_evolution: {mode: strict}}}]}",
        "config: {version: '0.1', entities: [{source: {ref: crm}}]}",
        "config: {env: {vars: {1: value}}}",
        "config: {storages: {definitions: [{name: local, type: local}]}}",
        "config: {storages: {default: null, definitions: [{name: local, type: local}]}}",
        "config: {storages: {default: a, definitions: [{name: a, type: s3, region: r}]}}",
        "config: {storages: {default: a, definitions: [{name: a, type: s3, region: r, bucket: null}]}}",
        "config: {catalogs: {definitions: []}}",
        # an included entity can take these from its domain
        *(f"config: {{version: '1.8', entities: [{{{key}: <missing>}}]}}" for key in ("source", "sink", "policy")),
        "config: {version: '1.8', entities: [{domain: null, policy: <missing>}]}",
        "config: {domains: [{name: sales}], entities: [{domain: sales, name: <missing>}]}",
        "config: {domains: [{name: sales}], entities: [{domain: sales, state: {path: ' '}}]}",
        *entity(
            *("name: <missing>", "schema: <missing>", "source: null", "sink: null", "policy: null", "schema: null"),
            *(f"{key}: {json.dumps(v)}" for key in ("name", "domain") for v in ("", "a/b", "a.b", "a\\b")),
            "state: {path: ' '}",
            "incremental_mode: files",
            "incremental_mode: file, sink: {archive: {path: archive}}",
            "source: {format: fixed}",
            "source: {storage: local, filesystem: local}",
            *(f"source: {{options: {{separator: {json.dumps(v)}}}}}" for v in ("", "||", "é", ",\n")),
            *(f"source: {{options: {{encoding: {json.dumps(v)}}}}}" for v in ("latin1", "utf8\n")),
            *(f"source: {{options: {{header_row: {v}}}}}" for v in ("-1", "1.5", "9223372036854775808")),
            *(f"source: {{options: {{data_row: {v}}}}}" for v in ("-1", "1.5", "9223372036854775808")),
            "sink: {accepted: {path: null}}",
            "sink: {rejected: {format: json, path: out}}",
            "sink: {archive: {filesystem: local}}",
            "sink: {accepted: {format: duckdb}}",
            "sink: {write_mode: merge_scd1}",
            "sink: {accepted: {partition_by: [id]}}",
            "sink: {accepted: {delta: {}}}",
            "sink: {accepted: {iceberg: {}}}",
            "sink: {accepted: {merge: {}}}",
            "sink: {accepted: {options: {compression: brotli}}}",
            "sink: {accepted: {options: {row_group_size: 0}}}",
            "sink: {accepted: {options: {max_size_per_file: 0}}}",
            *(
                f"schema: {{columns: [{{type: {v}}}]}}"
                for v in ("time", "decimal", "'decimal(39,2)'", "+int64", "int128")
            ),
            "schema: {normalize_columns: {enabled: true, strategy: snake case}}",
            "schema: {schema_evolution: {mode: add_columns}}",
            "schema: {schema_evolution: {mode: unknown}}",
            "schema: {schema_evolution: {on_incompatible: reject}}",
            "schema: {primary_key: [' ']}",
            "schema: {primary_key: [id, id]}",
            "schema: {unique_keys: [[' ']]}",
            "schema: {unique_keys: [[id, id]]}",
            "schema: {checks: [{left: id, op: not_null}]}",
            "schema: {checks: [{name: End Date, left: id, op: not_null}]}",
            "schema: {checks: [{name: unique, left: id, op: not_null}]}",
            "schema: {checks: [{name: x, left: id, op: '>='}]}",
            "schema: {checks: [{name: x, left: id, op: ge}]}",
            "schema: {checks: [{name: x, left: id, op: ge, right: id, value: a}]}",
            "schema: {checks: [{name: x, left: id, op: is_null, value: a}]}",
            "schema: {checks: [{name: x, left: id, op: eq, value: true}]}",
            "schema: {checks: [{name: x, left: id, op: not_null, severity: fail}]}",
            "schema: {checks: [{name: x, left: id, op: not_null, when: {left: id, op: not_null, name: y}}]}",
            "schema: {checks: [{name: x, left: id, op: not_null, when: {left: id, op: eq}}]}",
        ),
    ],
    "json": entity(
        "source: {options: {json_mode: object}}",
        "schema: {columns: [{name: ''}]}",
        "schema: {columns: [{name: '', source: null}]}",
        "schema: {columns: [{source: ' '}]}",
        f"schema: {{columns: {TOO_LONG}}}",
    ),
    "xlsx": entity(
        "source: {options: {sheet: ' '}}",
        "source: {options: {header_row: 0}}",
        "source: {options: {data_row: 0}}",
        "source: {options: {data_row: 1}}",
    ),
    "xml": [
        "config: {version: '1.8', entities: [{source: {options: <missing>}}]}",
        *entity(
            "source: {options: {row_tag: null}}",
            "source: {options: {row_tag: ' '}}",
            "source: {options: {namespace: ' '}}",
            "source: {options: {value_tag: ' '}}",
            "schema: {columns: [{name: ''}]}",
            "schema: {columns: [{name: '', source: null}]}",
            "schema: {columns: [{source: ''}]}",
        ),
    ],
    "partitioned": entity(
        "source: {partitioning: {pattern: '{yyyy}/{MM}/{dd}'}}",
        "source: {partitioning: {pattern: '{yyyy}/{MM}/{batch}'}}",
        "source: {partitioning: {pattern: '{yyyy}/{MM}/{dd}/{mm}/{batch}'}}",
        "source: {partitioning: {pattern: '{yyyy}/{MM}/{dd}/{batch}/{batch}'}}",
        "source: {partitioning: {pattern: '{yyyy}/{MM}/{dd}/{batch'}}",
        "source: {partitioning: {date_column: ' '}}",
        "source: {partitioning: {batch_column: ''}}",
        "source: {partitioning: {other: x}}",
        "source: {partitioning: {lookback_days: -1}}",
        "source: {partitioning: {lookback_days: '1'}}",
    ),
    "delta": entity(
        "sink: {write_mode: merge_scd1}",
        "sink: {accepted: {iceberg: {}}}",
        "sink: {accepted: {partition_by: [' ']}}",
        "sink: {accepted: {partition_by: [id, id]}}",
        "sink: {accepted: {partition_spec: [{column: id, transform: identity}]}}",
        "sink: {accepted: {options: {row_group_size: -1}}}",
        "sink: {accepted: {options: {max_size_per_file: -1}}}",
        "schema: {primary_key: null}, pii: {columns: [{name: id, strategy: drop}]}",
    ),
    "iceberg": [
        "config: {version: '1.8', entities: [{sink: {write_mode: <missing>, accepted: {merge: {}}}}]}",
        *entity(
            "sink: {accepted: {delta: {}}}",
            "sink: {accepted: {merge: {}}}",
            "sink: {write_mode: null, accepted: {merge: {}}}",
            "sink: {accepted: {partition_spec: [{column: ' ', transform: year}]}}",
            "sink: {accepted: {partition_spec: [{column: id, transform: 'bucket[16]'}]}}",
            "sink: {accepted: {partition_spec: [{column: id, transform: bucket}]}}",
            "sink: {accepted: {partition_spec: [{column: id, transform: bucket, num_buckets: 0}]}}",
            "sink: {accepted: {partition_spec: [{column: id, transform: bucket, num_buckets: 1.5}]}}",
            "sink: {accepted: {partition_spec: [{column: id, transform: bucket, num_buckets: '16'}]}}",
            "sink: {accepted: {partition_spec: [{column: id, transform: day, num_buckets: 16}]}}",
            "sink: {accepted: {partition_spec: [{column: id, num_buckets: 16}]}}",
            "sink: {accepted: {partition_spec: [{column: id}, {column: id}]}}",
            "schema: {primary_key: null}, pii: {columns: [{name: id, strategy: drop}]}",
        ),
    ],
    "scd1": entity(
        "schema: {primary_key: null}",
        "sink: {accepted: {merge: {scd2: {}}}}",
        "sink: {accepted: {merge: {ignore_columns: [' ']}}}",
        "sink: {accepted: {merge: {ignore_columns: [id, id]}}}",
    ),
    "scd2": entity(
        "sink: {accepted: {merge: {compare_columns: [' ']}}}",
        "sink: {accepted: {merge: {compare_columns: [id, id]}}}",
        "sink: {accepted: {merge: {scd2: {current_flag_column: ' '}}}}",
        "sink: {accepted: {merge: {scd2: {valid_from_column: ' '}}}}",
        "sink: {accepted: {merge: {scd2: {valid_to_column: ' '}}}}",
    ),
    "pii": entity(
        "policy: {severity: abort}, sink: {rejected: {format: csv, path: rejected}}",
        "schema: {mismatch: {missing_columns: reject_file}}",
        "schema: {mismatch: {extra_columns: reject_file}}",
        "pii: {columns: [{strategy: mask}]}",
        "pii: {columns: [{strategy: mask, mask_pattern: null}]}",
        "pii: {columns: [{strategy: mask, mask_pattern: '****'}]}",
        "pii: {columns: [{strategy: mask, mask_pattern: '{first0}'}]}",
        "pii: {columns: [{strategy: mask, mask_pattern: '{last-1}'}]}",
        "pii: {columns: [{strategy: mask, mask_pattern: '{firstx}{first3}'}]}",
        "pii: {columns: [{strategy: mask, mask_pattern: '{last18446744073709551616}'}]}",
    ),
    "lineage": [
        "config: {lineage: {url: null}}",
        "config: {lineage: {namespace: null}}",
        "config: {lineage: {max_failures: 0}}",
        "config: {lineage: {max_failures: 1.5}}",
        "config: {lineage: {timeout_secs: 1.5}}",
    ],
    "includes": [
        "config: {include: {domains: <missing>}}",
        "sources: {sources: [{name: <missing>}]}",
        "sources: {sources: [{options: {separator: '||'}}]}",
        "sources: {sources: [{options: {separator: é}}]}",
        "sources: {sources: [{options: {encoding: latin1}}]}",
        "sources: {sources: [{format: json, options: {json_mode: object}}]}",
        "sources: {sources: [{format: xlsx, options: {sheet: ' '}}]}",
        "sources: {sources: [{format: xlsx, options: {header_row: 0}}]}",
        "sources: {sources: [{format: xlsx, options: {data_row: 1}}]}",
        "sources: {sources: [{format: xml, options: {row_tag: null}}]}",
        "sources: {sources: [{format: xml, options: {row_tag: ' '}}]}",
        "sources: {name: crm}",
        "domains: {name: <missing>}",
        "domains: {name: a.b}",
        "domains: {entities: [entity.yml]}",
        "domains: {defaults: {schema: {primary_key: [id]}}}",
        "domains: {defaults: {source: {resource: orders}}}",
        (
            "{domains: {defaults: {source: {format: xlsx, path: in, options: {data_row: 1}}}}, "
            "entity: {source: <missing>}}"
        ),
        "domains: {defaults: {schema: {unique_keys: [[id, id]]}}}",
        "domains: {defaults: {sink: {accepted: {partition_by: [id]}}}}",
        "entity: {name: <missing>}",
        "entity: {name: a.b}",
        "entity: {schema: <missing>}",
        "entity: {sink: {write_mode: merge_scd1}}",
    ],
    "profile": [
        "profile: {apiVersion: floe/v2}",
        "profile: {kind: Profile}",
        "profile: {metadata: {name: ' '}}",
        "profile: {catalogs: {definitions: [{name: ' ', type: rest, uri: u}]}}",
        "profile: {variables: {A: '${X'}}",
        "profile: {variables: {A: '${}'}}",
        "profile: {variables: {A: 'a ${ } b'}}",
        "profile: {variables: {A: '${B}/${X'}}",
        "profile: {report: {prefix: p}}",
        "profile: {report: {storage: ops, path: p}}",
    ],
    "local": [
        "profile: {execution: {orchestration: {max_concurrent_entities: 9223372036854775808}}}",
        *runner(
            "priority_class_name: p",
            "env_parameters: {A: 1}",
            "job_name: 1",
            "command: 1",
            "command: [floe, 1]",
            "timeout_seconds: -1",
            "timeout_seconds: 9223372036854775808",
            "ttl_seconds_after_finished: 9223372036854775808",
            "poll_interval_seconds: 9223372036854775808",
            "resources: {memory_mb: -1}",
            "resources: {memory_mb: 9223372036854775808}",
        ),
    ],
    "kubernetes": runner(
        "image: <missing>", "image: null", "image: ' '", "namespace: null", "namespace: ' '", "nodeSelectr: {pool: x}"
    ),
    "databricks": runner(
        "workspace_url: <missing>",
        "workspace_url: ' '",
        "existing_cluster_id: ' '",
        "config_uri: ' '",
        "python_file_uri: ' '",
        "auth: null",
        "auth: {service_principal_oauth_ref: ' '}",
        "priority_class_name: p",
    ),
}

# Changes that no golden config or example makes, after which Floe and the schemas both still accept it.
ACCEPTED: dict[str, list[str]] = {
    "csv": [
        "config: {version: '01.08'}",
        (
            "config: {domains: [{name: sales, defaults: {policy: {severity: warn}}}], "
            "entities: [{domain: sales, policy: <missing>}]}"
        ),
        "config: {version: '+1.+0'}",
        "config: {version: '0.2', entities: [{name: legacy/orders}]}",
        "config: {version: '0.2', entities: [{source: {resource: orders}}]}",
        "config: {metadata: {project: null, tags: null}, report: {path: null, formatter: null, storage: null}}",
        "config: {storages: {default: a, definitions: [{name: a, type: local, bucket: null}]}}",
        "config: {catalogs: {definitions: [{name: '', type: rest, uri: 'https://catalog.example'}]}}",
        *entity(
            "domain: null, incremental_mode: null, state: {path: null}",
            "incremental_mode: ' FILE '",
            "incremental_mode: archive, sink: {archive: {path: null}}",
            "metadata: {owner: team, cost_center: finops, custom: {a: 1}}",
            "source: {storage: null, filesystem: local}",
            "source: {resource: orders}",
            "source: {options: {encoding: LOSSY_UTF_8, json_mode: ignored, sheet: ' ', header_row: 0, data_row: 0}}",
            "source: {options: {header: null, separator: null, encoding: null, json_mode: null, header_row: null}}",
            "sink: {write_mode: ' OVERWRITE ', accepted: {partition_by: null, options: {compression: null}}}",
            "schema: {unique_keys: [[id], [id]]}",
            "schema: {columns: [{type: INT_64}, {name: b, type: Date-Time}, {name: c, type: _B_O_O_L-}]}",
            "schema: {normalize_columns: {enabled: true, strategy: -SNAKE-CASE_}}",
            "schema: {mismatch: {missing_columns: null, extra_columns: null}, unique_keys: null}",
            "schema: {checks: [{name: x, left: id, op: eq, value: a, right: null, when: {left: id, op: not_null}}]}",
        ),
    ],
    "partitioned": entity("source: {partitioning: {pattern: '{yyyy}{MM}{dd}', batch_column: null, lookback_days: 0}}"),
    "delta": entity("sink: {accepted: {options: {compression: brotli, row_group_size: 0, max_size_per_file: 0}}}"),
    "iceberg": entity(
        "schema: {schema_evolution: {mode: ' ADD_COLUMNS ', on_incompatible: ' FAIL '}}",
        "sink: {accepted: {partition_spec: [{column: id, transform: ' Bucket ', num_buckets: 16}]}}",
    ),
    "scd2": entity(
        "sink: {accepted: {merge: {ignore_columns: null, compare_columns: null, scd2: {current_flag_column: null}}}}",
    ),
    "pii": entity(
        "pii: {columns: [{strategy: ' DROP '}]}",
        "pii: {columns: [{strategy: mask, mask_pattern: '{firstx}{last18446744073709551615}'}]}",
    ),
    "lineage": ["config: {lineage: {endpoint: null, api_key: null, timeout_secs: null, max_failures: null}}"],
    "includes": [
        "{domains: {defaults: {pii: {columns: [{name: id, strategy: hash}]}}}, entity: {source: {format: csv}}}",
        "domains: {defaults: {source: {ref: crm}}}",
        "config: {entities: []}",
        "sources: {sources: [{options: {json_mode: ignored, sheet: ' ', header_row: 0, data_row: 0}}]}",
        "sources: {sources: [{format: json, options: {separator: '||', encoding: ignored}}]}",
        (
            f"{{config: {{{CATALOG}}}, domains: {{defaults: {{sink: {{{ICEBERG}}}}}}}, "
            "entity: {sink: {write_mode: merge_scd1}, schema: {primary_key: [id]}}}"
        ),
        (
            f"{{config: {{{CATALOG}}}, domains: {{defaults: {{sink: {{{ICEBERG}}}}}}}, "
            "entity: {sink: {write_mode: merge_scd1, accepted: {path: other}}, schema: {primary_key: [id]}}}"
        ),
    ],
    "profile": [
        "profile: {variables: {B: x, A: '${B}/y', C: '$${B} $ {'}}",
        "profile: {storages: {default: a, definitions: [{name: a, type: local}]}, report: {storage: a}}",
        "profile: {catalogs: {default: null, definitions: [{name: r, type: rest, uri: u, warehouse: null, scope: null}]}}",
        "profile: {lineage: {url: 'https://lineage.example', namespace: floe}}",
    ],
    "local": runner(
        "image: '', namespace: '', labels: {team: x}, env_parameters: {A: b}",
        "timeout_seconds: 0, poll_interval_seconds: 0, resources: {memory_mb: 0}",
        "secrets: [{name: '', secret_name: '', key: ''}]",
    ),
    "kubernetes": runner("command: [job, '--']"),
    "databricks": runner("job_name: daily, labels: {team: x}"),
}


@pytest.mark.parametrize("base", BASES)
def test_floe_and_the_schema_accept_the_base_configs(tmp_path: Path, base: str) -> None:
    assert agree(tmp_path, base, "") == (True, True)


@pytest.mark.parametrize(("base", "change", "included"), cases(REFUSED))
def test_the_schema_refuses_what_floe_refuses(tmp_path: Path, base: str, change: str, included: bool) -> None:
    assert agree(tmp_path, base, change, included) == (False, False)


@pytest.mark.parametrize(("base", "change", "included"), cases(ACCEPTED))
def test_floe_and_the_schema_accept_unusual_configs(tmp_path: Path, base: str, change: str, included: bool) -> None:
    assert agree(tmp_path, base, change, included) == (True, True)


# The definition that lists the fields of each config model; the root of the project schema lists those of `RootConfig`.
MODELS: dict[type, str] = {
    project.RootConfig: "",
    project.ProjectMetadata: "project_metadata",
    project.LineageConfig: "lineage",
    project.EnvConfig: "env",
    project.DomainConfig: "domain",
    project.ReportConfig: "report",
    storage.StoragesConfig: "storages",
    storage.StorageDefinition: "storage_definition",
    storage.CatalogsConfig: "catalogs",
    storage.CatalogDefinition: "catalog_definition",
    pii.PiiColumn: "pii_column",
    types.EntityConfig: "entity_base",
    types.PiiConfig: "pii",
    types.EntityMetadata: "entity_metadata",
    types.EntityStateConfig: "entity_state",
    types.IncrementalConfig: "entity_incremental",
    types.SourceConfig: "source_fragment",
    types.SourceOptions: "source_options",
    types.SourcePartitioning: "source_partitioning",
    types.SinkConfig: "sink",
    types.SinkTarget: "sink_accepted_fragment",
    types.SinkOptions: "sink_accepted_fragment/properties/options",
    types.MergeOptions: "merge",
    types.MergeScd2Options: "merge_scd2",
    types.IcebergPartitionField: "partition_field",
    types.IcebergSinkOptions: "iceberg",
    types.DeltaSinkOptions: "delta",
    types.ArchiveTarget: "archive_target",
    types.PolicyConfig: "policy_fragment",
    types.SchemaConfig: "schema",
    types.NormalizeColumnsConfig: "normalize_columns",
    types.SchemaEvolutionConfig: "schema_evolution",
    types.SchemaMismatchConfig: "schema_mismatch",
    types.ColumnConfig: "column",
    types.PredicateCheck: "predicate_check",
    types.PredicateCondition: "predicate_condition",
}
# Fields Floe fills in itself, so a config cannot set them.
INTERNAL: dict[type, set[str]] = {
    project.RootConfig: {"config_files", "entity_workers", "local"},
    project.DomainConfig: {"resolved_incoming_dir"},
    types.EntityConfig: {"id"},
    types.SourceConfig: {"exclude", "source_ref"},
    types.SinkTarget: {"write_mode", "duckdb"},  # Floe refuses every `duckdb` block
    types.EntityStateConfig: {"storage"},
    types.ColumnConfig: {"column_type"},
}
# Keys the parser reads that are no field of the model.
WIRE: dict[type, set[str]] = {
    project.RootConfig: {"sources", "include", "filesystems"},
    types.SourceConfig: {"filesystem", "ref"},
    types.SinkTarget: {"filesystem"},
    types.ColumnConfig: {"type"},
    # `type` picks the catalog kind before the model; `allow_takeover` is accepted and ignored (D42).
    storage.CatalogDefinition: {"type", "allow_takeover"},
}


@pytest.mark.parametrize("model", MODELS, ids=lambda model: model.__name__)
def test_the_schema_has_every_config_field(model: type[Any]) -> None:
    block = SCHEMAS["project"].schema
    for key in MODELS[model].split("/") if MODELS[model] else []:
        block = block[key] if key in block else block["$defs"][key]
    if dataclasses.is_dataclass(model):
        fields = {f.name for f in dataclasses.fields(model)}
    else:
        fields = {f.alias or name for name, f in model.model_fields.items()}
    assert fields - INTERNAL.get(model, set()) | WIRE.get(model, set()) == set(block["properties"])


@pytest.mark.parametrize("name", SCHEMAS)
def test_a_schema_is_valid(name: str) -> None:
    Draft202012Validator.check_schema(SCHEMAS[name].schema)


def sync(root: Path, *args: str) -> tuple[int, str]:
    script = [sys.executable, str(root / "scripts/sync_schemas.py"), *args]
    result = subprocess.run(script, check=False, capture_output=True, text=True)
    return result.returncode, result.stdout + result.stderr


def test_every_copy_of_a_definition_is_the_same() -> None:
    """The cases above check a rule on one document; the other schemas hold copies of it."""
    assert sync(ROOT, "--check") == (0, "")


def test_the_sync_script_updates_a_copy(tmp_path: Path) -> None:
    for folder in ("schemas", "scripts"):
        shutil.copytree(ROOT / folder, tmp_path / folder)
    project, entity = (tmp_path / f"schemas/{name}.schema.yaml" for name in ("project", "entity"))
    before = entity.read_text()
    entity.write_text(before.replace("    minItems: 1\n", "    minItems: 2\n"))
    assert entity.read_text() != before
    stale = "entity.schema.yaml differs from project.schema.yaml: run scripts/sync_schemas.py\n"
    assert sync(tmp_path, "--check") == (1, stale)
    assert sync(tmp_path) == (0, "updated entity.schema.yaml\n")
    assert entity.read_text() == before

    # a shared definition that now uses a new one
    old = "  entity_state:\n    type: object\n"
    assert old in before
    project.write_text(
        project.read_text().replace(old, f"{old}    $ref: '#/$defs/new'\n") + "  new:\n    minProperties: 1\n"
    )
    assert sync(tmp_path)[0] == 0
    assert entity.read_text().endswith("  new:\n    minProperties: 1\n")
    assert sync(tmp_path, "--check") == (0, "")


@pytest.mark.parametrize(
    ("name", "old", "new"),
    [
        ("project", "  entity_state:\n    type: object\n", "  entity_state:\n    type: object\n  # a comment\n"),
        ("project", "\\s*$\n", "\\s*$"),  # no newline at the end of the file
        ("entity", "\n$defs:\n", "\n$defs:  # a comment\n"),
        ("profile", "\n  catalogs:\n    type: object\n", "\n  renamed:\n    type: object\n"),
    ],
)
def test_the_sync_script_loses_no_rule(tmp_path: Path, name: str, old: str, new: str) -> None:
    for folder in ("schemas", "scripts"):
        shutil.copytree(ROOT / folder, tmp_path / folder)
    entity = tmp_path / "schemas/entity.schema.yaml"
    entity.write_text(entity.read_text().replace("    minItems: 1\n", "    minItems: 2\n"))
    edited = tmp_path / f"schemas/{name}.schema.yaml"
    head, found, tail = edited.read_text().rpartition(old)
    assert found
    edited.write_text(head + new + tail)

    assert sync(tmp_path)[0] == 0

    for path in (tmp_path / "schemas").glob("*.schema.yaml"):
        synced = yaml.safe_load(path.read_text())
        synced["$defs"].pop("renamed", None)
        assert synced == yaml.safe_load((ROOT / "schemas" / path.name).read_text())
