"""The template pass in `parse_config` (cases: `conformance/config/parse_template_*`)."""

from pathlib import Path

import pytest

import floe
from floe.config.parse import parse_config
from floe.config.vars import extract_config_env_vars, resolve_vars
from floe.errors import FloeConfigError

CONFIG = """version: "0.3"
env:
  file: env.yml
  vars: {B: inline}
domains:
  - {name: sales, incoming_dir: "{{ ROOT }}/sales"}
report: {path: "{{ROOT}}/report"}
lineage: {url: "{{ROOT}}", namespace: ns, api_key: "{{ B }}"}
storages:
  definitions: [{name: s, type: s3, bucket: "{{ B }}"}]
entities:
  - name: orders
    domain: sales
    source: {format: csv, path: "{{ domain.incoming_dir }}/{{ entity.name }}/{{ domain.name }}"}
    sink: {accepted: {format: parquet, path: "{{ ROOT }}/out"}, archive: {path: "{{ B }}"}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
"""


def test_template_pass_fills_every_site(tmp_path: Path) -> None:
    (tmp_path / "env.yml").write_text("ROOT: /data\nB: file\n")
    (tmp_path / "config.yml").write_text(CONFIG)
    config = parse_config(tmp_path / "config.yml")
    entity = config.entities[0]
    assert config.domains[0].resolved_incoming_dir == "/data/sales"
    assert config.report.path == "/data/report"
    assert config.lineage is not None
    assert config.lineage.url == "/data"
    assert config.lineage.api_key is not None
    assert config.lineage.api_key.get_secret_value() == "inline"
    assert config.storages is not None
    assert config.storages.definitions[0].bucket == "inline"
    assert entity.source.path == "/data/sales/orders/sales"
    assert entity.sink.accepted.path == "/data/out"
    assert entity.sink.archive is not None
    assert entity.sink.archive.path == "inline"


ENTITY = """entities:
  - name: orders
    source: {format: csv, path: ./in}
    sink: {accepted: {format: parquet, path: "{{TARGET}}"}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
"""


@pytest.mark.parametrize("source", ["env.vars", "env.file"])
def test_1670_a_config_variable_reference_fails_validate(
    tmp_path: Path, source: str
) -> None:
    """A `${BASE}` in a config variable is no longer written to `./${BASE}/accepted`."""
    values = 'BASE: out\nTARGET: "${BASE}/accepted"\n'
    if source == "env.file":
        (tmp_path / "env.yml").write_text(values)
        env = "env: {file: env.yml}\n"
    else:
        env = "env:\n  vars:\n" + "".join(f"    {line}\n" for line in values.splitlines())  # fmt: skip
    (tmp_path / "config.yml").write_text('version: "0.8"\n' + env + ENTITY)
    with pytest.raises(FloeConfigError) as e:
        floe.validate(str(tmp_path / "config.yml"))
    assert e.value.code == "config_invalid_value"
    assert str(e.value) == (
        f"{source}.TARGET contains '${{': {source} values are used as written; "
        "${KEY} expands only in profile variables"
    )


def test_1670_profile_variable_references_still_expand(tmp_path: Path) -> None:
    """Control: `${BASE}` in a profile variable expands; a plain `env.vars` value is used as written."""
    env = "env: {vars: {BASE: out}}\n"
    (tmp_path / "config.yml").write_text('version: "0.8"\n' + env + ENTITY)
    path = tmp_path / "config.yml"
    profile = resolve_vars({"TARGET": "${BASE}/accepted"}, {}, extract_config_env_vars(path))  # fmt: skip
    assert parse_config(path, profile).entities[0].sink.accepted.path == "out/accepted"
    floe.validate(str(path), profile_vars={"TARGET": "${BASE}/accepted"})
