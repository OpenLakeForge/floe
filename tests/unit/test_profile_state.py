"""#1664: a profile's `state` block relocates every entity's incremental state."""

import json
import sys
from pathlib import Path

import pytest

import floe
from floe._cli import main
from floe.config.parse import parse_config
from floe.config.profile import apply_profile, parse_profile
from floe.config.validate import validate_config
from floe.errors import FloeConfigError
from floe.manifest_run import load_manifest
from floe.run.incremental import state_uri

CONFIG = """\
version: "0.3"
domains: [{name: d}]
entities:
  - name: orders
    domain: d
    source: {format: csv, path: ./in}
    incremental_mode: file
    sink: {accepted: {format: parquet, path: ./out}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
    %s
"""
PROFILE = """\
apiVersion: floe/v1
kind: EnvironmentProfile
metadata: {name: %s}
storages:
  default: local
  definitions:
    - {name: local, type: local}
    - {name: dev, type: local}
state: {storage: dev, prefix: %s}
"""


def profile(tmp_path: Path, name: str, prefix: str) -> Path:
    path = tmp_path / f"{name}.yml"
    path.write_text(PROFILE % (name, prefix))
    return path


def config(tmp_path: Path, state: str = "") -> Path:
    (tmp_path / "config.yml").write_text(CONFIG % state)
    return tmp_path / "config.yml"


def uri(tmp_path: Path, prof: Path) -> str:
    root = apply_profile(parse_config(tmp_path / "config.yml", {}), parse_profile(prof))
    return state_uri(root.entities[0], tmp_path, root.storages)[0]


def generate(monkeypatch: pytest.MonkeyPatch, cfg: Path, *extra: str) -> int:
    monkeypatch.setattr(sys, "argv", ["floe", "manifest", "generate", "-c", str(cfg), *extra])
    return main()


def test_two_profiles_with_different_prefixes_use_different_state(tmp_path: Path) -> None:
    config(tmp_path)
    alice = uri(tmp_path, profile(tmp_path, "alice", "alice/state"))
    bob = uri(tmp_path, profile(tmp_path, "bob", "bob/state"))
    assert alice == f"local://{tmp_path}/alice/state/.floe/state/d/orders/state.json"
    assert bob == f"local://{tmp_path}/bob/state/.floe/state/d/orders/state.json"


def test_state_functions_read_the_profile_state_block(tmp_path: Path) -> None:
    cfg, prof = str(config(tmp_path)), str(profile(tmp_path, "alice", "alice/state"))
    (tmp_path / "in").mkdir()
    (tmp_path / "in/a.csv").write_text("id\n1\n")
    floe.run(cfg, profile_path=prof)
    found = floe.inspect_entity_state(cfg, "orders", profile_path=prof)
    assert found["path_local"] == f"{tmp_path}/alice/state/.floe/state/d/orders/state.json"
    assert list(found["state"]["files"]) == [f"local://{tmp_path}/in/a.csv"]
    assert floe.inspect_entity_state(cfg, "orders")["state"] is None  # without the profile, beside the source
    assert floe.reset_entity_state(cfg, "orders") is False
    assert floe.reset_entity_state(cfg, "orders", profile_path=prof) is True
    assert floe.inspect_entity_state(cfg, "orders", profile_path=prof)["state"] is None


def test_state_functions_take_profile_vars(tmp_path: Path) -> None:
    cfg = config(tmp_path)
    cfg.write_text(cfg.read_text().replace("./in", '"{{ROOT}}/in"'))
    found = floe.inspect_entity_state(str(cfg), "orders", profile_vars={"ROOT": "landing"})
    assert found["path_local"] == f"{tmp_path}/landing/in/.floe/state/d/orders/state.json"


def test_a_relative_entity_state_path_is_the_tail(tmp_path: Path) -> None:
    config(tmp_path, "state: {path: s/x.json}")
    assert uri(tmp_path, profile(tmp_path, "a", "p")).endswith("/p/s/x.json")


@pytest.mark.parametrize("bad", ["s3://b/x.json", "/abs/x.json", "../x.json"])
def test_an_entity_state_path_that_escapes_the_prefix_is_refused(tmp_path: Path, bad: str) -> None:
    config(tmp_path, f"state: {{path: '{bad}'}}")
    with pytest.raises(FloeConfigError, match="must be a relative path under the profile's state prefix"):
        uri(tmp_path, profile(tmp_path, "a", "p"))


def test_a_manifest_run_uses_the_config_runs_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg, prof = config(tmp_path), profile(tmp_path, "alice", "alice/state")
    monkeypatch.chdir(tmp_path)
    out = tmp_path / "m.json"
    assert generate(monkeypatch, cfg, "-p", str(prof), "-o", str(out)) == 0
    entity = json.loads(out.read_text())["entities"][0]
    assert entity["state_storage"] == "dev"
    root, _, _ = load_manifest(out)
    assert state_uri(root.entities[0], tmp_path, root.storages)[0] == uri(tmp_path, prof)


def test_a_manifest_without_a_profile_state_block_omits_state_storage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = config(tmp_path)
    monkeypatch.chdir(tmp_path)
    out = tmp_path / "m.json"
    assert generate(monkeypatch, cfg, "-o", str(out)) == 0
    assert "state_storage" not in json.loads(out.read_text())["entities"][0]


def test_unknown_state_storage_fails_validate(tmp_path: Path) -> None:
    config(tmp_path)
    prof = tmp_path / "p.yml"
    prof.write_text((PROFILE % ("p", "a")).replace("storage: dev", "storage: nope"))
    root = apply_profile(parse_config(tmp_path / "config.yml", {}), parse_profile(prof))
    with pytest.raises(FloeConfigError, match="state.storage references unknown storage nope"):
        validate_config(root)


def test_relocated_state_under_the_source_is_not_read_as_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = tmp_path / "config.yml"
    json_source = "format: json, path: ./in, options: {recursive: true, json_mode: array}}"
    cfg.write_text((CONFIG % "").replace("format: csv, path: ./in}", json_source))
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.json").write_text('[{"id": "1"}]')
    alice, bob = profile(tmp_path, "alice", "in/alice"), profile(tmp_path, "bob", "bob")
    outputs: list[str] = []
    for prof in (alice, alice, bob):
        monkeypatch.setattr(sys, "argv", ["floe", "run", "-c", str(cfg), "-p", str(prof)])
        assert main() == 0
        outputs.append(capsys.readouterr().out)
    # alice's state is under her prefix, and her second run neither re-reads a.json nor lists the state file
    assert (tmp_path / "in/alice/.floe/state/d/orders/state.json").is_file()
    assert "SKIPPED a.json reason=already_ingested" in outputs[1]
    assert "state.json" not in outputs[1]
    # bob's state is his own, so he still claims a.json
    assert "SUCCESS a.json" in outputs[2]
    assert (tmp_path / "bob/.floe/state/d/orders/state.json").is_file()


def test_a_blank_profile_state_storage_is_refused(tmp_path: Path) -> None:
    prof = tmp_path / "p.yml"
    prof.write_text((PROFILE % ("p", "a")).replace("storage: dev", 'storage: " "'))
    with pytest.raises(FloeConfigError, match="profile.state.storage must not be empty"):
        parse_profile(prof)


@pytest.mark.parametrize("blank", ['""', '" "'])
def test_a_blank_entity_state_path_is_refused_under_a_profile(tmp_path: Path, blank: str) -> None:
    config(tmp_path, f"state: {{path: {blank}}}")
    root = parse_config(tmp_path / "config.yml", {})
    with pytest.raises(FloeConfigError, match="entity.state.path must not be empty"):
        apply_profile(root, parse_profile(profile(tmp_path, "a", "p")))


def test_1668_an_unfilled_placeholder_in_the_state_prefix_fails_validate(tmp_path: Path) -> None:
    """A profile's `state.prefix` is not templated: `{{USER}}` would put every developer in one directory."""
    root = apply_profile(
        parse_config(config(tmp_path), {}), parse_profile(profile(tmp_path, "dev", "'{{USER}}/state'"))
    )
    with pytest.raises(FloeConfigError) as e:
        validate_config(root)
    assert (
        str(e.value)
        == "entity.name=orders state.path has unfilled placeholder {{USER}} ({{VAR}} is filled only in the fields listed in docs/guides/variables.md)"
    )


def test_1668_a_profile_local_storage_prefix_fails_validate(tmp_path: Path) -> None:
    path = profile(tmp_path, "dev", "alice")
    path.write_text(path.read_text().replace("{name: dev, type: local}", "{name: dev, type: local, prefix: alice}"))
    with pytest.raises(FloeConfigError) as e:
        parse_profile(path)
    assert (
        str(e.value)
        == "profile.storages.definitions name=dev prefix is not supported on local storage; put it in the path"
    )
