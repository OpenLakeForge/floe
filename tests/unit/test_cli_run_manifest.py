"""`floe run --manifest`: a run from a generated manifest matches the config run (Rust: `run_with_manifest_path`)."""

import hmac
import json
import re
import shutil
import sys
import traceback
from pathlib import Path
from typing import Any, cast

import polars as pl
import pytest

import floe as floe_api
from floe._cli import main
from floe.errors import FloeConfigError
from floe.manifest_run import load_manifest

CONFORMANCE = Path(__file__).parents[2] / "conformance"
# a manifest run reports the manifest spec_version (the Floe version), a config run the config version
VOLATILE = {
    "started_at",
    "finished_at",
    "duration_ms",
    "elapsed_ms",
    "timings_ms",
    "spec_version",
    "version",
}
# a keyed part, named from the file's size and mtime
PART_NAME = re.compile(r"part-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
ARCHIVE_NAME = re.compile(r"__run-.+?__src-[0-9a-f]{16}")  # hashes the absolute source URI


def floe(monkeypatch: pytest.MonkeyPatch, *argv: str) -> int:
    monkeypatch.setattr(sys, "argv", ["floe", *argv])
    return main()


def _mask(value: Any, root: str) -> Any:
    if isinstance(value, dict):
        doc = cast(dict[str, Any], value)
        return {k: "<volatile>" if k in VOLATILE else _mask(v, root) for k, v in doc.items()}
    if isinstance(value, list):
        return [_mask(v, root) for v in cast(list[Any], value)]
    if isinstance(value, str):
        return PART_NAME.sub("part-<uuid>", ARCHIVE_NAME.sub("__run-<id>", value.replace(root, "<ROOT>")))
    return value


def outputs(work: Path) -> dict[str, Any]:
    """Reports (masked), accepted rows and rejected files of a finished run."""
    out: dict[str, Any] = {}
    for p in sorted(work.glob("report/**/*.json")):
        out[p.relative_to(work).as_posix()] = _mask(json.loads(p.read_text()), str(work))
    for p in sorted(work.glob("out/**/*.parquet")):
        out[p.parent.relative_to(work).as_posix()] = pl.read_parquet(p).to_dicts()
    for p in sorted(work.glob("out/**/*.csv")):
        out[re.sub(r"part-[0-9a-f-]{36}", "part", p.relative_to(work).as_posix())] = p.read_text().replace(
            str(work), "<ROOT>"
        )
    return out


def copy_case(case: str, dest: Path) -> Path:
    shutil.copytree(CONFORMANCE / case, dest, ignore=shutil.ignore_patterns("expected*"))
    return dest


@pytest.mark.parametrize(
    "case",
    [
        "severity_warn",
        "mismatch_abort",
        "mismatch_reject_file",
        "archive_mode",
        "xml",
        "example/standalone",
        "partitioning_two_days",  # the manifest carries source.partitioning
        "partitioning_hive_hour",
    ],
)
def test_a_run_from_the_generated_manifest_matches_the_config_run(
    case: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    by_config, by_manifest = copy_case(case, tmp_path / "c"), copy_case(case, tmp_path / "m")
    monkeypatch.chdir(by_config)
    code = floe(monkeypatch, "run", "-c", "config.yml", "--run-id", "r")
    monkeypatch.chdir(by_manifest)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == code
    expected, actual = outputs(by_config), outputs(by_manifest)
    summary = next(k for k in expected if k.endswith("run_r/run.summary.json"))  # under the domain
    assert expected[summary]["config"].pop("path") == "<ROOT>/config.yml"
    assert actual[summary]["config"].pop("path") == "m.json"  # as typed, as Rust
    assert actual == expected


def test_1920_a_manifest_run_keeps_the_output_when_an_overwrite_rejects_every_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = copy_case("mismatch_reject_file", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    orders = work / "in/orders.csv"
    renamed = orders.read_text()  # without the column `gone`
    orders.write_text("id,name,gone\n7,g,x\n")
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r1") == 0
    orders.write_text(renamed)
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r2") == 2
    (summary,) = work.glob("report/**/run_r2/run.summary.json")
    assert json.loads(summary.read_text())["entities"][0]["status"] == "aborted"
    assert pl.read_parquet(work / "out/accepted/orders")["id"].to_list() == [7]


def test_1188_entity_metadata_and_formatter_survive_the_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def run(work: Path, manifest: bool) -> dict[str, Any]:
        copy_case("formatter_text", work)
        config = work / "config.yml"
        config.write_text(
            config.read_text().replace(
                "    domain: spike\n",
                "    domain: spike\n    metadata: {data_product: dp, owner: o, description: d, tags: [a, b]}\n",
            )
        )
        monkeypatch.chdir(work)
        if manifest:
            assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
        source = ["--manifest", "m.json"] if manifest else ["-c", "config.yml"]
        floe(monkeypatch, "run", *source, "--run-id", "r")
        return outputs(work)

    expected, actual = run(tmp_path / "c", False), run(tmp_path / "m", True)
    entity = next(v for k, v in expected.items() if k.endswith("orders/run.json"))
    assert entity["entity"]["metadata"]["tags"] == ["a", "b"]
    for outs, path in ((expected, "<ROOT>/config.yml"), (actual, "m.json")):
        summary = next(k for k in outs if k.endswith("run.summary.json"))
        assert outs[summary]["config"].pop("path") == path
    assert actual == expected  # the text formatter shapes the rejected CSV


def test_1188_a_manifest_without_metadata_fields_still_loads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = copy_case("formatter_text", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads((work / "m.json").read_text())
    assert doc.pop("report_formatter") == "text"
    doc["entities"][0]["tags"] = {"owner": "o"}  # as generated before tags were emitted
    (work / "m.json").write_text(json.dumps(doc))
    root, entities, _ = load_manifest(work / "m.json")
    assert root.report.formatter is None
    assert entities[0].metadata and entities[0].metadata.owner == "o"


@pytest.mark.parametrize(
    ("case", "flags"),
    [
        ("archive_mode", ["--log-format", "json"]),
        ("archive_mode", ["--log-format", "text", "--verbose"]),
        ("archive_mode", ["--quiet"]),
        ("archive_mode", ["--dry-run", "--log-format", "json"]),
        # a manifest run also lists every input before the first entity_started
        ("unresolved_inputs", ["--log-format", "json"]),
    ],
)
def test_events_and_output_match_the_config_run(
    case: str,
    flags: list[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def console(work: Path, *source: str) -> tuple[int, str, str]:
        monkeypatch.chdir(work)
        code = floe(monkeypatch, "run", *source, "--run-id", "r", *flags)
        out, err = capsys.readouterr()
        out, err = (s.replace(str(work), "<ROOT>") for s in (out, err))
        timing = re.compile(r'((?:ts_ms|elapsed_ms|report_write_ms)(?:":|=))\d+|("timings_ms":)\{[^}]*\}')
        out, err = (PART_NAME.sub("part-<uuid>", timing.sub(r"\1\2T", x)) for x in (out, err))
        return code, out, err

    by_config = copy_case(case, tmp_path / "c")
    expected = console(by_config, "-c", "config.yml")
    by_manifest = copy_case(case, tmp_path / "m")
    monkeypatch.chdir(by_manifest)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    capsys.readouterr()
    actual = console(by_manifest, "--manifest", "m.json")
    config = "<ROOT>/config.yml"  # Rust logs the manifest path as typed
    assert actual == tuple(x.replace(config, "m.json") if isinstance(x, str) else x for x in expected)
    logged = "--log-format" in flags and "--dry-run" not in flags  # a dry run emits no events
    assert ("run_started" in expected[1]) == logged


NAMED = """\
version: "0.3"
metadata: {project: shop, owner: data, tags: [bronze]}
sources:
  - {name: drop, format: csv, path: "./in/{{resource}}.csv", options: {header: true}}
domains: [{name: spike}]
entities:
  - name: orders
    domain: spike
    source: {ref: drop, resource: orders}
    sink: {accepted: {format: parquet, path: ./out/accepted/orders}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: int64}, {name: name, type: string}, {name: qty, type: int64}]}
report: {path: ./report}
"""


def test_an_image_runtime_manifest_with_sources_and_metadata_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The manifest's `sources` and `metadata` blocks and work-root paths load and run;
    the summary carries the project `metadata` as the config run's does."""
    by_config, by_manifest = copy_case("severity_warn", tmp_path / "c"), copy_case("severity_warn", tmp_path / "m")
    for work in (by_config, by_manifest):
        (work / "config.yml").write_text(NAMED)
    monkeypatch.chdir(by_config)
    assert floe(monkeypatch, "run", "-c", "config.yml", "--run-id", "r") == 0
    monkeypatch.chdir(by_manifest)
    monkeypatch.setenv("FLOE_WORK_ROOT", str(by_manifest))
    argv = ("-c", "config.yml", "-o", "m.json", "--runtime", "image")
    assert floe(monkeypatch, "manifest", "generate", *argv) == 0
    m = json.loads((by_manifest / "m.json").read_text())
    assert m["sources"][0]["name"] == "drop" and m["metadata"]["project"] == "shop"
    assert m["entities"][0]["source"]["uri"] == f"local://{by_manifest}/in/orders.csv"
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 0
    expected, actual = outputs(by_config), outputs(by_manifest)
    summary = next(k for k in expected if k.endswith("run_r/run.summary.json"))  # under the domain
    assert expected[summary]["config"].pop("path") == "<ROOT>/config.yml"
    assert actual[summary]["config"].pop("path") == "m.json"
    assert actual == expected


def test_1008_a_manifest_generated_outside_the_config_directory_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Relative paths resolve beside `config_uri`, as at generation, not beside the manifest."""
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "build/m.json") == 0
    assert floe(monkeypatch, "run", "--manifest", "build/m.json", "--run-id", "r") == 0
    assert list((work / "out/accepted/orders").glob("*.parquet"))
    summary = json.loads((work / "report/spike/run_r/run.summary.json").read_text())
    assert summary["config"]["path"] == "build/m.json"


def test_an_env_pii_hash_key_hashes_the_same_from_the_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The `${PII_KEY}` reference reaches the manifest, so both runs use the same HMAC."""
    pii = '    pii: {columns: [{name: name, strategy: hash, key: "${PII_KEY}"}]}\n'
    config = NAMED.replace("report:", pii + "report:").replace("header: true", 'header: true, separator: ","')
    by_config, by_manifest = copy_case("severity_warn", tmp_path / "c"), copy_case("severity_warn", tmp_path / "m")
    for work in (by_config, by_manifest):
        (work / "config.yml").write_text(config)
    monkeypatch.setenv("PII_KEY", "k")
    monkeypatch.chdir(by_config)
    assert floe(monkeypatch, "run", "-c", "config.yml", "--run-id", "r") == 0
    monkeypatch.chdir(by_manifest)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 0
    expected = outputs(by_config)["out/accepted/orders"]
    assert outputs(by_manifest)["out/accepted/orders"] == expected
    assert expected[0]["name"] == hmac.digest(b"k", b"a", "sha256").hex()


def test_manifest_paths_resolve_against_its_own_directory_and_entities_select(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rust `run_with_manifest_file_executes_entity`."""
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    monkeypatch.chdir(tmp_path)
    assert floe(monkeypatch, "run", "--manifest", "w/m.json", "--entities", "orders") == 0
    assert list((work / "out/accepted/orders").glob("*.parquet"))
    assert floe(monkeypatch, "run", "--manifest", "w/m.json", "--entities", "nope") == 1


def test_a_manifest_run_selects_a_domain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    domain = json.loads((work / "m.json").read_text())["entities"][0]["domain"]
    monkeypatch.chdir(tmp_path)
    assert floe(monkeypatch, "run", "--manifest", "w/m.json", "--domain", domain) == 0
    assert list((work / "out/accepted/orders").glob("*.parquet"))
    assert floe(monkeypatch, "run", "--manifest", "w/m.json", "--domain", "nope") == 1
    assert capsys.readouterr().err.endswith("Error: domains not found: nope\n")


def manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, config: str) -> Path:
    (tmp_path / "config.yml").write_text(config)
    out = tmp_path / "m.json"
    argv = ("manifest", "generate", "-c", str(tmp_path / "config.yml"), "-o", str(out))
    assert floe(monkeypatch, *argv) == 0
    return out


QUALIFIED = """\
version: "0.3"
storages:
  default: local
  definitions:
    - {name: local, type: local}
    - {name: bronze, type: s3, bucket: example-bronze, region: eu-west-1}
sources:
  - {name: crm, format: csv, path: "./bronze/{{resource}}.csv"}
domains: [{name: sales}, {name: finance}]
entities:
  - name: accounts
    domain: sales
    source: {ref: crm, resource: crm_orders}
    sink:
      accepted: {format: parquet, storage: bronze, path: sales/accounts}
      rejected: {format: csv, path: ./out/rejected}
    policy: {severity: reject}
    schema: {columns: [{name: id, type: string}]}
  - name: accounts
    domain: finance
    source: {format: csv, path: ./in/a.csv}
    sink: {accepted: {format: parquet, path: ./out/a}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: string}]}
lineage: {url: "http://localhost:1", namespace: ns}
report: {path: ./report}
"""


def test_reconstruct_keeps_ids_bare_names_refs_storages_and_lineage_cloud_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rust `v03_manifest_names_are_qualified_and_replay_recovers_bare_names`,
    `manifest_records_source_ref_and_effective_resource` and `manifest_embeds_config_level_storages_for_replay`.
    """
    root, observed, _ = load_manifest(manifest(tmp_path, monkeypatch, QUALIFIED))
    assert [(e.id, e.name, e.domain) for e in root.entities] == [
        ("finance.accounts", "accounts", "finance"),
        ("sales.accounts", "accounts", "sales"),
    ]
    sales = root.entities[1]
    assert (sales.source.source_ref, sales.source.resource) == ("crm", "crm_orders")
    assert sales.policy.severity == "reject"
    assert root.storages and root.storages.definitions[1].bucket == "example-bronze"
    assert root.lineage and root.lineage.namespace == "ns"
    assert root.report.path == str(tmp_path / "report")
    assert sales.sink.accepted.path == "sales/accounts"  # the run resolves the raw path
    assert observed[1].sink.accepted.path == "s3://example-bronze/sales/accounts"
    assert observed[0].sink.accepted.path == "./out/a"  # local paths stay as reconstructed


def test_a_legacy_dotted_bare_name_is_kept_whole(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = manifest(tmp_path, monkeypatch, QUALIFIED)
    doc = json.loads(path.read_text())
    doc["entities"][0]["asset_key"] = ["finance", "finance.accounts"]
    path.write_text(json.dumps(doc))
    entity = load_manifest(path)[0].entities[0]
    assert (entity.id, entity.name) == ("finance.accounts", "finance.accounts")


@pytest.mark.parametrize(
    ("edit", "error"),
    [
        ({"storages": "nope"}, "Error: manifest storages block is malformed: "),
        (
            {"spec_version": "9.9"},
            "Error: manifest spec_version=9.9 is unsupported (newer than Floe 1.",
        ),
        ({"entities": None}, "Error: manifest parse error: "),
    ],
)
def test_a_bad_manifest_fails_before_the_run(
    edit: dict[str, object],
    error: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Rust `manifest_reconstruct_rejects_malformed_storages_block`; `spec_version` is checked too."""
    path = manifest(tmp_path, monkeypatch, QUALIFIED)
    path.write_text(json.dumps(json.loads(path.read_text()) | edit))
    capsys.readouterr()
    assert floe(monkeypatch, "run", "--manifest", str(path)) == 1
    assert capsys.readouterr().err.startswith(error)
    assert not (tmp_path / "report").exists()


@pytest.mark.parametrize(
    ("location", "error"),
    [
        (
            "az://a/m.json",
            "Error: remote location must be s3://, gs:// or abfss://<container>@<account>.dfs.core.windows.net/ (got az://a/m.json)\n",
        ),
        ("missing.json", "Error: No such file or directory (os error 2)\n"),
    ],
)
def test_an_unreadable_manifest_location_fails(
    location: str,
    error: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    assert floe(monkeypatch, "run", "--manifest", location) == 1
    assert capsys.readouterr().err == error


def test_a_missing_manifest_is_logged_after_run_started_with_code_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    argv = ("run", "--manifest", "nope.json", "--run-id", "r", "--log-format", "text")
    assert floe(monkeypatch, *argv) == 1
    assert capsys.readouterr().out.splitlines()[:2] == [
        "run_started run_id=r config=nope.json report_base=disabled",
        "log level=error code=error error_code=io_read_error No such file or directory (os error 2)",
    ]


def test_a_rest_catalog_loads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    catalogs = "catalogs:\n  default: rest\n  definitions:\n    - {name: rest, type: rest, uri: http://catalog, warehouse: wh}\n"
    root, _, _ = load_manifest(manifest(tmp_path, monkeypatch, QUALIFIED + catalogs))
    assert root.catalogs and root.catalogs.definitions[0].uri == "http://catalog"


def test_an_option_block_omitting_an_optional_field_is_kept(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Rust's `Option`: an omitted `extra_columns` is `None`, not a malformed `mismatch`."""
    by_config, by_manifest = (
        copy_case("mismatch_reject_file", tmp_path / "c"),
        copy_case("mismatch_reject_file", tmp_path / "m"),
    )
    monkeypatch.chdir(by_config)
    code = floe(monkeypatch, "run", "-c", "config.yml", "--run-id", "r")
    monkeypatch.chdir(by_manifest)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    assert doc["entities"][0]["schema"]["mismatch"].pop("extra_columns", None) is None
    Path("m.json").write_text(json.dumps(doc))
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == code
    expected, actual = outputs(by_config), outputs(by_manifest)
    assert actual["out/accepted/orders"] == []  # the file is rejected
    for out in (expected, actual):
        out["report/spike/run_r/run.summary.json"]["config"].pop("path")
    assert actual == expected


def test_a_partitioning_block_without_batch_column_is_kept(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The schema-optional `batch_column` may be omitted from a manifest."""
    case = copy_case("partitioning_hive_hour", tmp_path / "m")
    monkeypatch.chdir(case)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    assert doc["entities"][0]["source"]["partitioning"].pop("batch_column") is None
    Path("m.json").write_text(json.dumps(doc))
    _, (entity,), _ = load_manifest(Path("m.json"))
    assert entity.source.partitioning is not None
    assert entity.source.partitioning.batch_column is None


EXPLICIT_LOCAL = """\
version: "0.3"
storages:
  default: lake
  definitions:
    - {name: lake, type: s3, bucket: b, region: eu-west-1}
    - {name: local, type: local}
entities:
  - name: orders
    source: {format: csv, storage: local, path: ./in, options: {header: true, separator: ","}}
    sink:
      accepted: {format: parquet, storage: local, path: ./out/accepted/orders}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: int64}]}
report: {path: ./report, storage: local}
"""


def test_an_explicit_local_storage_survives_a_remote_default(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    (work / "config.yml").write_text(EXPLICIT_LOCAL)
    assert floe(monkeypatch, "run", "-c", "config.yml") == 0
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    assert floe(monkeypatch, "run", "--manifest", "m.json") == 0


def test_a_symlinked_manifest_resolves_paths_against_its_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    (tmp_path / "link.json").symlink_to(work / "m.json")
    monkeypatch.chdir(tmp_path)
    assert floe(monkeypatch, "run", "--manifest", "link.json", "--run-id", "r") == 0
    assert list((work / "out/accepted/orders").glob("*.parquet"))


def test_run_manifest_api_matches_the_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import floe as api

    by_cli, by_api = copy_case("manifest_run", tmp_path / "c"), copy_case("manifest_run", tmp_path / "a")
    for work in (by_cli, by_api):
        monkeypatch.chdir(work)
        assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    monkeypatch.chdir(by_cli)
    code = floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r")
    monkeypatch.chdir(by_api)
    events: list[str] = []
    api.set_observer(lambda e: events.append(e["event"]))
    try:
        outcome = api.run_manifest("m.json", run_id="r")
    finally:
        api.clear_observer()
    assert outcome.summary["run"]["exit_code"] == code
    assert (events[0], events[-1]) == ("run_started", "run_finished")
    assert outputs(by_api) == outputs(by_cli)


def test_run_manifest_api_raises_floe_io_error_on_a_missing_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import floe as api

    monkeypatch.chdir(tmp_path)
    with pytest.raises(api.FloeIoError, match=r"No such file or directory \(os error 2\)"):
        api.run_manifest("nope.json")


def test_an_undecodable_manifest_is_a_parse_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import floe as api

    monkeypatch.chdir(tmp_path)
    Path("m.json").write_bytes(b"\xff")
    with pytest.raises(api.FloeConfigError, match="manifest parse error: 'utf-8' codec"):
        api.run_manifest("m.json")
    assert floe(monkeypatch, "run", "--manifest", "m.json") == 1
    assert capsys.readouterr().err.startswith("Error: manifest parse error: 'utf-8' codec")


@pytest.mark.parametrize("metadata", ["{}", "{project: null, owner: null}"])
def test_an_empty_metadata_block_runs_and_is_reported(
    metadata: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    by_config, by_manifest = copy_case("severity_warn", tmp_path / "c"), copy_case("severity_warn", tmp_path / "m")
    for work in (by_config, by_manifest):
        config = work / "config.yml"
        config.write_text(config.read_text() + f"metadata: {metadata}\n")
    monkeypatch.chdir(by_config)
    assert floe(monkeypatch, "run", "-c", "config.yml", "--run-id", "r") == 0
    monkeypatch.chdir(by_manifest)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 0
    summary = "report/spike/run_r/run.summary.json"
    expected, actual = outputs(by_config)[summary], outputs(by_manifest)[summary]
    assert actual["config"]["metadata"] == expected["config"]["metadata"]


DOMAIN_REJECTED = """\
version: "0.3"
domains:
  - name: sales
    defaults:
      sink:
        accepted: {format: parquet, path: ./out/a}
        rejected: {format: parquet, path: ./out/rej}
      policy: {severity: reject}
entities:
  - name: orders
    domain: sales
    source: {format: csv, path: ./in/a.csv}
    schema: {columns: [{name: id, type: string}]}
report: {path: ./report}
"""


def test_1153_domain_default_rejected_parquet_survives_the_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, _, _ = load_manifest(manifest(tmp_path, monkeypatch, DOMAIN_REJECTED))
    rejected = root.entities[0].sink.rejected
    assert rejected is not None and rejected.format == "parquet"


@pytest.mark.parametrize(
    ("edit", "error"),
    [
        ({"incremental_mode": "row"}, "incremental_mode=row is not supported"),
        ({"trim": True}, "schema.columns.trim is not supported"),
        ({"width": 3}, "schema.columns.width is not supported"),
        ({"unique": True}, "schema.columns.unique is not supported (see CHANGELOG); use schema.unique_keys"),
        ({"merge": {"compare_columns": ["id"]}}, "compare_columns with sink.write_mode=merge_scd1 is not supported"),
    ],
)
def test_1009_a_manifest_carrying_a_refused_option_fails_before_the_run(
    edit: dict[str, Any],
    error: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = manifest(tmp_path, monkeypatch, QUALIFIED)
    doc = json.loads(path.read_text())
    entity = doc["entities"][0]
    if "trim" in edit or "width" in edit or "unique" in edit:
        entity["schema"]["columns"][0].update(edit)
    elif "merge" in edit:
        entity["write_mode"] = "merge_scd1"
        entity["sinks"]["accepted"].update(edit)
    else:
        entity.update(edit)
    path.write_text(json.dumps(doc))
    capsys.readouterr()
    assert floe(monkeypatch, "run", "--manifest", str(path)) == 1
    assert error in capsys.readouterr().err


def test_1009_a_profile_with_a_manifest_is_a_usage_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = manifest(tmp_path, monkeypatch, QUALIFIED)
    capsys.readouterr()
    with pytest.raises(SystemExit) as exit_:
        floe(monkeypatch, "run", "--manifest", str(path), "-p", str(tmp_path / "p.yml"))
    assert exit_.value.code == 64
    assert "-p/--profile: not allowed with argument --manifest" in capsys.readouterr().err


def test_a_manifest_run_enforces_max_rejection_rate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = copy_case("max_rejection_rate", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    assert load_manifest("m.json")[1][0].policy.max_rejection_rate == 0.25
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 2
    assert list((work / "out/accepted/orders").glob("*.parquet"))


@pytest.mark.parametrize(("level", "code"), [(None, 2), ("reject", 2), ("warn", 0)])
def test_a_manifest_run_enforces_min_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, level: str | None, code: int
) -> None:
    work = copy_case("min_rows", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    assert load_manifest("m.json")[1][0].policy.min_rows == 5
    if level:  # a hand-edited manifest skips validation; a reject still resolves to abort
        m = json.loads((work / "m.json").read_text())
        m["entities"][0]["policy_rule_severity"] = {"min_rows": level}
        (work / "m.json").write_text(json.dumps(m))
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == code


def test_on_changed_file_reprocess_survives_the_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """#1367: a manifest run re-reads a changed file under `reprocess`; an older manifest without the field is `skip`."""
    work = copy_case("incremental_file", tmp_path / "w")
    monkeypatch.chdir(work)
    config = work / "config.yml"
    config.write_text(
        config.read_text().replace(
            "    incremental_mode: file\n",
            "    incremental_mode: file\n    incremental: {on_changed_file: reprocess}\n",
        )
    )
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    m = json.loads((work / "m.json").read_text())
    assert m["entities"][0]["on_changed_file"] == "reprocess"
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r1") == 0
    (work / "in/orders.csv").write_text((work / "in/orders.csv").read_text() + "99,late\n")
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r2") == 0
    (report,) = work.glob("report/**/run_r2/**/run.json")
    f = json.loads(report.read_text())["files"][0]
    assert (f["status"], "reprocessed" in f) == ("success", True)
    del m["entities"][0]["on_changed_file"]
    (work / "m.json").write_text(json.dumps(m))
    assert load_manifest("m.json")[1][0].incremental.on_changed_file == "skip"


def test_a_manifest_pairing_reprocess_with_append_fails_before_any_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#1367: a manifest run skips `floe validate`, so the loader refuses the pair a hand edit can make."""
    work = copy_case("incremental_file", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    m = json.loads((work / "m.json").read_text())
    m["entities"][0] |= {"write_mode": "append", "on_changed_file": "reprocess"}
    (work / "m.json").write_text(json.dumps(m))
    with pytest.raises(FloeConfigError) as err:
        load_manifest("m.json")
    assert err.value.code == "config_conflict"
    assert str(err.value) == (
        "entity.name=orders incremental.on_changed_file=reprocess conflicts with sink.write_mode=append: "
        "the old rows would stay; remove them and run `floe state forget` instead"
    )
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 1
    assert not (work / "out").exists()


def test_manifest_errors_carry_codes(tmp_path: Path) -> None:
    from floe.errors import FloeConfigError, FloeIoError
    from floe.manifest_run import load_manifest

    bad = tmp_path / "m.json"
    bad.write_text("{}")
    with pytest.raises(FloeConfigError) as e:
        load_manifest(bad)
    assert e.value.code == "config_invalid_value"
    with pytest.raises(FloeConfigError) as e:
        load_manifest("az://a/m.json")
    assert e.value.code == "config_not_supported"
    with pytest.raises(FloeIoError) as io:
        load_manifest(tmp_path / "gone.json")
    assert io.value.code == "io_read_error"


GCS_CONFIG = """\
version: "0.3"
storages: {default: lake, definitions: [{name: lake, type: gcs, bucket: b, prefix: base}]}
domains: [{name: d}]
entities:
  - name: orders
    domain: d
    source: {format: csv, path: in/, options: {header: true, separator: ","}}
    sink: {accepted: {format: parquet, path: out/accepted}}
    policy: {severity: warn}
    schema: {columns: [{name: id, type: int64}]}
report: {path: runs}
"""


def test_a_gcs_manifest_replays_onto_gcs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from obstore.store import MemoryStore

    store = MemoryStore()

    def gcs(*_: object, **__: object) -> MemoryStore:
        return store

    monkeypatch.setattr("obstore.store.GCSStore", gcs)
    store.put("base/in/a.csv", b"id\n1\n")
    path = manifest(tmp_path, monkeypatch, GCS_CONFIG)
    assert json.loads(path.read_text())["report_base_uri"] == "gs://b/base/runs"
    assert floe(monkeypatch, "run", "--manifest", str(path), "--run-id", "r1") == 0
    assert store.get("base/runs/d/run_r1/d/orders/run.json").bytes()
    assert not (tmp_path / "gs:").exists()


def test_a_gcs_report_base_matching_no_storage_fails() -> None:
    from floe.errors import FloeConfigError
    from floe.manifest_run import _report  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(FloeConfigError) as e:
        _report("gs://nope/runs", None, None)
    assert e.value.code == "config_invalid_value"


ADLS_CONFIG = GCS_CONFIG.replace(
    "{name: lake, type: gcs, bucket: b, prefix: base}",
    "{name: lake, type: adls, account: acct, container: cont, prefix: base}",
)


@pytest.mark.parametrize(
    ("store_class", "config", "uri"),
    [
        ("GCSStore", GCS_CONFIG, "gs://b/m.json"),
        ("AzureStore", ADLS_CONFIG, "abfss://cont@acct.dfs.core.windows.net/m.json"),
    ],
)
def test_a_gcs_manifest_location_is_read_through_obstore(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, store_class: str, config: str, uri: str
) -> None:
    from obstore.store import MemoryStore

    store = MemoryStore()

    def build(*_: object, **__: object) -> MemoryStore:
        return store

    monkeypatch.setattr(f"obstore.store.{store_class}", build)
    store.put("base/in/a.csv", b"id\n1\n")
    store.put("m.json", manifest(tmp_path, monkeypatch, config).read_bytes())
    assert floe(monkeypatch, "run", "--manifest", uri, "--run-id", "r1") == 0
    assert store.get("base/runs/d/run_r1/d/orders/run.json").bytes()
    assert not (tmp_path / "gs:").exists()


def _with_qty_keys(work: Path, monkeypatch: pytest.MonkeyPatch, **keys: object) -> None:
    """A hand-edited manifest: config parsing of the value keys is not done by the manifest run."""
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    doc["entities"][0]["schema"]["columns"][2].update(keys)
    Path("m.json").write_text(json.dumps(doc))


def test_1404_a_manifest_bound_rejects_out_of_range_rows_under_its_own_rule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    _with_qty_keys(work, monkeypatch, max=6, rule_severity={"out_of_range": "reject"})
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 0
    [report] = work.glob("report/**/orders/run.json")
    rules = json.loads(report.read_text())["files"][0]["validation"]["rules"]
    assert {
        "rule": "out_of_range",
        "severity": "reject",
        "violations": 2,
        "columns": [{"column": "qty", "violations": 2}],
    } in rules
    [rejected] = work.glob("out/rejected/orders/*.csv")
    errors = pl.read_csv(rejected)["__floe_errors"].to_list()
    entry = {"rule": "out_of_range", "column": "qty", "message": "value out of range (max=6)"}
    assert [entry in json.loads(e) for e in errors] == [True, True]


def test_1404_a_bad_manifest_bound_fails_before_any_row_is_routed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    _with_qty_keys(work, monkeypatch, min="5.5")
    capsys.readouterr()
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 1
    assert "schema.columns[name=qty].min=5.5 is not a valid int64 value" in capsys.readouterr().err
    assert not list(work.glob("out/**/*.*"))


def _with_checks(work: Path, monkeypatch: pytest.MonkeyPatch, *checks: object) -> None:
    """A hand-edited manifest: config parsing of `schema.checks` is not done by the manifest run."""
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    doc["entities"][0]["schema"]["checks"] = list(checks)
    Path("m.json").write_text(json.dumps(doc))


def test_1406_a_manifest_predicate_rejects_rows_under_its_own_rule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    _with_checks(work, monkeypatch, {"name": "qty_small", "left": "qty", "op": "le", "value": 6, "severity": "reject"})
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 0
    [report] = work.glob("report/**/orders/run.json")
    rules = json.loads(report.read_text())["files"][0]["validation"]["rules"]
    assert {
        "rule": "qty_small",
        "severity": "reject",
        "violations": 2,
        "columns": [{"column": "qty", "violations": 2}],
    } in rules
    [rejected] = work.glob("out/rejected/orders/*.csv")
    errors = pl.read_csv(rejected)["__floe_errors"].to_list()
    entry = {"rule": "qty_small", "column": "qty", "message": "qty <= 6"}
    assert [entry in json.loads(e) for e in errors] == [True, True]


@pytest.mark.parametrize(
    ("check", "message"),
    [
        (
            {"name": "p", "left": "nope", "op": "is_null"},
            "schema.checks[name=p].left=nope is not a declared column",
        ),
        (
            {"name": "p", "left": "qty", "op": "lt", "value": "x"},
            "schema.checks[name=p].value=x is not a valid int64 value",
        ),
    ],
)
def test_1406_a_bad_manifest_predicate_fails_before_any_row_is_routed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    check: dict[str, str],
    message: str,
) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    _with_checks(work, monkeypatch, check)
    capsys.readouterr()
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 1
    assert message in capsys.readouterr().err
    assert not list(work.glob("out/**/*.*"))


@pytest.mark.parametrize(
    ("edit", "error"),
    [
        (
            {"pii": {"columns": [{"name": "name", "strategy": "hashed"}]}},
            "Error: manifest entity.name=spike.orders pii block is malformed: columns.0.strategy: Input should be 'hash', 'drop', 'nullify', 'redact', 'mask' or 'tokenize'\n",
        ),
        (
            {"pii": {"columns": [{"strategy": "hash", "key": "literal-secret"}]}},
            "Error: manifest entity.name=spike.orders pii block is malformed: columns.0.name: Field required\n",
        ),
        (
            {"write_mode": None},
            "Error: manifest entity.name=spike.orders: unsupported value at write_mode: null (allowed: overwrite, append, merge_scd1, merge_scd2)\n",
        ),
        (
            {"sinks.accepted.write_mode": None},
            "Error: manifest entity.name=spike.orders: unsupported value at sinks.accepted.write_mode: null (allowed: overwrite, append, merge_scd1, merge_scd2)\n",
        ),
        (
            {"policy_severity": None},
            "Error: manifest entity.name=spike.orders: unsupported value at policy_severity: null (allowed: warn, reject, abort)\n",
        ),
        (
            {"incremental_mode": None},
            "Error: manifest entity.name=spike.orders: unsupported value at incremental_mode: null (allowed: none, archive, file)\n",
        ),
        (
            {"write_mode": "Append"},
            "Error: manifest entity.name=spike.orders: unsupported value at write_mode: Append (allowed: overwrite, append, merge_scd1, merge_scd2)\n",
        ),
        (
            {"sinks.accepted.write_mode": "upsert"},
            "Error: manifest entity.name=spike.orders: unsupported value at sinks.accepted.write_mode: upsert (allowed: overwrite, append, merge_scd1, merge_scd2)\n",
        ),
        (
            {"policy_severity": "Abort"},
            "Error: manifest entity.name=spike.orders: unsupported value at policy_severity: Abort (allowed: warn, reject, abort)\n",
        ),
        (
            {"incremental_mode": "File"},
            "Error: manifest entity.name=spike.orders: unsupported value at incremental_mode: File (allowed: none, archive, file)\n",
        ),
    ],
)
def test_a_manifest_field_outside_its_allowed_values_fails_closed(
    edit: dict[str, Any],
    error: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Falling back to a default would drop masking, overwrite the table or accept rows."""
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    entity = doc["entities"][0]
    if "sinks.accepted.write_mode" in edit:
        entity["sinks"]["accepted"]["write_mode"] = edit["sinks.accepted.write_mode"]
    else:
        entity.update(edit)
    Path("m.json").write_text(json.dumps(doc))
    capsys.readouterr()
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 1
    assert capsys.readouterr().err == error
    assert not list(work.glob("out/**/*.*"))


def test_a_malformed_pii_error_carries_no_input_value(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A logged traceback shows the chained cause, and pydantic's text echoes the column's `key`."""
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    doc["entities"][0]["pii"] = {"columns": [{"strategy": "hash", "key": "literal-secret"}]}
    Path("m.json").write_text(json.dumps(doc))
    with pytest.raises(FloeConfigError) as e:
        floe_api.run_manifest("m.json")
    assert e.value.__cause__ is None and e.value.__context__ is None
    assert "literal-secret" not in "".join(traceback.format_exception(e.value))


def test_an_omitted_manifest_enum_keeps_its_default(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    for key in ("write_mode", "policy_severity", "incremental_mode"):
        del doc["entities"][0][key]
    Path("m.json").write_text(json.dumps(doc))
    entity = load_manifest("m.json")[0].entities[0]
    assert (entity.sink.write_mode, entity.policy.severity, entity.incremental_mode) == ("overwrite", "warn", "none")


_STRING = "Input should be a valid string"


def _bad(field: str, why: str, kind: str, value: object) -> str:
    return f"manifest parse error: 1 validation error for EntityConfig\n{field}\n  {why} [type={kind}, input_value={value!r}, input_type={type(value).__name__}]"


def _unknown(field: str) -> str:
    return f"unknown field entities[spike.orders].{field}"


@pytest.mark.parametrize(
    ("block", "value", "code", "message"),
    [
        (
            "source.options",
            {"separator": 1},
            "config_invalid_value",
            _bad("source.options.separator", _STRING, "string_type", 1),
        ),
        (
            "sinks.accepted.options",
            {"compression": 1},
            "config_invalid_value",
            _bad("sink.accepted.options.compression", _STRING, "string_type", 1),
        ),
        (
            "sinks.accepted.merge",
            {"ignore_columns": "a"},
            "config_invalid_value",
            _bad("sink.accepted.merge.ignore_columns", "Input should be a valid list", "list_type", "a"),
        ),
        (
            "sinks.accepted.iceberg",
            {"catalog": 1},
            "config_invalid_value",
            _bad("sink.accepted.iceberg.catalog", _STRING, "string_type", 1),
        ),
        (
            "schema.normalize_columns",
            {"enabled": "maybe"},
            "config_invalid_value",
            _bad(
                "schema.normalize_columns.enabled",
                "Input should be a valid boolean, unable to interpret input",
                "bool_parsing",
                "maybe",
            ),
        ),
        (
            "schema.mismatch",
            {"missing_columns": 1},
            "config_invalid_value",
            _bad("schema.mismatch.missing_columns", _STRING, "string_type", 1),
        ),
        (
            "schema.schema_evolution",
            {"mode": 1},
            "config_invalid_value",
            _bad("schema.schema_evolution.mode", "Input should be 'strict' or 'add_columns'", "literal_error", 1),
        ),
        (
            "schema.mismatch",
            "reject_file",
            "config_invalid_value",
            _bad(
                "schema.mismatch",
                "Input should be a valid dictionary or instance of SchemaMismatchConfig",
                "model_type",
                "reject_file",
            ),
        ),
        ("source.options", {"seperator": ","}, "config_unknown_key", _unknown("source.options.seperator")),
        ("source.partitioning", {"patern": "x"}, "config_unknown_key", _unknown("source.partitioning.patern")),
        (
            "sinks.accepted.options",
            {"compresion": "zstd"},
            "config_unknown_key",
            _unknown("sinks.accepted.options.compresion"),
        ),
        (
            "sinks.accepted.merge",
            {"ignore_colums": ["a"]},
            "config_unknown_key",
            _unknown("sinks.accepted.merge.ignore_colums"),
        ),
        (
            "sinks.accepted.merge",
            {"scd2": {"valid_form_column": "a"}},
            "config_unknown_key",
            _unknown("sinks.accepted.merge.scd2.valid_form_column"),
        ),
        ("sinks.accepted.iceberg", {"catalgo": "x"}, "config_unknown_key", _unknown("sinks.accepted.iceberg.catalgo")),
        ("sinks.accepted.delta", {"schema_": "x"}, "config_unknown_key", _unknown("sinks.accepted.delta.schema_")),
        (
            "sinks.accepted.partition_spec",
            [{"column": "a", "transform": "identity", "buckets": 4}],
            "config_unknown_key",
            _unknown("sinks.accepted.partition_spec[0].buckets"),
        ),
        (
            "schema.normalize_columns",
            {"enable": True},
            "config_unknown_key",
            _unknown("schema.normalize_columns.enable"),
        ),
        (
            "schema.mismatch",
            {"missing_column": "reject_file"},
            "config_unknown_key",
            _unknown("schema.mismatch.missing_column"),
        ),
        (
            "schema.schema_evolution",
            {"mod": "add_columns"},
            "config_unknown_key",
            _unknown("schema.schema_evolution.mod"),
        ),
    ],
)
def test_a_malformed_manifest_option_block_fails_closed(
    block: str,
    value: object,
    code: str,
    message: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Dropping the block would run with the defaults: another separator, or a file the config rejects accepted."""
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    *parents, name = block.split(".")
    target = doc["entities"][0]
    for parent in parents:
        target = target[parent]
    target[name] = value
    Path("m.json").write_text(json.dumps(doc))
    with pytest.raises(FloeConfigError) as err:
        load_manifest("m.json")
    # pydantic ends its text with a link that holds its version
    shown = str(err.value).split("\n    For further information")[0]
    assert (err.value.code, shown) == (code, message)
    capsys.readouterr()
    assert floe(monkeypatch, "run", "--manifest", "m.json", "--run-id", "r") == 1
    assert message in capsys.readouterr().err
    assert not list(work.glob("out/**/*.*"))


@pytest.mark.parametrize("newer", [{"source": {"options": {"new_option": 1}}}, {"write_mode": "merge_scd3"}])
def test_a_newer_manifest_is_refused_for_its_version_first(
    newer: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What only the newer Floe knows is no mistake in the manifest: the fix is to upgrade."""
    work = copy_case("severity_warn", tmp_path / "w")
    monkeypatch.chdir(work)
    assert floe(monkeypatch, "manifest", "generate", "-c", "config.yml", "-o", "m.json") == 0
    doc = json.loads(Path("m.json").read_text())
    doc["spec_version"] = "99.0"
    doc["entities"][0] |= newer
    Path("m.json").write_text(json.dumps(doc))
    with pytest.raises(FloeConfigError) as err:
        load_manifest("m.json")
    assert err.value.code == "config_version"
