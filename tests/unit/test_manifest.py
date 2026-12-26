"""`floe manifest generate`: determinism, the revision hash, secret redaction and refusals."""

import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from botocore.stub import ANY, Stubber

import floe
from floe import __version__
from floe._cli import main
from floe.manifest import detect_runtime
from floe.storage.s3 import S3Client

CONFIG = """\
version: "0.3"
domains: [{name: d}]
entities:
  - name: a
    domain: d
    source: {format: csv, path: ./in/a.csv}
    sink: {accepted: {format: parquet, path: ./out/a}}
    policy: {severity: warn}
    schema:
      columns:
        - {name: email, type: string}
    pii:
      columns:
        - {name: email, strategy: hash, key: "${PII_KEY}"}
report: {path: ./report}
"""


def generate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *extra: str, config: str = CONFIG) -> int:
    (tmp_path / "config.yml").write_text(config)
    argv = ["floe", "manifest", "generate", "-c", str(tmp_path / "config.yml")]
    monkeypatch.setattr(sys, "argv", [*argv, *extra])
    return main()


def test_deterministic_manifest_is_stable_and_revision_is_the_content_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "m" / "manifest.json"
    args = ("-o", str(out), "--deterministic", "--manifest-name", "sales.prod")
    assert generate(tmp_path, monkeypatch, *args) == 0
    first = out.read_text()
    assert generate(tmp_path, monkeypatch, *args) == 0
    assert out.read_text() == first
    manifest: dict[str, Any] = json.loads(first)
    assert manifest["generated_at_ts_ms"] == 0
    assert manifest["manifest_name"] == "sales.prod"
    body = {k: v for k, v in manifest.items() if k not in ("generated_at_ts_ms", "manifest_revision")}
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    assert manifest["manifest_revision"] == f"sha256:{digest}"


def test_literal_pii_hash_key_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Dropping the key would make a manifest run hash with unsalted SHA-256."""
    config = CONFIG.replace('"${PII_KEY}"', "literal-secret")
    assert generate(tmp_path, monkeypatch, "-o", "-", config=config) == 1
    out, err = capsys.readouterr()
    assert "literal-secret" not in out + err
    assert "entity.name=a pii.columns[name=email].key: a manifest never carries secrets" in err
    assert "${ENV_VAR}" in err


@pytest.mark.parametrize("output", ["a-directory", ".", "config.yml/m.json"])
def test_an_output_that_cannot_be_written_is_a_clean_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], output: str
) -> None:
    (tmp_path / "a-directory").mkdir()
    monkeypatch.chdir(tmp_path)
    assert generate(tmp_path, monkeypatch, "-o", output) == 1
    [line] = capsys.readouterr().err.splitlines()
    assert line.startswith(f"Error: failed to write manifest at {output}: ")
    assert sorted(p.name for p in tmp_path.rglob("*")) == ["a-directory", "config.yml"]


def test_an_unsupported_remote_output_spelling_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert generate(tmp_path, monkeypatch, "-o", "abfs://c@a/m.json") == 1
    assert "remote location must be s3://, gs:// or abfss://" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("store_class", "output", "name"),
    [
        ("GCSStore", "gs://b/p/m.json", "p/m.json"),
        ("AzureStore", "abfss://c@a.dfs.core.windows.net/p/m.json", "p/m.json"),
    ],
)
def test_a_gcs_or_adls_output_is_written_with_one_put(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, store_class: str, output: str, name: str
) -> None:
    from obstore.store import MemoryStore

    store = MemoryStore()
    monkeypatch.setattr(f"obstore.store.{store_class}", lambda *_, **__: store)  # pyright: ignore[reportUnknownLambdaType, reportUnknownArgumentType]  # a stubbed store
    assert generate(tmp_path, monkeypatch, "-o", output) == 0
    written = json.loads(bytes(store.get(name).bytes()))
    assert written["execution"]["base_args"][:3] == ["run", "--manifest", output]
    assert not (tmp_path / "gs:").exists()


ADLS = "{name: lake, type: adls, account: acct, container: cont, prefix: base}"
GCS = "{name: lake, type: gcs, bucket: b, prefix: base}"


@pytest.mark.parametrize(
    ("definition", "root"),
    [(ADLS, "abfss://cont@acct.dfs.core.windows.net"), (GCS, "gs://b")],
)
def test_manifest_resolves_adls_and_gcs_uris(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, definition: str, root: str
) -> None:
    config = f"""\
version: "0.3"
storages: {{default: lake, definitions: [{definition}]}}
domains: [{{name: d}}]
entities:
  - name: a
    domain: d
    source: {{format: csv, path: in/a.csv}}
    sink: {{accepted: {{format: parquet, path: out/a}}, archive: {{path: arch}}}}
    policy: {{severity: warn}}
    schema: {{columns: [{{name: id, type: int64}}]}}
report: {{path: rep}}
"""
    out = tmp_path / "m.json"
    assert generate(tmp_path, monkeypatch, "-o", str(out), config=config) == 0
    doc: dict[str, Any] = json.loads(out.read_text())
    entity = doc["entities"][0]
    assert entity["accepted_sink_uri"] == f"{root}/base/out/a"
    assert entity["source"]["uri"] == f"{root}/base/in/a.csv"
    assert entity["source"]["resolved"] is True
    assert doc["report_base_uri"] == f"{root}/base/rep"


def test_an_archive_is_recorded_on_the_source_storage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """As `floe run -c` writes it: a replay on the default storage failed after the sink had committed."""
    storages = "[{name: loc, type: local}, {name: lake, type: s3, bucket: b, region: r}]"
    config = f"""\
version: "0.3"
storages: {{default: lake, definitions: {storages}}}
domains: [{{name: d}}]
entities:
  - name: a
    domain: d
    source: {{format: csv, path: in, storage: loc}}
    sink: {{accepted: {{format: parquet, path: out, storage: loc}}, archive: {{path: arch}}}}
    policy: {{severity: warn}}
    schema: {{columns: [{{name: id, type: int64}}]}}
report: {{path: rep, storage: loc}}
"""
    (tmp_path / "in").mkdir()
    (tmp_path / "in/a.csv").write_text("id\n1\n")
    archive = manifest_of(tmp_path, monkeypatch, config)["entities"][0]["sinks"]["archive"]
    assert (archive["storage"], archive["uri"]) == ("loc", f"local://{tmp_path}/arch")
    outcome = floe.run_manifest(str(tmp_path / "manifest.json"))
    assert outcome.summary["run"]["status"] == "success"
    assert len(list((tmp_path / "arch").rglob("*.csv"))) == 1


def test_manifest_adls_uri_naming_another_container_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    config = CONFIG.replace("./in/a.csv", "abfss://other@acct.dfs.core.windows.net/a.csv")
    config = config.replace("domains:", f"storages: {{default: lake, definitions: [{ADLS}]}}\ndomains:")
    assert generate(tmp_path, monkeypatch, "-o", str(tmp_path / "m.json"), config=config) == 1
    assert "storage lake container or account mismatch" in capsys.readouterr().err


def test_s3_output_is_put_through_the_s3_client_and_baked_into_base_args(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    uri = "s3://b/dev/manifests/sales.json"
    client = S3Client("b", "us-east-1")
    sent: dict[str, Any] = {}
    client._client.meta.events.register(  # pyright: ignore[reportPrivateUsage]
        "provide-client-params.s3.PutObject",
        lambda params, **_: sent.update(params),  # pyright: ignore[reportUnknownLambdaType, reportUnknownArgumentType]  # botocore hooks are untyped
    )
    monkeypatch.setattr("floe.storage.resolve.S3Client", lambda _bucket: client)  # pyright: ignore[reportUnknownLambdaType, reportUnknownArgumentType]  # one stubbed client
    with Stubber(client._client) as stub:  # pyright: ignore[reportPrivateUsage]
        stub.add_response(  # pyright: ignore[reportUnknownMemberType]
            "put_object",
            {},
            {"Bucket": "b", "Key": "dev/manifests/sales.json", "Body": ANY},
        )
        assert generate(tmp_path, monkeypatch, "-o", uri) == 0
        stub.assert_no_pending_responses()
    assert capsys.readouterr().out == f"Manifest written: {uri}\n"
    manifest = json.loads(sent["Body"])
    assert manifest["execution"]["base_args"][:3] == ["run", "--manifest", uri]


def manifest_of(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, config: str) -> dict[str, Any]:
    out = tmp_path / "manifest.json"
    assert generate(tmp_path, monkeypatch, "-o", str(out), config=config) == 0
    return json.loads(out.read_text())


def test_s3_paths_resolve_under_bucket_and_prefix_and_registries_are_embedded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = CONFIG.replace(
        "domains:",
        "storages:\n  default: lake\n  definitions:\n"
        "    - {name: lake, type: s3, bucket: b, region: r, prefix: base}\n"
        "domains:",
    )
    manifest = manifest_of(tmp_path, monkeypatch, config)
    assert manifest["report_base_uri"] == "s3://b/base/./report"
    source = manifest["entities"][0]["source"]
    assert (source["storage"], source["uri"]) == ("lake", "s3://b/base/./in/a.csv")
    (definition,) = manifest["storages"]["definitions"]
    assert definition["fs_type"] == "s3"


def test_config_files_are_relative_to_the_root_and_hashed_into_the_checksum(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "domains" / "d").mkdir(parents=True)
    (tmp_path / "domains" / "d" / "_domain.yml").write_text("name: d\n")
    (tmp_path / "domains" / "d" / "a.yml").write_text(
        "domain: d\nname: a\nsource: {format: csv, path: in/a.csv}\n"
        "sink: {accepted: {format: parquet, path: out/a}}\n"
        "policy: {severity: warn}\nschema: {columns: [{name: id, type: string}]}\n"
    )
    config = "version: '0.3'\ninclude:\n  domains: ['domains/*/_domain.yml']\n"
    manifest = manifest_of(tmp_path, monkeypatch, config + "report: {path: ./report}\n")
    files = manifest["config_files"]
    assert [f["path"] for f in files] == [
        "config.yml",
        "domains/d/_domain.yml",
        "domains/d/a.yml",
    ]
    lines = "".join(f"{f['path']}\0{f['sha256']}\n" for f in files)
    digest = hashlib.sha256(lines.encode()).hexdigest()
    assert manifest["config_checksum"] == f"sha256:{digest}"


ENTITY = """\
  - name: {name}
    domain: {domain}
    source: {{format: csv, path: ./in/{name}.csv}}
    sink: {{accepted: {{format: parquet, path: ./out/{domain}/{name}}}}}
    policy: {{severity: warn}}
    schema: {{columns: [{{name: id, type: string}}]}}
"""
TWO_DOMAINS = (
    'version: "0.3"\ndomains: [{name: d1}, {name: d2}]\nentities:\n'
    + "".join(ENTITY.format(name=n, domain=d) for n, d in (("a", "d1"), ("a", "d2"), ("b", "d1")))
    + "report: {path: ./report}\n"
)


def names(manifest: dict[str, Any]) -> list[str]:
    return [e["name"] for e in manifest["entities"]]


def test_entities_select_by_id_then_name_and_fail_like_rust(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out = tmp_path / "m.json"
    args = ("-o", str(out), "--entities")
    assert generate(tmp_path, monkeypatch, *args, "d1.a,b", config=TWO_DOMAINS) == 0
    assert names(json.loads(out.read_text())) == ["d1.a", "d1.b"]
    assert generate(tmp_path, monkeypatch, *args, "a", config=TWO_DOMAINS) == 1
    assert "entity a is ambiguous; use one of: d1.a, d2.a" in capsys.readouterr().err
    assert generate(tmp_path, monkeypatch, *args, "x,b,y", config=TWO_DOMAINS) == 1
    assert "entities not found: x, y" in capsys.readouterr().err


def test_default_domain_and_resolved_uri_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    extra = ("--default-domain", "dd", "--manifest-path-mode", "resolved-uri")
    out = tmp_path / "m.json"
    config = CONFIG.replace("    domain: d\n", "")
    assert generate(tmp_path, monkeypatch, "-o", str(out), *extra, config=config) == 0
    entity = json.loads(out.read_text())["entities"][0]
    assert (entity["domain"], entity["asset_key"]) == ("dd", ["dd", "a"])
    assert entity["source"]["path"] == f"{tmp_path}/in/a.csv"


def test_image_runtime_rebases_the_config_uri_under_the_work_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FLOE_WORK_ROOT", "/data/")
    out = tmp_path / "m.json"
    argv = ("-o", str(out), "--runtime", "image")
    monkeypatch.chdir(tmp_path)
    (tmp_path / "config.yml").write_text(CONFIG)
    monkeypatch.setattr(sys, "argv", ["floe", "manifest", "generate", "-c", "./config.yml", *argv])
    assert main() == 0
    manifest = json.loads(out.read_text())
    assert manifest["runtime_env"] == "image"
    assert manifest["work_root"] == "/data/"
    assert manifest["config_uri"] == "local:///data/config.yml"


def test_floe_runtime_overrides_container_detection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FLOE_RUNTIME", " Image ")
    assert detect_runtime() == "image"
    monkeypatch.setenv("FLOE_RUNTIME", "cli")
    assert detect_runtime() == "cli"


def test_spec_version_is_the_floe_major_minor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`spec_version` is the Floe major.minor, and `floe.manifest.v1` is gone."""
    assert generate(tmp_path, monkeypatch, "-o", "-") == 0
    manifest: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert manifest["spec_version"] == ".".join(__version__.split(".")[:2])
    root = Path(__file__).resolve().parents[2]
    schema = json.loads((root / "orchestrators/schemas/floe.manifest.schema.json").read_text())
    assert set(manifest) <= set(schema["properties"])
    assert set(schema["required"]) <= set(manifest)
    pattern = schema["properties"]["spec_version"]["pattern"]
    assert re.fullmatch(pattern, manifest["spec_version"])


TAIL = (
    "sink: {accepted: {format: parquet, path: ./out}}, policy: {severity: warn}, "
    "schema: {columns: [{name: id, type: string}]}"
)
D20_PROJECT = f"""\
version: "0.3"
metadata: {{project: sales, owner: data-team, tags: [bronze]}}
sources:
  - {{name: crm, format: csv, path: "./in/crm/{{{{resource}}}}.csv"}}
lineage: {{url: "http://ol", namespace: floe, api_key: "${{OL_API_KEY}}"}}
domains: [{{name: d}}]
entities:
  - {{name: orders, domain: d, source: {{ref: crm}}, {TAIL}}}
  - {{name: clients, domain: d, source: {{ref: crm, resource: customers}}, {TAIL}}}
  - {{name: inline, domain: d, source: {{format: csv, path: ./in/x.csv}}, {TAIL}}}
report: {{path: ./report}}
"""


def test_d20_manifest_holds_the_sources_index_metadata_and_no_host_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("FLOE_WORK_ROOT", raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "config.yml").write_text(D20_PROJECT)
    argv = ["floe", "manifest", "generate", "-c", "config.yml", "-o", "-"]
    monkeypatch.setattr(sys, "argv", [*argv, "--runtime", "image"])
    assert main() == 0
    text = capsys.readouterr().out
    manifest: dict[str, Any] = json.loads(text)
    assert str(tmp_path) not in text
    assert manifest["report_base_uri"] == "local:///work/report"
    assert manifest["lineage"]["api_key"] == "${OL_API_KEY}"
    assert manifest["metadata"] == {
        "project": "sales",
        "owner": "data-team",
        "tags": ["bronze"],
    }
    assert manifest["sources"] == [
        {
            "name": "crm",
            "format": "csv",
            "uri": "local:///work/in/crm",
            "entities": ["d.clients", "d.orders"],
        }
    ]
    uris = {e["name"]: e["source"]["uri"] for e in manifest["entities"]}
    assert uris["d.orders"] == "local:///work/in/crm/orders.csv"
    assert uris["d.inline"] == "local:///work/in/x.csv"
    root = Path(__file__).resolve().parents[2]
    schema = json.loads((root / "orchestrators/schemas/floe.manifest.schema.json").read_text())
    assert set(manifest) <= set(schema["properties"])


def test_d20_sources_uri_is_null_when_consumers_share_no_location(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = D20_PROJECT.replace(
        "domains:",
        "storages:\n  default: fs\n  definitions:\n"
        "    - {name: fs, type: local}\n"
        "    - {name: lake, type: s3, bucket: b, region: r}\n"
        "domains:",
        1,
    ).replace("{ref: crm, resource: customers}", "{ref: crm, storage: lake}")
    (crm,) = manifest_of(tmp_path, monkeypatch, config)["sources"]
    assert (crm["name"], crm["uri"]) == ("crm", None)


PROFILE = """\
apiVersion: floe/v1
kind: EnvironmentProfile
metadata: {name: prod}
storages:
  default: lake
  definitions:
    - {name: lake, type: s3, bucket: prod-bucket, region: r}
"""


def test_profile_storages_shape_the_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`-p` applies the profile as `floe run -p` does, and records it like Rust 0.7."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "prod.yml").write_text(PROFILE)
    args = ("-o", "-", "--runtime", "image", "-p", "prod.yml")
    assert generate(tmp_path, monkeypatch, *args) == 0
    manifest: dict[str, Any] = json.loads(capsys.readouterr().out)
    source = manifest["entities"][0]["source"]
    assert (source["storage"], source["uri"]) == ("lake", "s3://prod-bucket/./in/a.csv")
    assert manifest["profile_uri"] == "local:///work/prod.yml"
    checksum = hashlib.sha256(PROFILE.encode()).hexdigest()
    assert manifest["profile_checksum"] == f"sha256:{checksum}"
    assert generate(tmp_path, monkeypatch, "-o", "-") == 0
    assert "profile_uri" not in json.loads(capsys.readouterr().out)


_NULLS = dict.fromkeys(
    [
        "command",
        "args",
        "timeout_seconds",
        "ttl_seconds_after_finished",
        "poll_interval_seconds",
        "secrets",
        "image",
        "namespace",
        "service_account",
        "resources",
        "env",
        "workspace_url",
        "existing_cluster_id",
        "config_uri",
        "python_file_uri",
        "job_name",
        "auth",
        "env_parameters",
    ]
)
# Recorded from the Rust 0.7.0 release binary: `floe manifest generate -c config.yml -p <profile>`.
K8S = """\
apiVersion: floe/v1
kind: EnvironmentProfile
metadata: {name: prod}
execution:
  runner:
    type: kubernetes_job
    image: registry/floe:0.8
    namespace: floe-prod
    command: floe
    args: [run, -c, /config/config.yml]
    timeout_seconds: 3600
    env: {Z_LAST: z, A_FIRST: a}
    resources: {memory_mb: 512}
    secrets:
      - {key: password, name: DB_PASSWORD, secret_name: floe-db}
  orchestration: {strategy: parallel, max_concurrent_entities: 4}
"""
RUST_K8S = {
    "orchestration": {"max_concurrent_entities": 4, "strategy": "parallel"},
    "runner": _NULLS
    | {
        "type": "kubernetes_job",
        "command": "floe",
        "args": ["run", "-c", "/config/config.yml"],
        "timeout_seconds": 3600,
        "secrets": [{"name": "DB_PASSWORD", "secret_name": "floe-db", "key": "password"}],
        "image": "registry/floe:0.8",
        "namespace": "floe-prod",
        "resources": {"cpu": None, "memory_mb": 512},
        "env": {"A_FIRST": "a", "Z_LAST": "z"},
    },
}
DBX = """\
apiVersion: floe/v1
kind: EnvironmentProfile
metadata: {name: prod}
execution:
  runner:
    type: databricks_job
    workspace_url: https://adb.example.net
    existing_cluster_id: c-1
    config_uri: dbfs:/floe/prod.yml
    python_file_uri: dbfs:/floe/entry.py
    auth: {service_principal_oauth_ref: sp}
    env_parameters: {B: b, A: a}
    image: ignored
  orchestration: {}
"""
RUST_DBX = {
    "orchestration": {},
    "runner": _NULLS
    | {
        "type": "databricks_job",
        "workspace_url": "https://adb.example.net",
        "existing_cluster_id": "c-1",
        "config_uri": "dbfs:/floe/prod.yml",
        "python_file_uri": "dbfs:/floe/entry.py",
        "job_name": "floe-{domain}-{env}",
        "auth": {"service_principal_oauth_ref": "sp"},
        "env_parameters": {"A": "a", "B": "b"},
    },
}


@pytest.mark.parametrize(("profile", "rust"), [(K8S, RUST_K8S), (DBX, RUST_DBX)])
def test_profile_execution_shapes_the_runner_and_orchestration(
    profile: str,
    rust: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """`-p` compiles the profile's `execution` block as Rust 0.7 does."""
    (tmp_path / "prod.yml").write_text(profile)
    argv = ("-o", "-", "-p", str(tmp_path / "prod.yml"))
    assert generate(tmp_path, monkeypatch, *argv) == 0
    manifest: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert manifest["execution"]["orchestration"] == rust["orchestration"]
    runner = {"type": rust["runner"]["type"]} | rust["runner"]  # `type` comes first
    runners = {"default": "default", "definitions": {"default": runner}}
    assert json.dumps(manifest["runners"]) == json.dumps(runners)  # key order too


def test_profile_runner_command_may_be_a_list(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The manifest and the connectors take a list; the profile took only a string."""
    profile = K8S.replace("    command: floe\n", "    command: [olf-floe-job, --]\n")
    (tmp_path / "prod.yml").write_text(profile)
    assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / "prod.yml")) == 0
    runner = json.loads(capsys.readouterr().out)["runners"]["definitions"]["default"]
    assert runner["command"] == ["olf-floe-job", "--"]


def test_580_domain_scope_fields_ride_the_k8s_runner_only_when_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    profile = K8S.replace(
        "    resources: {memory_mb: 512}\n",
        "    resources: {memory_mb: 512, memory_limit_mb: 1024}\n"
        "    job_scope: domain\n"
        "    domain_resources: {sales: {cpu: '2', cpu_limit: '4', memory_mb: 4096}}\n",
    )
    (tmp_path / "prod.yml").write_text(profile)
    assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / "prod.yml")) == 0
    runner = json.loads(capsys.readouterr().out)["runners"]["definitions"]["default"]
    assert runner["job_scope"] == "domain"
    assert runner["resources"] == {
        "cpu": None,
        "memory_mb": 512,
        "memory_limit_mb": 1024,
    }
    assert runner["domain_resources"] == {"sales": {"cpu": "2", "memory_mb": 4096, "cpu_limit": "4"}}


def test_580_one_config_compiles_per_environment_domain_resources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def runner_for(env: str, memory_mb: int) -> dict[str, Any]:
        profile = K8S.replace("name: prod", f"name: {env}").replace(
            "    command",
            f"    job_scope: domain\n    domain_resources: {{sales: {{memory_mb: {memory_mb}}}}}\n    command",
        )
        (tmp_path / f"{env}.yml").write_text(profile)
        assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / f"{env}.yml")) == 0
        return json.loads(capsys.readouterr().out)["runners"]["definitions"]["default"]

    assert runner_for("dev", 1024)["domain_resources"] == {"sales": {"cpu": None, "memory_mb": 1024}}
    assert runner_for("prod", 8192)["domain_resources"] == {"sales": {"cpu": None, "memory_mb": 8192}}


@pytest.mark.parametrize(
    ("setting", "where"),
    [
        ("resources: {memory_limit_mb: 0}", "profile.execution.runner.resources"),
        (
            "domain_resources: {sales: {memory_limit_mb: 0}}",
            "profile.execution.runner.domain_resources.sales",
        ),
    ],
)
def test_580_a_zero_memory_limit_is_rejected(
    setting: str,
    where: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    profile = K8S.replace("    resources: {memory_mb: 512}\n", f"    {setting}\n")
    (tmp_path / "prod.yml").write_text(profile)
    assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / "prod.yml")) != 0
    assert f"{where}.memory_limit_mb: must be >= 1" in capsys.readouterr().err


def test_job_resources_ride_the_k8s_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    profile = K8S.replace(
        "    command",
        "    job_resources: {silver_maintenance: {cpu: '4', memory_mb: 8192}}\n    command",
    )
    (tmp_path / "prod.yml").write_text(profile)
    assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / "prod.yml")) == 0
    runner = json.loads(capsys.readouterr().out)["runners"]["definitions"]["default"]
    assert runner["job_resources"] == {"silver_maintenance": {"cpu": "4", "memory_mb": 8192}}


def test_job_resources_must_be_an_object(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "prod.yml").write_text(
        K8S.replace("    command", "    job_resources: [silver_maintenance]\n    command")
    )
    assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / "prod.yml")) != 0
    assert capsys.readouterr().err == ("Error: expected map at profile.execution.runner.job_resources\n")


def test_580_a_zero_per_domain_memory_request_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    profile = K8S.replace(
        "    resources: {memory_mb: 512}\n",
        "    domain_resources: {sales: {memory_mb: 0}}\n",
    )
    (tmp_path / "prod.yml").write_text(profile)
    assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / "prod.yml")) != 0
    assert "domain_resources.sales.memory_mb: must be >= 1" in capsys.readouterr().err


def test_580_job_scope_must_be_entity_or_domain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "prod.yml").write_text(K8S.replace("    command", "    job_scope: all\n    command"))
    assert generate(tmp_path, monkeypatch, "-o", "-", "-p", str(tmp_path / "prod.yml")) != 0
    assert 'job_scope: expected "entity" or "domain", got "all"' in capsys.readouterr().err


K8S_POD_OPTIONS: dict[str, Any] = {
    "labels": {"olf.io/flow": "ingest"},
    "annotations": {"team": "data"},
    "image_pull_policy": "IfNotPresent",
    "security_context": {
        "runAsNonRoot": True,
        "runAsUser": 1000,
        "capabilities": {"drop": ["ALL"]},
    },
    "node_selector": {"pool": "batch"},
    "tolerations": [{"key": "batch", "operator": "Exists", "effect": "NoSchedule"}],
    "backoff_limit": 2,
    "env_from": [{"secretRef": {"name": "floe-env"}}],
}


def k8s_runner(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    setting: str,
) -> dict[str, Any]:
    (tmp_path / "prod.yml").write_text(K8S.replace("    command", f"    {setting}\n    command"))
    argv = ("-o", "-", "-p", str(tmp_path / "prod.yml"))
    assert generate(tmp_path, monkeypatch, *argv) == 0
    return json.loads(capsys.readouterr().out)["runners"]["definitions"]["default"]


def test_1023_pod_options_ride_the_k8s_runner_only_when_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    unset = k8s_runner(tmp_path, monkeypatch, capsys, "poll_interval_seconds: 5")
    assert not K8S_POD_OPTIONS.keys() & unset.keys()
    # a YAML flow mapping is valid JSON
    settings = "\n    ".join(f"{k}: {json.dumps(v)}" for k, v in K8S_POD_OPTIONS.items())
    runner = k8s_runner(tmp_path, monkeypatch, capsys, settings)
    assert {k: runner[k] for k in K8S_POD_OPTIONS} == K8S_POD_OPTIONS


@pytest.mark.parametrize(
    "setting",
    [
        "security_context: {seccompProfile: {type: RuntimeDefault}}",
        "tolerations: [{key: batch, operator: Exists, effect: NoSchedule}]",
        "labels: {a: 1}",  # the orchestrator validates the pod options, not the core
        "backoff_limit: two",
    ],
)
def test_1065_a_k8s_pod_option_reaches_the_manifest_as_written(
    setting: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    key, _, value = setting.partition(": ")
    runner = k8s_runner(tmp_path, monkeypatch, capsys, setting)
    assert runner[key] == yaml.safe_load(value)


@pytest.mark.parametrize(
    ("kind", "setting", "message"),
    [
        (
            "kubernetes_job",
            "security_context: {capabilities: {1: a}}",
            "expected string key at profile.execution.runner.security_context.capabilities",
        ),
        (
            "kubernetes_job",
            "tolerations: [{1: a}]",
            "expected string key at profile.execution.runner.tolerations[]",
        ),
        (
            "kubernetes_job",
            "security_context: {runAsUser: .inf}",
            "profile.execution.runner.security_context.runAsUser must be a finite number",
        ),
        (
            "kubernetes_job",
            "tolerations: [{tolerationSeconds: .nan}]",
            "profile.execution.runner.tolerations[].tolerationSeconds must be a finite number",
        ),
        (
            "databricks_job",
            "priority_class_name: p",
            "unknown field profile.execution.runner.priority_class_name",
        ),
        (
            "local",
            "priority_class_name: p",
            "unknown field profile.execution.runner.priority_class_name",
        ),
    ],
)
def test_1065_a_pod_option_json_cannot_carry_is_rejected(
    kind: str,
    setting: str,
    message: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Only a kubernetes_job passes its other keys through, and only with string mapping keys."""
    profile = K8S.replace("type: kubernetes_job", f"type: {kind}")
    (tmp_path / "prod.yml").write_text(profile.replace("    command", f"    {setting}\n    command"))
    argv = ("-o", "-", "-p", str(tmp_path / "prod.yml"))
    assert generate(tmp_path, monkeypatch, *argv) != 0
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    "profile",
    [
        K8S.replace("type: kubernetes_job", "type: local"),
        DBX,
    ],
    ids=["local", "databricks_job"],
)
def test_1065_a_non_k8s_runner_still_accepts_and_drops_the_legacy_pod_keys(
    profile: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A profile copied from a kubernetes_job keeps loading; the manifest omits its pod options."""
    settings = "\n    ".join(f"{k}: {json.dumps(v)}" for k, v in K8S_POD_OPTIONS.items())
    (tmp_path / "prod.yml").write_text(profile.replace("    image:", f"    {settings}\n    image:", 1))
    argv = ("-o", "-", "-p", str(tmp_path / "prod.yml"))
    assert generate(tmp_path, monkeypatch, *argv) == 0
    runners = json.loads(capsys.readouterr().out)["runners"]["definitions"]
    assert not any(K8S_POD_OPTIONS.keys() & r.keys() for r in runners.values())


def test_d28_the_entity_source_carries_its_partitioning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = D20_PROJECT.replace(
        "source: {format: csv, path: ./in/x.csv}",
        'source: {format: csv, path: ./in, partitioning: {pattern: "{yyyy}/{MM}/{dd}", date_column: day}}',
    )
    entities = {e["name"]: e for e in manifest_of(tmp_path, monkeypatch, config)["entities"]}
    assert entities["d.inline"]["source"]["partitioning"] == {
        "batch_column": None,
        "date_column": "day",
        "lookback_days": 1,
        "pattern": "{yyyy}/{MM}/{dd}",
    }
    assert "partitioning" not in entities["d.orders"]["source"]
    root = Path(__file__).resolve().parents[2]
    schema = json.loads((root / "orchestrators/schemas/floe.manifest.schema.json").read_text())
    source = schema["properties"]["entities"]["items"]["properties"]["source"]
    assert set(entities["d.inline"]["source"]) <= set(source["properties"])


def test_build_manifest_returns_what_manifest_generate_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The public API and `manifest generate -o -` build the same manifest."""
    import floe

    (tmp_path / "prod.yml").write_text(K8S)
    monkeypatch.chdir(tmp_path)  # `-c`/`-p` as typed, relative, land in the manifest
    argv = ("-o", "-", "-p", "prod.yml", "--deterministic", "--entities", "a")
    (tmp_path / "config.yml").write_text(CONFIG)
    monkeypatch.setattr(sys, "argv", ["floe", "manifest", "generate", "-c", "config.yml", *argv])
    assert main() == 0
    generated = json.loads(capsys.readouterr().out)
    assert floe.build_manifest("config.yml", "prod.yml", entities=["a"]) == generated


def test_named_runners_inherit_and_entity_overrides_domain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    profile = K8S.replace(
        "  orchestration:",
        "  runners:\n    large: {resources: {memory_limit_mb: 4096}}\n  orchestration:",
    )
    (tmp_path / "prod.yml").write_text(profile)
    from floe.config.profile import parse_profile

    assert parse_profile(tmp_path / "prod.yml").name == "prod"
    config = CONFIG.replace("domains: [{name: d}]", "domains: [{name: d, runner: large}]")
    assert (
        generate(
            tmp_path,
            monkeypatch,
            "-o",
            "-",
            "-p",
            str(tmp_path / "prod.yml"),
            config=config,
        )
        == 0
    )
    manifest = json.loads(capsys.readouterr().out)
    assert manifest["entities"][0]["runner"] == "large"
    large = manifest["runners"]["definitions"]["large"]
    assert large["image"] == "registry/floe:0.8"
    assert large["resources"] == {
        "cpu": None,
        "memory_mb": 512,
        "memory_limit_mb": 4096,
    }
    config = config.replace("    domain: d\n", "    domain: d\n    runner: default\n")
    assert (
        generate(
            tmp_path,
            monkeypatch,
            "-o",
            "-",
            "-p",
            str(tmp_path / "prod.yml"),
            config=config,
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["entities"][0]["runner"] == "default"
    config = config.replace("runner: default", "runner: missing")
    assert (
        generate(
            tmp_path,
            monkeypatch,
            "-o",
            "-",
            "-p",
            str(tmp_path / "prod.yml"),
            config=config,
        )
        == 1
    )
    assert "available: default, large" in capsys.readouterr().err


def test_named_runner_from_included_domain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    domain = tmp_path / "domains" / "d"
    domain.mkdir(parents=True)
    (domain / "_domain.yml").write_text("name: d\nrunner: large\n")
    (domain / "a.yml").write_text(
        "name: a\nsource: {format: csv, path: in/a.csv}\n"
        "sink: {accepted: {format: parquet, path: out/a}}\n"
        "policy: {severity: warn}\nschema: {columns: [{name: id, type: string}]}\n"
    )
    (tmp_path / "prod.yml").write_text(
        K8S.replace(
            "  orchestration:",
            "  runners: {large: {resources: {memory_mb: 4096}}}\n  orchestration:",
        )
    )
    config = "version: '0.3'\ninclude: {domains: ['domains/*/_domain.yml']}\nreport: {path: ./report}\n"
    assert (
        generate(
            tmp_path,
            monkeypatch,
            "-o",
            "-",
            "-p",
            str(tmp_path / "prod.yml"),
            config=config,
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["entities"][0]["runner"] == "large"


def test_named_runner_without_a_profile_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    config = CONFIG.replace("    domain: d\n", "    domain: d\n    runner: large\n")
    assert generate(tmp_path, monkeypatch, "-o", "-", config=config) == 1
    assert "available: local" in capsys.readouterr().err


def test_profile_constructor_preserves_positional_orchestration() -> None:
    from floe import ProfileConfig

    profile = ProfileConfig("prod", {}, {}, None, None, None, {"strategy": "parallel"})
    assert profile.orchestration == {"strategy": "parallel"}
    assert profile.runners is None


UNITY_CONFIG = CONFIG.replace(
    "report:",
    "storages: {default: s, definitions: [{name: s, type: s3, bucket: b, region: r}]}\n"
    "catalogs: {default: u, definitions: [{name: u, type: unity, host: 'https://h', catalog: c, schema: s, token: '${DATABRICKS_TOKEN}', create_schema_if_missing: false}]}\n"
    "report:",
).replace(
    "sink: {accepted: {format: parquet, path: ./out/a}}",
    "sink: {accepted: {format: delta, path: out/a, delta: {schema: s, table: a}}}",
)


def test_1394_unity_catalog_and_delta_round_trip_and_validate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from jsonschema import Draft202012Validator

    from floe.config.profile import load_project
    from floe.manifest_run import load_manifest

    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-expanded-secret")
    manifest = manifest_of(tmp_path, monkeypatch, UNITY_CONFIG)
    assert manifest["entities"][0]["sinks"]["accepted"]["delta"] == {"schema": "s", "table": "a"}
    schema = Path(__file__).parents[2] / "orchestrators/schemas/floe.manifest.schema.json"
    Draft202012Validator(json.loads(schema.read_text())).validate(manifest)  # pyright: ignore[reportUnknownMemberType] -- jsonschema ships no types
    _, root = load_project(tmp_path / "config.yml", None)
    replayed, [back], _ = load_manifest(tmp_path / "manifest.json")
    catalogs = replayed.catalogs
    assert back.sink.accepted.delta == root.entities[0].sink.accepted.delta
    assert back.sink.accepted.delta is not None
    assert catalogs is not None and root.catalogs is not None
    assert catalogs.definitions == root.catalogs.definitions
    token = catalogs.definitions[0].token
    assert token is not None and token.get_secret_value() == "${DATABRICKS_TOKEN}"


def test_1394_manifest_never_carries_the_expanded_token(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-expanded-secret")
    generate(tmp_path, monkeypatch, "-o", str(tmp_path / "m.json"), config=UNITY_CONFIG)
    text = (tmp_path / "m.json").read_text()
    assert "dapi-expanded-secret" not in text
    assert "${DATABRICKS_TOKEN}" in text


def test_1394_manifest_without_unity_carries_no_delta_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    manifest = manifest_of(tmp_path, monkeypatch, CONFIG)
    assert "delta" not in manifest["entities"][0]["sinks"]["accepted"]
    assert "catalogs" not in manifest


def with_rule_severity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Config parsing of `rule_severity` is done elsewhere: set it on the loaded models."""
    from floe.config.profile import load_project

    def patched(path: Any, profile: Any) -> Any:
        real, root = load_project(path, profile)
        entity = root.entities[0]
        column = entity.schema_.columns[0].model_copy(update={"rule_severity": {"not_null": "warn"}, "nullable": False})
        schema = entity.schema_.model_copy(update={"columns": [column]})
        policy = entity.policy.model_copy(update={"rule_severity": {"unique": "warn", "cast_error": "warn"}})
        entity = entity.model_copy(update={"schema_": schema, "policy": policy})
        return real, root.model_copy(update={"entities": [entity]})

    monkeypatch.setattr(floe, "load_project", patched)


def test_1358_rule_severity_round_trips_and_validates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from jsonschema import Draft202012Validator

    from floe.manifest_run import load_manifest

    with_rule_severity(monkeypatch)
    manifest = manifest_of(tmp_path, monkeypatch, CONFIG)
    entity = manifest["entities"][0]
    assert entity["policy_rule_severity"] == {"cast_error": "warn", "unique": "warn"}
    assert entity["schema"]["columns"][0]["rule_severity"] == {"not_null": "warn"}
    schema = Path(__file__).parents[2] / "orchestrators/schemas/floe.manifest.schema.json"
    Draft202012Validator(json.loads(schema.read_text())).validate(manifest)  # pyright: ignore[reportUnknownMemberType] -- jsonschema ships no types
    _, [back], _ = load_manifest(tmp_path / "manifest.json")
    assert back.policy.rule_severity == {"cast_error": "warn", "unique": "warn"}
    assert back.schema_.columns[0].rule_severity == {"not_null": "warn"}


def test_1358_manifest_without_overrides_carries_neither_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    entity = manifest_of(tmp_path, monkeypatch, CONFIG)["entities"][0]
    assert "policy_rule_severity" not in entity
    assert "rule_severity" not in entity["schema"]["columns"][0]


@pytest.mark.parametrize("where", ["policy", "column"])
def test_1358_invalid_level_is_refused_on_read_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    from floe.errors import FloeConfigError
    from floe.manifest_run import load_manifest

    with_rule_severity(monkeypatch)
    manifest = manifest_of(tmp_path, monkeypatch, CONFIG)
    entity = manifest["entities"][0]
    if where == "policy":
        entity["policy_rule_severity"]["unique"] = "explode"
    else:
        entity["schema"]["columns"][0]["rule_severity"]["not_null"] = "explode"
    (tmp_path / "bad.json").write_text(json.dumps(manifest))
    with pytest.raises(FloeConfigError) as e:
        load_manifest(tmp_path / "bad.json")
    assert e.value.code == "config_invalid_value"


def test_1410_min_rows_per_file_round_trips_and_validates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from jsonschema import Draft202012Validator

    from floe.manifest_run import load_manifest

    config = CONFIG.replace("policy: {severity: warn}", "policy: {severity: warn, min_rows_per_file: 2}")
    manifest = manifest_of(tmp_path, monkeypatch, config)
    assert manifest["entities"][0]["policy_min_rows_per_file"] == 2
    schema = Path(__file__).parents[2] / "orchestrators/schemas/floe.manifest.schema.json"
    Draft202012Validator(json.loads(schema.read_text())).validate(manifest)  # pyright: ignore[reportUnknownMemberType] -- jsonschema ships no types
    _, [back], _ = load_manifest(tmp_path / "manifest.json")
    assert back.policy.min_rows_per_file == 2
    assert "policy_min_rows_per_file" not in manifest_of(tmp_path, monkeypatch, CONFIG)["entities"][0]


@pytest.mark.parametrize("bad", [0, "many"])
def test_1410_invalid_min_rows_per_file_is_refused_on_read_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad: object
) -> None:
    from floe.errors import FloeConfigError
    from floe.manifest_run import load_manifest

    config = CONFIG.replace("policy: {severity: warn}", "policy: {severity: warn, min_rows_per_file: 2}")
    manifest = manifest_of(tmp_path, monkeypatch, config)
    manifest["entities"][0]["policy_min_rows_per_file"] = bad
    (tmp_path / "bad.json").write_text(json.dumps(manifest))
    with pytest.raises(FloeConfigError) as e:
        load_manifest(tmp_path / "bad.json")
    assert e.value.code == "config_invalid_value"


VALUE_KEYS = (
    {
        "allowed_values": ["a", "b"],
        "pattern": "[a-z]",
        "min_length": 1,
        "max_length": 2,
    },
    {"min": 0, "max": "99.5"},
)


def test_1404_value_checks_round_trip_and_validate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from jsonschema import Draft202012Validator

    from floe.manifest_run import load_manifest

    columns = "- {name: email, type: string, allowed_values: [a, b], pattern: '[a-z]', min_length: 1, max_length: 2}\n        - {name: score, type: float64, min: 0, max: '99.5'}"
    config = CONFIG.replace("- {name: email, type: string}", columns)
    manifest = manifest_of(tmp_path, monkeypatch, config)
    written = manifest["entities"][0]["schema"]["columns"]
    _, [back], _ = load_manifest(tmp_path / "manifest.json")
    for i, keys in enumerate(VALUE_KEYS):
        assert {k: written[i][k] for k in keys} == keys
        assert {k: getattr(back.schema_.columns[i], k) for k in keys} == keys
    schema = Path(__file__).parents[2] / "orchestrators/schemas/floe.manifest.schema.json"
    Draft202012Validator(json.loads(schema.read_text())).validate(manifest)  # pyright: ignore[reportUnknownMemberType] -- jsonschema ships no types


def test_1404_manifest_without_value_checks_carries_none_of_the_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    column = manifest_of(tmp_path, monkeypatch, CONFIG)["entities"][0]["schema"]["columns"][0]
    assert column.keys() == {"name", "column_type"}


CHECKS = [
    {"left": "id", "op": "ge", "right": "id", "name": "a", "severity": "warn"},
    {
        "left": "id",
        "op": "eq",
        "value": 0,
        "name": "b",
        "when": {"left": "id", "op": "not_null"},
    },
]


def test_1406_predicates_round_trip_and_validate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from jsonschema import Draft202012Validator

    from floe.errors import FloeConfigError
    from floe.manifest_run import load_manifest

    columns = "        - {name: email, type: string}\n"
    config = CONFIG.replace(
        columns, f"{columns}        - {{name: id, type: int64}}\n      checks: {json.dumps(CHECKS)}\n"
    )
    manifest = manifest_of(tmp_path, monkeypatch, config)
    assert manifest["entities"][0]["schema"]["checks"] == CHECKS
    schema = Path(__file__).parents[2] / "orchestrators/schemas/floe.manifest.schema.json"
    Draft202012Validator(json.loads(schema.read_text())).validate(manifest)  # pyright: ignore[reportUnknownMemberType] -- jsonschema ships no types
    _, [back], _ = load_manifest(tmp_path / "manifest.json")
    assert [c.model_dump(exclude_none=True) for c in back.schema_.checks or []] == CHECKS
    manifest["entities"][0]["schema"]["checks"][0]["op"] = ">="
    (tmp_path / "bad.json").write_text(json.dumps(manifest))
    with pytest.raises(FloeConfigError) as e:
        load_manifest(tmp_path / "bad.json")
    assert e.value.code == "config_invalid_value"


def test_1406_manifest_without_predicates_carries_no_checks_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert "checks" not in manifest_of(tmp_path, monkeypatch, CONFIG)["entities"][0]["schema"]


REST_CATALOG = (
    "catalogs: {default: r, definitions: [{name: r, type: rest, uri: 'http://cat', warehouse: wh, credential: '%s'}]}\n"
)
LINEAGE = "lineage: {url: 'http://ol', namespace: floe, api_key: '%s'}\n"


@pytest.mark.parametrize(
    ("block", "message"),
    [
        (
            LINEAGE % "{{OL_KEY}}",
            "lineage.api_key: a manifest never carries secrets, so a literal api_key cannot be written to it; set it to a ${ENV_VAR} reference",
        ),
        (
            LINEAGE % "${NOT-AN-IDENTIFIER}",
            "lineage.api_key: a manifest never carries secrets, so a literal api_key cannot be written to it; set it to a ${ENV_VAR} reference",
        ),
        (
            REST_CATALOG % "token:${A:B}",
            "catalogs.definitions[name=r].credential: a manifest never carries secrets, so a literal credential cannot be written to it; set its secret to a ${ENV_VAR} reference",
        ),
        (
            REST_CATALOG % "client_credentials:${ID:${SECRET}",
            "catalogs.definitions[name=r].credential: a manifest never carries secrets, so a literal credential cannot be written to it; set its secret to a ${ENV_VAR} reference",
        ),
        (
            REST_CATALOG % "token:s3cr3t",
            "catalogs.definitions[name=r].credential: a manifest never carries secrets, so a literal credential cannot be written to it; set its secret to a ${ENV_VAR} reference",
        ),
        (
            REST_CATALOG % "client_credentials:id:{{SECRET}}",
            "catalogs.definitions[name=r].credential has an unfilled placeholder ({{VAR}} is filled only in the fields listed in docs/guides/variables.md)",
        ),
        (
            REST_CATALOG % "client_credentials:my-client:literal-secret:${TAIL}",
            "catalogs.definitions[name=r].credential: a manifest never carries secrets, so a literal credential cannot be written to it; set its secret to a ${ENV_VAR} reference",
        ),
        (
            REST_CATALOG % "literal-secret:${TAIL}:${MORE}",
            "catalogs.definitions[name=r].credential: a manifest never carries secrets, so a literal credential cannot be written to it; set its secret to a ${ENV_VAR} reference",
        ),
        (
            "catalogs: {default: u, definitions: [{name: u, type: unity, host: 'https://h', catalog: c, schema: s, token: dapi-s3cr3t}]}\n",
            "catalogs.definitions[name=u].token: a manifest never carries secrets, so a literal token cannot be written to it; set it to a ${ENV_VAR} reference",
        ),
    ],
)
def test_a_literal_secret_never_reaches_the_manifest(
    block: str,
    message: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A profile variable templated into a secret field would otherwise land in the manifest in clear."""
    base = UNITY_CONFIG if "unity" in block else CONFIG
    if "unity" in block:
        base = re.sub(r"catalogs: .*\n", "", base)
    config = base.replace("report:", block + "report:").replace(
        "domains:", "env: {vars: {OL_KEY: s3cr3t, SECRET: s3cr3t}}\ndomains:"
    )
    out = tmp_path / "m.json"
    assert generate(tmp_path, monkeypatch, "-o", str(out), config=config) == 1
    assert capsys.readouterr().err == f"Error: {message}\n"
    assert not out.exists()


@pytest.mark.parametrize(
    "block",
    [
        LINEAGE % "${OL_API_KEY}",
        LINEAGE % "",
        LINEAGE % "  ",
        REST_CATALOG % "client_credentials:${ID}:${SECRET}",
        REST_CATALOG % "client_credentials:my-client:${SECRET}",
        REST_CATALOG % "token:${PAT}",
    ],
)
def test_an_env_reference_secret_is_written_as_typed(
    block: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_of(tmp_path, monkeypatch, CONFIG.replace("report:", block + "report:"))
    typed = block.split("'")[-2]
    written = (
        manifest["lineage"]["api_key"]
        if "lineage" in block
        else manifest["catalogs"]["definitions"][0]["type_config"]["credential"]
    )
    assert written == typed


def test_a_profile_lineage_value_around_placeholders_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Only one whole `{{VAR}}` is an untemplated placeholder; text around or between two is a literal."""
    profile = "apiVersion: floe/v1\nkind: EnvironmentProfile\nmetadata: {name: p}\n"
    (tmp_path / "p.yml").write_text(profile + LINEAGE % "{{A}}literal-secret{{B}}")
    argv = ("-o", "-", "-p", str(tmp_path / "p.yml"))
    assert generate(tmp_path, monkeypatch, *argv) == 1
    assert capsys.readouterr().err.startswith("Error: lineage.api_key: a manifest never carries secrets")


def test_the_plain_http_opt_in_is_written_only_when_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    profile = "apiVersion: floe/v1\nkind: EnvironmentProfile\nmetadata: {name: p}\n"
    argv = ("-o", "-", "-p", str(tmp_path / "p.yml"))
    for extra, expected in (("", None), (", allow_plain_http_api_key: true", True)):
        text = LINEAGE % "${OL_API_KEY}"
        (tmp_path / "p.yml").write_text(profile + text.replace("}\n", extra + "}\n"))
        assert generate(tmp_path, monkeypatch, *argv) == 0
        lineage = json.loads(capsys.readouterr().out)["lineage"]
        assert lineage.get("allow_plain_http_api_key") is expected


def test_a_profile_lineage_placeholder_is_no_secret_and_is_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A profile's `lineage` block is not templated; the run treats `{{VAR}}` as no key."""
    profile = "apiVersion: floe/v1\nkind: EnvironmentProfile\nmetadata: {name: p}\n"
    (tmp_path / "p.yml").write_text(profile + LINEAGE % "{{OPENLINEAGE_API_KEY}}")
    argv = ("-o", "-", "-p", str(tmp_path / "p.yml"))
    assert generate(tmp_path, monkeypatch, *argv) == 0
    manifest = json.loads(capsys.readouterr().out)
    assert manifest["lineage"]["api_key"] == "{{OPENLINEAGE_API_KEY}}"
