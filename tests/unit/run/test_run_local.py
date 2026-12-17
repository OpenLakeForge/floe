"""`floe run --local`: the rewrite of the resolved entities (#1512)."""

from pathlib import Path

import pytest

from floe.config.parse import parse_config
from floe.config.project import RootConfig
from floe.config.validate import validate_config
from floe.errors import FloeConfigError
from floe.run.local import localize

CONFIG = """\
version: "0.3"
storages:
  default: lake
  definitions:
    - {{name: lake, type: s3, bucket: warehouse, prefix: floe}}
catalogs:
  default: polaris
  definitions:
    - {{name: polaris, type: rest, uri: "http://polaris.invalid", warehouse: w}}
domains:
  - name: sales
entities:
  - name: orders
    domain: sales
    {incremental}
    source: {{format: csv, path: in/, options: {{header: true, separator: ",", glob: "*.csv"}}}}
    sink:
      write_mode: {mode}
      accepted: {accepted}
      rejected: {{format: iceberg, path: tables/rejected, iceberg: {{catalog: polaris}}}}
      {archive}
    policy: {{severity: reject}}
    schema:
      {evolution}
      primary_key: [id]
      columns:
        - {{name: id, type: int64, nullable: false}}
  - name: customers
    domain: sales
    source: {{format: csv, path: customers.csv, storage: lake}}
    sink: {{accepted: {{format: parquet, path: customers}}}}
    policy: {{severity: warn}}
    schema: {{columns: [{{name: id, type: int64}}]}}
report: {{path: runs}}
"""
ICEBERG = "{format: iceberg, path: tables/orders, iceberg: {catalog: polaris}}"


def config(tmp_path: Path, **values: str) -> RootConfig:
    defaults = {"incremental": "", "mode": "overwrite", "accepted": ICEBERG, "archive": "", "evolution": ""}  # fmt: skip
    (tmp_path / "config.yml").write_text(CONFIG.format(**(defaults | values)))
    return parse_config(tmp_path / "config.yml")


def local(tmp_path: Path, sample: Path | None = None, **values: str) -> RootConfig:
    return localize(config(tmp_path, **values), ["orders"], tmp_path / "out", sample)


def dropped(root: RootConfig) -> list[str]:
    return [d.removeprefix("sales.orders: ") for d in root.local or []]


def test_storage_bindings_are_removed_and_every_output_is_under_the_dir(tmp_path: Path) -> None:  # fmt: skip
    root = local(tmp_path)
    out = tmp_path / "out" / "sales.orders"
    [e] = root.entities
    assert (root.storages, root.catalogs) == (None, None)
    assert (root.report.path, root.report.storage) == (str(tmp_path / "out/report"), None)  # fmt: skip
    assert (e.source.storage, e.source.path) == (None, "in/")
    assert e.sink.rejected is not None
    targets = [(t.format, t.path, t.storage, t.iceberg) for t in (e.sink.accepted, e.sink.rejected)]  # fmt: skip
    assert targets == [
        ("parquet", str(out / "accepted"), None, None),
        ("csv", str(out / "rejected"), None, None),
    ]
    assert e.state is not None and e.state.path == str(out / "state.json")
    assert root.local == [
        f"storages dropped: every path is local, outputs under {tmp_path / 'out'}",
        "sales.orders: sink.accepted.format iceberg → parquet",
        "sales.orders: sink.accepted.iceberg dropped",
        "sales.orders: sink.rejected.format iceberg → csv",
    ]
    validate_config(root)


def test_only_the_selected_entities_are_kept(tmp_path: Path) -> None:
    assert [e.id for e in local(tmp_path).entities] == ["sales.orders"]


@pytest.mark.parametrize("mode", ["merge_scd1", "merge_scd2"])
def test_a_merge_becomes_an_overwrite(tmp_path: Path, mode: str) -> None:
    accepted = "{format: iceberg, path: t, iceberg: {catalog: polaris}, merge: {ignore_columns: [id]}}"  # fmt: skip
    root = local(tmp_path, mode=mode, accepted=accepted)
    sink = root.entities[0].sink
    assert (sink.write_mode, sink.accepted.write_mode, sink.accepted.merge) == ("overwrite", "overwrite", None)  # fmt: skip
    assert f"{mode} → overwrite: merge behaviour not tested" in dropped(root)
    assert "sink.accepted.merge dropped" in dropped(root)


def test_partitioning_and_unsupported_compression_are_dropped(tmp_path: Path) -> None:
    accepted = "{format: iceberg, path: t, iceberg: {catalog: polaris}, partition_spec: [{column: id, transform: identity}], options: {compression: lz4, row_group_size: 10}}"  # fmt: skip
    root = local(tmp_path, accepted=accepted)
    target = root.entities[0].sink.accepted
    assert target.partition_spec is None and target.options is not None
    assert (target.options.compression, target.options.row_group_size) == (None, 10)
    assert dropped(root)[-3:-1] == [
        "sink.accepted.partition_spec dropped",
        "sink.accepted.options.compression=lz4 dropped: Parquet does not support it",
    ]


def test_a_delta_sink_becomes_parquet(tmp_path: Path) -> None:
    root = local(tmp_path, accepted="{format: delta, path: t}")
    assert root.entities[0].sink.accepted.format == "parquet"
    assert dropped(root)[1] == "sink.accepted.format delta → parquet"


def test_schema_evolution_is_dropped(tmp_path: Path) -> None:
    root = local(tmp_path, evolution="schema_evolution: {mode: add_columns}")
    assert root.entities[0].schema_.schema_evolution is None
    assert dropped(root)[-1] == "schema.schema_evolution dropped: schema evolution not tested"  # fmt: skip


def test_the_archive_is_dropped_so_the_inputs_stay_in_place(tmp_path: Path) -> None:
    root = local(tmp_path, incremental="incremental_mode: archive", archive="archive: {path: done}")  # fmt: skip
    [e] = root.entities
    assert (e.sink.archive, e.incremental_mode) == (None, "none")
    assert dropped(root)[-1] == "sink.archive dropped: inputs are not archived"


def test_input_replaces_the_source_path_and_its_glob(tmp_path: Path) -> None:
    source = local(tmp_path, tmp_path / "sample.csv").entities[0].source
    assert (source.path, source.options.glob) == (str(tmp_path / "sample.csv"), None)


def test_input_needs_one_entity(tmp_path: Path) -> None:
    with pytest.raises(FloeConfigError, match=r"^--input needs exactly one selected entity \(got 2\); pick it with --entities$"):  # fmt: skip
        localize(config(tmp_path), [], tmp_path / "out", tmp_path / "sample.csv")


@pytest.mark.parametrize("entity_id", ["../escaped", "/abs/escaped", "."])
def test_an_id_that_leaves_the_dir_is_refused(tmp_path: Path, entity_id: str) -> None:
    root = config(tmp_path)
    orders = root.entities[0].model_copy(update={"id": entity_id, "name": entity_id})
    root = root.model_copy(update={"entities": [orders]})
    with pytest.raises(FloeConfigError, match="not a folder name inside"):
        localize(root, [], tmp_path / "out", None)


@pytest.mark.parametrize("other", ["./orders", "orders/accepted"])
def test_ids_giving_overlapping_folders_are_refused(tmp_path: Path, other: str) -> None:
    root = config(tmp_path)
    orders = root.entities[0].model_copy(update={"id": "orders"})
    twin = root.entities[0].model_copy(update={"id": other, "name": other})
    root = root.model_copy(update={"entities": [orders, twin]})
    with pytest.raises(FloeConfigError, match="overlapping folders"):
        localize(root, [], tmp_path / "out", None)


@pytest.mark.parametrize(
    "link", ["sales.orders/accepted", "sales.orders/state.json", "report"]
)
def test_a_symlink_out_of_the_dir_is_refused(tmp_path: Path, link: str) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (tmp_path / "out" / link).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / "out" / link).symlink_to(elsewhere)
    with pytest.raises(FloeConfigError, match="leaves") as e:
        local(tmp_path)
    assert e.value.code == "config_conflict"
