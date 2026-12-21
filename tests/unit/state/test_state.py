"""Ported from `crates/floe-core/tests/unit/state/mod.rs` (state cases)."""

import io
import json
from pathlib import Path

import pytest
from botocore.response import StreamingBody
from botocore.stub import Stubber

import floe.state as state_mod
from floe.errors import FloeConfigError, FloeRunError
from floe.state import (
    SCHEMA_V1,
    SCHEMA_V2,
    Claim,
    EntityState,
    FileState,
    claim_all,
    claim_inputs,
    dump_state,
    forget,
    parse_state,
    promote,
    read_state,
    release,
    renew,
    reset,
)
from floe.storage.inputs import InputFile
from floe.storage.local import LocalClient
from floe.storage.s3 import S3Client
from floe.storage.types import StoredObject

FIXTURE = Path(__file__).parent / "rust_0_7_state.json"
URI = "local:///work/in/orders.csv"


def _no_backoff(attempt: int) -> None:
    return None


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(state_mod, "_backoff", _no_backoff)


def _input(uri: str = "local:///tmp/incoming/sales.csv") -> InputFile:
    return InputFile(uri, "sales.csv", "sales", 42, "2026-04-22T08:00:00Z")


def _claim(run_id: str, expires_at: str) -> Claim:
    return Claim(run_id, "2000-01-01T00:00:00Z", expires_at, 42, None)


def test_writes_and_reads_entity_state(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "incoming/.floe/state/sales/state.json"), LocalClient()
    files = {
        "local:///tmp/sales.csv": FileState(
            "2026-04-20T12:59:14Z", 182731, "2026-04-20T11:30:00Z"
        )
    }
    state = EntityState("sales", "2026-04-20T13:00:00Z", files, {})
    assert client.write_conditional(uri, None, dump_state(state)) is not None
    assert read_state(client, uri, "sales") == state
    assert len(list(Path(uri).parent.iterdir())) == 1


def test_read_state_returns_none_when_missing(tmp_path: Path) -> None:
    assert read_state(LocalClient(), str(tmp_path / "missing/state.json"), "x") is None


def test_v1_state_is_upgraded_and_claims_dropped(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    doc = {
        "schema": SCHEMA_V1,
        "entity": "sales",
        "updated_at": None,
        "files": {"a": {"processed_at": "t", "size": None, "mtime": None}},
        "claims": {"b": asdict_claim()},
    }
    client.write_conditional(uri, None, json.dumps(doc).encode())
    state = read_state(client, uri, "sales")
    expected = EntityState("sales", None, {"a": FileState("t", None, None)}, {})
    assert state == expected
    assert json.loads(dump_state(expected))["schema"] == SCHEMA_V2


def test_omitted_optional_fields_default_to_none(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    doc = {
        "schema": SCHEMA_V2,
        "entity": "sales",
        "files": {"a": {"processed_at": "t"}},
        "claims": {"b": {"run_id": "r", "acquired_at": "a", "expires_at": "e"}},
    }
    client.write_conditional(uri, None, json.dumps(doc).encode())
    expected = EntityState(
        "sales", None, {"a": FileState("t")}, {"b": Claim("r", "a", "e")}
    )
    assert read_state(client, uri, "sales") == expected


def asdict_claim() -> dict[str, object]:
    return {
        "run_id": "r",
        "acquired_at": "a",
        "expires_at": "e",
        "size": 1,
        "mtime": None,
    }


def test_reads_state_written_by_rust_0_7() -> None:
    body = FIXTURE.read_bytes()
    stored = StoredObject(body, "v")

    class One(LocalClient):
        def read(self, uri: str) -> StoredObject | None:
            return stored

    state = read_state(One(), "x", "orders")
    assert state is not None
    assert state.entity == "orders"
    assert state.claims == {}
    file = state.files["local:///work/in/orders.csv"]
    assert file.size == 16
    assert file.processed_at.endswith("Z")
    assert dump_state(state) == body


@pytest.mark.parametrize(
    ("doc", "message"),
    [
        (
            {"schema": "bad", "entity": "sales", "updated_at": None},
            f"entity.name=sales state schema mismatch: expected {SCHEMA_V1} or {SCHEMA_V2}, got bad",
        ),
        (
            {"schema": SCHEMA_V2, "entity": "other", "updated_at": None},
            "entity.name=sales state entity mismatch: expected sales, got other",
        ),
    ],
)
def test_state_validation_messages(
    tmp_path: Path, doc: dict[str, str | None], message: str
) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    client.write_conditional(uri, None, json.dumps(doc).encode())
    with pytest.raises(FloeConfigError) as e:
        read_state(client, uri, "sales")
    assert str(e.value) == message


def test_claim_skips_active_claims_from_other_runs(tmp_path: Path) -> None:
    uri, client, f = str(tmp_path / "state.json"), LocalClient(), _input()
    first = claim_inputs(client, uri, "sales", "run-a", [f])
    assert first.pending == [f]
    assert first.claimed is not None
    second = claim_inputs(client, uri, "sales", "run-b", [f])
    assert second.pending == []
    assert second.active_claims == [f.source_uri]
    state = read_state(client, uri, "sales")
    assert state is not None
    assert state.files == {}
    assert {u: c.run_id for u, c in state.claims.items()} == {f.source_uri: "run-a"}


def test_merge_barrier_skips_the_entity_while_another_run_holds_a_live_claim(
    tmp_path: Path,
) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    a, b = _input("local:///in/a.csv"), _input("local:///in/b.csv")
    claim_inputs(client, uri, "sales", "run-a", [a])
    # a newer file the live run never claimed is still held back (S7)
    got = claim_inputs(client, uri, "sales", "run-b", [b], barrier=True)
    assert got.pending == []
    assert got.claimed is None
    assert got.active_claims == [b.source_uri]
    state = read_state(client, uri, "sales")
    assert state is not None
    assert {u: c.run_id for u, c in state.claims.items()} == {a.source_uri: "run-a"}


def test_without_the_barrier_other_files_are_claimed_beside_a_live_claim(
    tmp_path: Path,
) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    a, b = _input("local:///in/a.csv"), _input("local:///in/b.csv")
    claim_inputs(client, uri, "sales", "run-a", [a])  # append: order doesn't matter
    got = claim_inputs(client, uri, "sales", "run-b", [b])
    assert got.pending == [b]
    assert got.active_claims == []


def test_merge_barrier_ignores_expired_claims(tmp_path: Path) -> None:
    uri, client, f = str(tmp_path / "state.json"), LocalClient(), _input()
    old = EntityState(
        "sales", None, {}, {f.source_uri: _claim("crashed", "2000-01-01T01:00:00Z")}
    )
    client.write_conditional(uri, None, dump_state(old))
    got = claim_inputs(client, uri, "sales", "run-b", [f], barrier=True)
    assert got.pending == [f]


def test_claim_removes_expired_claims_before_acquiring(tmp_path: Path) -> None:
    uri, client, f = str(tmp_path / "state.json"), LocalClient(), _input()
    old = EntityState(
        "sales", None, {}, {f.source_uri: _claim("crashed", "2000-01-01T01:00:00Z")}
    )
    client.write_conditional(uri, None, dump_state(old))
    outcome = claim_inputs(client, uri, "sales", "run-b", [f])
    assert outcome.pending == [f]
    assert outcome.active_claims == []
    assert outcome.expired == old.claims
    state = read_state(client, uri, "sales")
    assert state is not None
    assert [c.run_id for c in state.claims.values()] == ["run-b"]
    # a retry killed now must leave the dead run's bound for the next one
    assert state.claims[f.source_uri].acquired_at == "2000-01-01T00:00:00Z"
    assert (
        outcome.claimed is not None
    )  # a fail-closed run puts the dead run's claim back
    release(client, uri, "run-b", outcome.claimed, outcome.expired)
    restored = read_state(client, uri, "sales")
    assert restored is not None and restored.claims == old.claims


def test_reprocess_claims_a_restored_file_whose_dead_claim_held_other_metadata(tmp_path: Path) -> None:  # fmt: skip
    """#1624: v1 committed, the run died before `promote`, v0 was restored byte for byte; the record is v0's."""
    uri, client, f = str(tmp_path / "state.json"), LocalClient(), _input()
    v0 = FileState("2026-04-22T09:00:00Z", f.source_size, f.source_mtime)
    dead = Claim("crashed", "2000-01-01T00:00:00Z", "2000-01-01T01:00:00Z", 43, "2026-04-23T08:00:00Z")  # fmt: skip
    seed = EntityState("sales", None, {f.source_uri: v0}, {f.source_uri: dead})
    client.write_conditional(uri, None, dump_state(seed))
    outcome = claim_inputs(client, uri, "sales", "run-b", [f], reprocess=True)
    assert outcome.pending == [f] and outcome.already_processed == []
    assert outcome.expired == {f.source_uri: dead}
    # without the policy, or with a dead claim that matches the record, the file stays skipped
    uri = str(tmp_path / "c.json")
    client.write_conditional(uri, None, dump_state(seed))
    assert claim_inputs(client, uri, "sales", "run-c", [f]).pending == []
    seed.claims[f.source_uri] = Claim("crashed", dead.acquired_at, dead.expires_at, f.source_size, f.source_mtime)  # fmt: skip
    uri = str(tmp_path / "d.json")
    client.write_conditional(uri, None, dump_state(seed))
    assert claim_inputs(client, uri, "sales", "run-d", [f], reprocess=True).pending == []  # fmt: skip


def test_claim_with_unparsable_expiry_is_treated_as_expired(tmp_path: Path) -> None:
    uri, client, f = str(tmp_path / "state.json"), LocalClient(), _input()
    old = EntityState("sales", None, {}, {f.source_uri: _claim("x", "not-a-date")})
    client.write_conditional(uri, None, dump_state(old))
    assert claim_inputs(client, uri, "sales", "run-b", [f]).pending == [f]


def test_claim_reports_already_processed(tmp_path: Path) -> None:
    uri, client, f = str(tmp_path / "state.json"), LocalClient(), _input()
    done = FileState("t", 42, None)
    client.write_conditional(
        uri, None, dump_state(EntityState("sales", None, {f.source_uri: done}, {}))
    )
    outcome = claim_inputs(client, uri, "sales", "run-a", [f])
    assert outcome.pending == []
    assert outcome.claimed is None
    assert outcome.already_processed == [(f, done)]


def test_claim_with_no_inputs_touches_nothing(tmp_path: Path) -> None:
    uri = str(tmp_path / "state.json")
    assert claim_inputs(LocalClient(), uri, "sales", "run-a", []).claimed is None
    assert not Path(uri).exists()


def test_promote_moves_own_claims_to_files(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    a, b = _input("a"), _input("b")
    claim_inputs(client, uri, "sales", "run-b", [b])
    outcome = claim_inputs(client, uri, "sales", "run-a", [a])
    assert outcome.claimed is not None
    promote(client, uri, "run-a", outcome.claimed)
    state = read_state(client, uri, "sales")
    assert state is not None
    assert state.files["a"].size == 42
    assert list(state.claims) == ["b"]
    again = claim_inputs(client, uri, "sales", "run-c", [a])
    assert again.pending == [] and again.already_processed[0][0] == a


def test_promote_only_some_keeps_the_other_claims(tmp_path: Path) -> None:
    """A retry promotes a dead run's committed batch first; its other inputs stay claimed."""
    uri, client = str(tmp_path / "state.json"), LocalClient()
    outcome = claim_inputs(client, uri, "sales", "run-a", [_input("a"), _input("b")])
    assert outcome.claimed is not None
    promote(client, uri, "run-a", outcome.claimed, only={"a"})
    state = read_state(client, uri, "sales")
    assert state is not None
    assert (list(state.files), list(state.claims)) == (["a"], ["b"])
    promote(client, uri, "run-a", outcome.claimed)  # a stale version: the CAS retries
    state = read_state(client, uri, "sales")
    assert state is not None
    assert (sorted(state.files), state.claims) == (["a", "b"], {})


def test_d30_promote_only_advances_in_the_same_write(tmp_path: Path) -> None:
    """The retry guard's partial promote moves the watermark with exactly the URIs it promotes."""
    uri, client = str(tmp_path / "state.json"), LocalClient()
    outcome = claim_inputs(client, uri, "sales", "run-a", [_input("a"), _input("b")])
    assert outcome.claimed is not None
    seen: list[list[str]] = []

    def advance(state: EntityState, promoted: list[str]) -> None:
        seen.append(promoted)
        state.watermark = "2026-10-24"

    promote(client, uri, "run-a", outcome.claimed, only={"a"}, advance=advance)
    state = read_state(client, uri, "sales")
    assert state is not None
    assert (seen, list(state.files), state.watermark) == ([["a"]], ["a"], "2026-10-24")  # fmt: skip


def test_d30_release_restores_dead_claims_and_keeps_its_own_expired(tmp_path: Path) -> None:  # fmt: skip
    uri, client, f, g = str(tmp_path / "state.json"), LocalClient(), _input("f"), _input("g")  # fmt: skip
    old = EntityState("sales", None, {}, {"f": _claim("crashed", "2000-01-01T01:00:00Z")})  # fmt: skip
    client.write_conditional(uri, None, dump_state(old))
    outcome = claim_inputs(client, uri, "sales", "run-b", [f, g])
    assert outcome.claimed is not None
    release(client, uri, "run-b", outcome.claimed, outcome.expired, expire=True)
    state = read_state(client, uri, "sales")
    assert state is not None
    assert state.claims["f"] == old.claims["f"]  # the dead run's, as it was
    assert state.claims["g"].run_id == "run-b"
    assert state.claims["g"].expires_at == state.claims["g"].acquired_at  # expired


def test_d30_release_never_restores_a_claim_this_run_promoted_and_pruned(tmp_path: Path) -> None:  # fmt: skip
    """The guard promotes a dead run's batch (10-10, 10-24); if 10-10 later leaves `files` (pruning),
    a failure must not put its dead claim back, or the next retry's batch is 10-10 alone and re-appends it.
    """
    uri, client = str(tmp_path / "state.json"), LocalClient()
    old, new, extra = _input("10-10"), _input("10-24"), _input("10-25")
    dead = {u: _claim("dead", "2000-01-01T01:00:00Z") for u in ("10-10", "10-24")}
    client.write_conditional(uri, None, dump_state(EntityState("sales", None, {}, dead)))  # fmt: skip
    outcome = claim_inputs(client, uri, "sales", "run-b", [old, new, extra])
    assert outcome.claimed is not None and set(outcome.expired) == set(dead)

    def prune(state: EntityState, promoted: list[str]) -> None:
        state.files.pop("10-10", None)  # older than the new window

    promote(client, uri, "run-b", outcome.claimed, only={"10-10", "10-24"}, advance=prune)  # fmt: skip
    release(client, uri, "run-b", outcome.claimed, outcome.expired)  # 10-25 failed
    state = read_state(client, uri, "sales")
    assert state is not None
    assert (list(state.files), list(state.claims)) == (["10-24"], [])


def test_release_drops_own_claims_only(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    claim_inputs(client, uri, "sales", "run-b", [_input("b")])
    outcome = claim_inputs(client, uri, "sales", "run-a", [_input("a")])
    assert outcome.claimed is not None
    release(client, uri, "run-a", outcome.claimed)
    state = read_state(client, uri, "sales")
    assert state is not None
    assert list(state.claims) == ["b"]


def test_renew_extends_own_claims(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    outcome = claim_inputs(client, uri, "sales", "run-a", [_input("a")])
    assert outcome.claimed is not None
    outcome.claimed.state.claims["a"].expires_at = "2000-01-01T00:00:00Z"
    renew(client, uri, "run-a", outcome.claimed)
    state = read_state(client, uri, "sales")
    assert state is not None
    assert state.claims["a"].expires_at > "2000-01-01T00:00:00Z"


class Flaky(LocalClient):
    """Loses the first `conflicts` conditional writes, as a concurrent writer would."""

    def __init__(self, conflicts: int) -> None:
        self.conflicts = conflicts

    def write_conditional(
        self, uri: str, expected_version: str | None, body: bytes
    ) -> str | None:
        if self.conflicts:
            self.conflicts -= 1
            return None
        return super().write_conditional(uri, expected_version, body)


def test_claim_retries_on_cas_conflict(tmp_path: Path) -> None:
    uri = str(tmp_path / "state.json")
    outcome = claim_inputs(Flaky(3), uri, "sales", "run-a", [_input()])
    assert len(outcome.pending) == 1


def test_claim_fails_after_retries(tmp_path: Path) -> None:
    uri = str(tmp_path / "state.json")
    with pytest.raises(FloeRunError) as e:
        claim_inputs(Flaky(99), uri, "sales", "run-a", [_input()])
    assert (
        str(e.value)
        == "entity.name=sales incremental state update conflicted after 8 retries"
    )


def test_promote_reloads_after_conflict(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    outcome = claim_inputs(client, uri, "sales", "run-a", [_input("a")])
    assert outcome.claimed is not None
    promote(Flaky(2), uri, "run-a", outcome.claimed)
    state = read_state(client, uri, "sales")
    assert state is not None
    assert list(state.files) == ["a"]


def test_release_of_the_only_claim_empties_the_state(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    outcome = claim_inputs(client, uri, "sales", "run-a", [_input("a")])
    assert outcome.claimed is not None
    release(client, uri, "run-a", outcome.claimed)
    assert Path(uri).exists()
    assert read_state(client, uri, "sales") is None


def test_full_refresh_claims_all_and_promote_keeps_only_this_run(
    tmp_path: Path,
) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    first = claim_inputs(client, uri, "sales", "run-a", [_input("a"), _input("b")])
    assert first.claimed is not None
    promote(client, uri, "run-a", first.claimed)
    claim_inputs(client, uri, "sales", "run-x", [_input("c")])
    claimed, _ = claim_all(client, uri, "sales", "run-b", [_input("a")])
    stored = read_state(client, uri, "sales")
    assert stored is not None
    assert (sorted(stored.files), list(stored.claims)) == (["a", "b"], ["a"])
    promote(client, uri, "run-b", claimed, full_refresh=True)
    stored = read_state(client, uri, "sales")
    assert stored is not None
    assert (list(stored.files), stored.claims) == (["a"], {})


def test_1665_a_rebinding_full_refresh_drops_a_concurrent_run_of_the_old_binding(tmp_path: Path) -> None:  # fmt: skip
    """A run to sink A claims a file while a full refresh to B runs: once the refresh rebinds the state to B,
    A's promote must not record the file there, as its rows went to A only."""
    uri, client = str(tmp_path / "state.json"), LocalClient()
    a, b = {"source": "s", "accepted": "A"}, {"source": "s", "accepted": "B"}
    first = claim_inputs(client, uri, "sales", "run-0", [_input("x")], binding=a)
    assert first.claimed is not None
    promote(client, uri, "run-0", first.claimed)
    refresh, _ = claim_all(client, uri, "sales", "run-b", [_input("x")])
    append = claim_inputs(client, uri, "sales", "run-a", [_input("new")], binding=a)
    assert append.claimed is not None
    promote(client, uri, "run-b", refresh, full_refresh=True, binding=b)
    promote(client, uri, "run-a", append.claimed)
    stored = read_state(client, uri, "sales")
    assert stored is not None
    assert (stored.binding, list(stored.files), stored.claims) == (b, ["x"], {})


def test_1665_a_run_whose_claims_a_rebind_dropped_does_not_advance_the_window(tmp_path: Path) -> None:  # fmt: skip
    """Its `advance` would move the new binding's `pruned_before` by the old run's lookback."""
    uri, client = str(tmp_path / "state.json"), LocalClient()
    a, b = {"source": "s", "accepted": "A"}, {"source": "s", "accepted": "B"}
    claim_inputs(client, uri, "sales", "run-0", [_input("x")], binding=a)
    refresh, _ = claim_all(client, uri, "sales", "run-b", [_input("x")])
    append = claim_inputs(client, uri, "sales", "run-a", [_input("new")], binding=a)
    assert append.claimed is not None
    promote(client, uri, "run-b", refresh, full_refresh=True, binding=b)

    def advance(state: EntityState, promoted: list[str]) -> None:
        state.pruned_before = "2099-01-01"

    promote(client, uri, "run-a", append.claimed, advance=advance)
    after = read_state(client, uri, "sales")
    assert after is not None
    assert (after.pruned_before, list(after.files)) == (None, ["x"])


def test_1665_a_stale_full_refresh_does_not_rebind_the_state_back(tmp_path: Path) -> None:  # fmt: skip
    """Refresh A is delayed; refresh B replaces its claims and promotes: A's promote then changes nothing."""
    uri, client = str(tmp_path / "state.json"), LocalClient()
    a, b = {"source": "s", "accepted": "A"}, {"source": "s", "accepted": "B"}
    claim_inputs(client, uri, "sales", "run-0", [_input("x")], binding=a)
    stale, _ = claim_all(client, uri, "sales", "run-a", [_input("x")])
    newer, _ = claim_all(client, uri, "sales", "run-b", [_input("y")])
    promote(client, uri, "run-b", newer, full_refresh=True, binding=b)
    promote(client, uri, "run-a", stale, full_refresh=True, binding=a)
    after = read_state(client, uri, "sales")
    assert after is not None
    assert (after.binding, list(after.files), after.claims) == (b, ["y"], {})


def test_full_refresh_with_no_inputs_empties_the_state(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    first = claim_inputs(client, uri, "sales", "run-a", [_input("a")])
    assert first.claimed is not None
    promote(client, uri, "run-a", first.claimed)
    promote(client, uri, "run-b", claim_all(client, uri, "sales", "run-b", [])[0], True)
    assert Path(uri).exists()
    assert read_state(client, uri, "sales") is None


def test_promote_conflict_carries_a_run_state_conflict_code(tmp_path: Path) -> None:
    uri = str(tmp_path / "state.json")
    claimed = claim_inputs(LocalClient(), uri, "sales", "run-a", [_input()])
    assert claimed.claimed is not None
    with pytest.raises(FloeRunError) as e:
        promote(Flaky(99), uri, "run-a", claimed.claimed)
    assert e.value.code == "run_state_conflict"


def test_claim_all_fails_after_retries(tmp_path: Path) -> None:
    with pytest.raises(FloeRunError, match="full-refresh state write conflicted after 8 retries"):  # fmt: skip
        claim_all(Flaky(99), str(tmp_path / "state.json"), "sales", "run-a", [_input()])


def test_claim_all_conflict_carries_a_code(tmp_path: Path) -> None:
    with pytest.raises(FloeRunError) as e:
        claim_all(Flaky(99), str(tmp_path / "state.json"), "sales", "run-a", [_input()])
    assert e.value.code == "run_state_conflict"


@pytest.mark.parametrize(
    "body",
    [
        dump_state(EntityState("sales", None, {"a": FileState("t", 1, None)}, {})),
        b"{not valid json",
        b'{"schema":"wrong.schema","entity":"other","updated_at":null,"files":{}}',
    ],
)
def test_reset_empties_existing_malformed_or_mismatched_state(
    tmp_path: Path, body: bytes
) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    client.write_conditional(uri, None, body)
    assert reset(client, uri, "sales") is True
    assert read_state(client, uri, "sales") is None
    assert reset(client, uri, "sales") is False


def test_reset_raises_when_state_changes_meanwhile(tmp_path: Path) -> None:
    uri = str(tmp_path / "state.json")

    class Racing(LocalClient):
        def write_conditional(
            self, uri: str, expected_version: str | None, body: bytes
        ) -> str | None:
            return None

    LocalClient().write_conditional(uri, None, b"{}")
    with pytest.raises(FloeRunError) as err:
        reset(Racing(), uri, "sales")
    assert str(err.value) == f"entity.name=sales remote state changed while resetting: {uri}"  # fmt: skip


def test_reset_empties_s3_state_with_its_etag(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = S3Client("b", "us-east-1")
    key = {"Bucket": "b", "Key": "s/state.json"}
    empty = dump_state(EntityState("sales", None, {}, {}))
    with Stubber(client._client) as stub:  # pyright: ignore[reportPrivateUsage]
        body = StreamingBody(io.BytesIO(b"{not valid json"), 15)
        stub.add_response("get_object", {"ETag": '"e1"', "Body": body}, key)  # pyright: ignore[reportUnknownMemberType]
        stub.add_response(
            "put_object", {"ETag": '"e2"'}, key | {"Body": empty, "IfMatch": '"e1"'}
        )  # pyright: ignore[reportUnknownMemberType]
        body = StreamingBody(io.BytesIO(empty), len(empty))
        stub.add_response("get_object", {"ETag": '"e2"', "Body": body}, key)  # pyright: ignore[reportUnknownMemberType]
        assert reset(client, "s3://b/s/state.json", "sales") is True
        assert reset(client, "s3://b/s/state.json", "sales") is False
        stub.assert_no_pending_responses()


class NoDelete(LocalClient):
    def delete_conditional(self, uri: str, expected_version: str | None) -> bool:
        raise AssertionError(
            "the state is emptied with a conditional put, never deleted"
        )


def test_1271_release_and_reset_empty_the_state_without_deleting(
    tmp_path: Path,
) -> None:
    uri, client = str(tmp_path / "state.json"), NoDelete()
    first = claim_inputs(client, uri, "sales", "run-a", [_input("a")])
    assert first.claimed is not None
    release(client, uri, "run-a", first.claimed)
    assert Path(uri).exists()
    assert read_state(client, uri, "sales") is None
    assert reset(client, uri, "sales") is False
    again = claim_inputs(client, uri, "sales", "run-b", [_input("a")])
    assert again.claimed is not None
    promote(client, uri, "run-b", again.claimed)
    assert reset(client, uri, "sales") is True
    assert read_state(client, uri, "sales") is None
    assert reset(client, uri, "sales") is False


def test_949_pruned_before_round_trips_and_an_older_state_has_none() -> None:
    state = EntityState("sales", None, {}, {}, "2026-10-24", "2026-10-23")
    assert parse_state("sales", dump_state(state)) == state
    older = dump_state(EntityState("sales", None, {}, {}, "2026-10-24"))
    assert (
        b"pruned_before" not in older
        and parse_state("sales", older).pruned_before is None
    )


def test_949_an_invalid_pruned_before_is_a_state_error() -> None:
    body = dump_state(EntityState("sales", None, {}, {}, None, "yesterday"))
    with pytest.raises(FloeConfigError, match="invalid state file: pruned_before"):
        parse_state("sales", body)


def _seed(client: LocalClient, uri: str) -> EntityState:
    state = EntityState(
        "sales",
        "t0",
        {"a": FileState("t", 1, "m"), "b": FileState("t", 2, "m")},
        {"c": _claim("run-x", "2999-01-01T00:00:00Z")},
        "2026-01-02",
        "2026-01-01",
    )
    client.write_conditional(uri, None, dump_state(state))
    return state


def test_forget_drops_only_the_named_files(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    before = _seed(client, uri)
    assert forget(client, uri, "sales", ["a"]) == {"a": FileState("t", 1, "m")}
    after = read_state(client, uri, "sales")
    assert after is not None
    assert after.files == {"b": before.files["b"]}
    assert after.claims == before.claims
    assert (after.watermark, after.pruned_before) == ("2026-01-02", "2026-01-01")


def test_forget_names_a_repeated_file_once(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    _seed(client, uri)
    assert forget(client, uri, "sales", ["a", "a"]) == {"a": FileState("t", 1, "m")}


def test_forget_refuses_a_live_claim_an_unknown_uri_and_writes_nothing(
    tmp_path: Path,
) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    _seed(client, uri)
    body = (tmp_path / "state.json").read_bytes()
    with pytest.raises(FloeConfigError, match="claimed by run run-x until 2999"):
        forget(client, uri, "sales", ["a", "c"])
    with pytest.raises(FloeConfigError, match="not in the incremental state"):
        forget(client, uri, "sales", ["a", "zzz"])
    with pytest.raises(FloeConfigError, match="before the listing window"):
        forget(client, uri, "sales", ["a"], lambda _s, u: u == "a")
    assert (tmp_path / "state.json").read_bytes() == body


def test_forget_of_an_expired_claim_says_the_next_run_retries_it(
    tmp_path: Path,
) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    expired = EntityState("sales", None, {}, {"c": _claim("r", "2000-01-01T00:00:00Z")})
    client.write_conditional(uri, None, dump_state(expired))
    with pytest.raises(FloeConfigError, match="the next run retries it anyway"):
        forget(client, uri, "sales", ["c"])


def test_forget_retries_a_changed_state_and_keeps_both_changes(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    _seed(client, uri)

    class Racing(LocalClient):
        raced = False

        def write_conditional(
            self, uri: str, expected_version: str | None, body: bytes
        ) -> str | None:
            if not self.raced:  # another writer lands between our read and write
                self.raced = True
                other = read_state(client, uri, "sales")
                assert other is not None
                other.files["d"] = FileState("t", 4, "m")
                client.write_conditional(uri, expected_version, dump_state(other))
            return super().write_conditional(uri, expected_version, body)

    forget(Racing(), uri, "sales", ["a"])
    after = read_state(client, uri, "sales")
    assert after is not None
    assert sorted(after.files) == ["b", "d"]


def test_forget_fails_after_retries(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    _seed(client, uri)
    with pytest.raises(FloeRunError) as e:
        forget(Flaky(99), uri, "sales", ["a"])
    assert e.value.code == "run_state_conflict"


def test_a_stale_promote_does_not_bring_back_a_forgotten_file(tmp_path: Path) -> None:
    uri, client = str(tmp_path / "state.json"), LocalClient()
    seeded = EntityState("sales", None, {"a": FileState("t", 1, "m")}, {})
    client.write_conditional(uri, None, dump_state(seeded))
    outcome = claim_inputs(client, uri, "sales", "run-a", [_input("b")])
    assert outcome.claimed is not None  # holds a state that still lists "a"
    forget(client, uri, "sales", ["a"])
    promote(client, uri, "run-a", outcome.claimed)
    after = read_state(client, uri, "sales")
    assert after is not None
    assert list(after.files) == ["b"]
