"""Incremental file state, ported from `state/mod.rs` (CAS claim, promote, release, renew, reset)."""

import copy
import json
import random
import time
from collections.abc import Callable, Collection, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from typing import NamedTuple

from floe.errors import FloeConfigError, FloeRunError
from floe.storage.inputs import InputFile
from floe.storage.types import StorageClient

SCHEMA_V2 = "floe.state.file-ingest.v2"
CAS_RETRIES = 8
_BASE_BACKOFF_MS = 50
_MAX_BACKOFF_MS = 2_000
CLAIM_TTL_SECONDS = 60 * 60


@dataclass
class FileState:
    processed_at: str
    size: int | None = None
    mtime: str | None = None


@dataclass
class Claim:
    run_id: str
    acquired_at: str
    expires_at: str
    size: int | None = None
    mtime: str | None = None


@dataclass
class EntityState:
    entity: str
    updated_at: str | None
    files: dict[str, FileState]
    claims: dict[str, Claim]
    watermark: str | None = None  # the latest partition date ingested (ISO)
    # `files` holds no entry dated before it (ISO); only a full refresh lists before it
    pruned_before: str | None = None
    # the source root and accepted target the state belongs to; None until a run binds it
    binding: dict[str, str] | None = None


class Loaded(NamedTuple):
    state: EntityState
    version: str | None


class ClaimOutcome(NamedTuple):
    pending: list[InputFile]
    claimed: Loaded | None
    active_claims: list[str]
    already_processed: list[tuple[InputFile, FileState]]
    expired: dict[str, Claim]  # dead runs' dropped claims, by URI


def _now(offset_s: int = 0) -> str:
    at = datetime.now(UTC) + timedelta(seconds=offset_s)
    return at.isoformat().replace("+00:00", "Z")


def dump_state(state: EntityState) -> bytes:
    doc: dict[str, object] = {
        "schema": SCHEMA_V2,
        "entity": state.entity,
        "updated_at": state.updated_at,
        "files": {k: asdict(v) for k, v in sorted(state.files.items())},
        "claims": {k: asdict(v) for k, v in sorted(state.claims.items())},
    }
    if state.watermark:  # additive, absent without partitioning
        doc["watermark"] = state.watermark
    if state.pruned_before:  # additive too
        doc["pruned_before"] = state.pruned_before
    if state.binding:  # additive too
        doc["binding"] = state.binding
    return json.dumps(doc, indent=2, ensure_ascii=False).encode()


def parse_state(entity: str, body: bytes) -> EntityState:
    try:
        doc = json.loads(body)
        if doc["schema"] != SCHEMA_V2:
            raise FloeConfigError(
                f"entity.name={entity} state schema mismatch: expected {SCHEMA_V2}, got {doc['schema']}",
                code="config_invalid_value",
            )
        state = EntityState(
            doc["entity"],
            doc.get("updated_at"),
            {k: FileState(**v) for k, v in doc.get("files", {}).items()},
            {k: Claim(**v) for k, v in doc.get("claims", {}).items()},
            doc.get("watermark"),
            doc.get("pruned_before"),
            doc.get("binding"),
        )
    except (ValueError, KeyError, TypeError, AttributeError) as e:
        raise FloeConfigError(f"entity.name={entity} invalid state file: {e}", code="config_invalid_value") from e
    if state.pruned_before is not None:  # compared as an ISO date string
        try:
            date.fromisoformat(state.pruned_before)
        except (ValueError, TypeError) as e:
            raise FloeConfigError(
                f"entity.name={entity} invalid state file: pruned_before: {e}",
                code="config_invalid_value",
            ) from e
    if state.entity != entity:
        raise FloeConfigError(
            f"entity.name={entity} state entity mismatch: expected {entity}, got {state.entity}",
            code="config_invalid_value",
        )
    return state


def _is_empty(state: EntityState) -> bool:
    return not (state.files or state.claims or state.watermark or state.pruned_before)


def bind(entity: str, state: EntityState, binding: dict[str, str] | None) -> None:
    """Bind an unbound or empty state to `binding`; one bound to another source or sink fails closed, unchanged."""
    if binding is None or state.binding == binding:
        return
    # older Floe, or emptied by `floe state reset`
    if state.binding is None or _is_empty(state):
        state.binding = binding
        return
    raise FloeRunError(
        f"entity.name={entity} incremental state is bound to {json.dumps(state.binding, sort_keys=True)}, "
        f"not this run's {json.dumps(binding, sort_keys=True)}: its files and window would be skipped wrongly; give "
        f"each source and sink its own state (a profile `state:` block), or, to hand this state over on purpose, run a "
        f"full refresh, or `floe state reset --entity {entity}`, which replays every file (an append sink duplicates rows)",
        code="run_state_conflict",
    )


def read_state(client: StorageClient, uri: str, entity: str) -> EntityState | None:
    """None for a missing or an empty state (an emptied one is written, never deleted: no conditional delete on obstore)."""
    stored = client.read(uri)
    state = None if stored is None else parse_state(entity, stored.body)
    return None if state is None or _is_empty(state) else state


def _load(client: StorageClient, uri: str, entity: str) -> Loaded:
    stored = client.read(uri)
    if stored is None:
        return Loaded(EntityState(entity, None, {}, {}), None)
    return Loaded(parse_state(entity, stored.body), stored.version)


def backoff(attempt: int) -> None:
    """Sleep a random time before a retry; every compare-and-swap loop shares it."""
    window = min(_BASE_BACKOFF_MS * 2 ** min(attempt, 20), _MAX_BACKOFF_MS)
    time.sleep(random.uniform(0, window) / 1000)


def _is_live(claim: Claim, now: datetime) -> bool:
    try:
        return datetime.fromisoformat(claim.expires_at) > now
    except (ValueError, TypeError):
        return False


def _persist(client: StorageClient, uri: str, loaded: Loaded) -> str | None:
    return client.write_conditional(uri, loaded.version, dump_state(loaded.state))


def _attempts(client: StorageClient, uri: str, entity: str, first: Loaded | None = None) -> Iterator[Loaded]:
    """The state to change and `_persist`, loaded again after a backoff each time the write lost to another run's.

    `first`: the state the first attempt starts from, if the caller holds one.
    """
    for attempt in range(CAS_RETRIES):
        if attempt:
            backoff(attempt - 1)
        yield first if first and not attempt else _load(client, uri, entity)


def _conflicted(entity: str, write: str = "incremental state update") -> FloeRunError:
    return FloeRunError(
        f"entity.name={entity} {write} conflicted after {CAS_RETRIES} retries", code="run_state_conflict"
    )


def claim_inputs(
    client: StorageClient,
    uri: str,
    entity: str,
    run_id: str,
    inputs: list[InputFile],
    barrier: bool = False,
    dated: Callable[[str], date | None] | None = None,
    reprocess: bool = False,
    binding: dict[str, str] | None = None,
) -> ClaimOutcome:
    """`barrier` (merge modes): while another run's claim is live, every input waits as `active_claim`.

    `dated`: an input's partition date; an unclaimed one dated before `pruned_before` is dropped, as a later
    window would not list it (a run that listed before another pruned would re-ingest it).

    `reprocess`: a `files` entry whose size or mtime changed is pending again; its record stays until `promote`.
    So is one a dead run claimed with other size or mtime than the record (`skip_committed` then tells if it committed).

    `binding`: see `bind`; with no inputs, checked only if the state's window may have narrowed the listing to none.
    """
    if not inputs:
        # only a window can have listed none; without one, a missing single file can't be told from a directory
        if binding and ((s := _load(client, uri, entity).state).watermark or s.pruned_before):
            bind(entity, s, binding)
        return ClaimOutcome([], None, [], [], {})
    for loaded in _attempts(client, uri, entity):
        state = loaded.state
        bind(entity, state, binding)  # before any write
        now = datetime.now(UTC)
        expired = {u: c for u, c in state.claims.items() if not _is_live(c, now)}
        state.claims = {u: c for u, c in state.claims.items() if u not in expired}
        # only live claims are left, and none is ours
        blocked = barrier and bool(state.claims)
        pending: list[InputFile] = []
        active: list[str] = []
        processed: list[tuple[InputFile, FileState]] = []
        acquired_at, expires_at = _now(), _now(CLAIM_TTL_SECONDS)
        for f in inputs:
            day = dated(f.source_uri) if dated and state.pruned_before else None
            # a claimed one is a retry: the window is held back to it
            if (
                day
                and day.isoformat() < (state.pruned_before or "")
                and f.source_uri not in expired
                and f.source_uri not in state.claims
            ):
                continue
            rec = state.files.get(f.source_uri)
            # a dead run's claim with other metadata than the record: it may have committed what `promote` never recorded
            was = expired.get(f.source_uri)
            changed = reprocess and rec is not None and (rec.size, rec.mtime) != (f.source_size, f.source_mtime)
            died = reprocess and rec is not None and was is not None and (rec.size, rec.mtime) != (was.size, was.mtime)
            if rec is not None and not (changed or died):
                processed.append((f, rec))
            elif blocked or f.source_uri in state.claims:
                active.append(f.source_uri)
            else:
                # a dead run's batch can't have committed before its first claim: keep that bound
                since = was.acquired_at if was else acquired_at
                state.claims[f.source_uri] = Claim(run_id, since, expires_at, f.source_size, f.source_mtime)
                pending.append(f)
        if not pending:
            if not active:
                _persist(client, uri, loaded)
            return ClaimOutcome([], None, active, processed, expired)
        state.updated_at = acquired_at
        version = _persist(client, uri, loaded)
        if version is not None:
            return ClaimOutcome(pending, Loaded(state, version), active, processed, expired)
    raise _conflicted(entity)


def claim_all(
    client: StorageClient, uri: str, entity: str, run_id: str, inputs: list[InputFile]
) -> tuple[Loaded, dict[str, Claim]]:
    """Full refresh: claim every input, dropping other claims.

    Also the claims it replaced, by URI, for `release` to restore if the refresh fails.
    """
    for loaded in _attempts(client, uri, entity):
        acquired_at, expires_at = _now(), _now(CLAIM_TTL_SECONDS)
        claims = {f.source_uri: Claim(run_id, acquired_at, expires_at, f.source_size, f.source_mtime) for f in inputs}
        # no watermark until the refresh promotes; `pruned_before` stays, so after a failed one the next run
        # lists from it, never the pruned days
        # the binding changes only when the refresh promotes, so a failed one leaves the state bound as it was
        fresh = Loaded(
            EntityState(
                entity, acquired_at, loaded.state.files, claims, None, loaded.state.pruned_before, loaded.state.binding
            ),
            loaded.version,
        )
        version = _persist(client, uri, fresh)
        if version is not None:
            replaced = {u: c for u, c in loaded.state.claims.items() if u in claims}
            return Loaded(fresh.state, version), replaced
    raise _conflicted(entity, "full-refresh state write")


def _mutate(
    client: StorageClient,
    uri: str,
    claimed: Loaded,
    mutate: Callable[[EntityState, set[str]], None],
) -> None:
    entity = claimed.state.entity
    ours = set(claimed.state.claims)
    for loaded in _attempts(client, uri, entity, Loaded(copy.deepcopy(claimed.state), claimed.version)):
        mutate(loaded.state, ours)
        if _persist(client, uri, loaded) is not None:  # an emptied state is written too
            return
    raise _conflicted(entity)


def promote(
    client: StorageClient,
    uri: str,
    run_id: str,
    claimed: Loaded,
    full_refresh: bool = False,
    only: set[str] | None = None,
    advance: Callable[[EntityState, list[str]], None] | None = None,
    binding: dict[str, str] | None = None,
) -> None:
    """A full refresh replaces `files` with this run's, and binds the state to `binding`; `only` limits the URIs.

    `advance` gets the promoted URIs, in the same state write. A run that lost every claim it held (to a later full
    refresh, or a rebinding one) changes nothing: it would record or advance the window for a state no longer its own.
    """

    def apply(state: EntityState, ours: set[str]) -> None:
        processed_at = _now()
        if ours and not any(c.run_id == run_id for u, c in state.claims.items() if u in ours):
            return
        if full_refresh:
            if state.binding is not None and state.binding != binding:
                # other runs' claims are the old binding's: their files went to its sink, not this one
                state.claims = {u: c for u, c in state.claims.items() if c.run_id == run_id}
                # the old source's cutoff; `advance` sets this one's
                if binding is None or state.binding.get("source") != binding.get("source"):
                    state.pruned_before = None
            state.files.clear()
            state.binding = binding
        mine = ours if only is None else ours & only
        promoted = [u for u, c in state.claims.items() if c.run_id == run_id and u in mine]
        for u in promoted:
            c = state.claims.pop(u)
            state.files[u] = FileState(processed_at, c.size, c.mtime)
        if advance:
            advance(state, promoted)
        state.updated_at = processed_at

    _mutate(client, uri, claimed, apply)


def release(
    client: StorageClient,
    uri: str,
    run_id: str,
    claimed: Loaded,
    restore: dict[str, Claim] | None = None,
    expire: bool = False,
) -> None:
    """`restore`: the dead runs' expired claims this run took over, put back as they were.

    `expire`: this run's other claims stay, expired, so they hold the listing window open until a run claims the files again.
    """

    def apply(state: EntityState, ours: set[str]) -> None:
        mine = {u: c for u, c in state.claims.items() if c.run_id == run_id and u in ours}
        state.claims = {u: c for u, c in state.claims.items() if u not in mine}
        for u, c in (restore or {}).items():
            if u in mine:  # not one it promoted: pruning may have dropped it
                state.claims.setdefault(u, c)
        for u, c in mine.items() if expire else ():
            c.expires_at = c.acquired_at
            state.claims.setdefault(u, c)
        state.updated_at = _now()

    _mutate(client, uri, claimed, apply)


def renew(client: StorageClient, uri: str, run_id: str, claimed: Loaded, held: Collection[str] = ()) -> list[str]:
    """The URIs of `held` this run no longer claims: another run took them over."""
    lost: list[str] = []

    def apply(state: EntityState, ours: set[str]) -> None:
        expires_at = _now(CLAIM_TTL_SECONDS)
        for u, c in state.claims.items():
            if c.run_id == run_id and u in ours:
                c.expires_at = expires_at
        state.updated_at = _now()
        # from the attempt that wrote
        lost[:] = [u for u in held if (c := state.claims.get(u)) is None or c.run_id != run_id]

    _mutate(client, uri, claimed, apply)
    return lost


def reset(client: StorageClient, uri: str, entity: str) -> bool:
    """Empty the state file, even a malformed one; False when there is none or it is empty."""
    stored = client.read(uri)
    if stored is None:
        return False
    try:
        if _is_empty(parse_state(entity, stored.body)):
            return False
    except FloeConfigError:
        pass  # malformed or another entity's: reset it anyway
    empty = dump_state(EntityState(entity, None, {}, {}))
    if client.write_conditional(uri, stored.version, empty) is None:
        raise FloeRunError(
            f"entity.name={entity} remote state changed while resetting: {uri}",
            code="run_state_conflict",
        )
    return True


def forget(
    client: StorageClient,
    uri: str,
    entity: str,
    files: list[str],
    unlisted: Callable[[EntityState, str], bool] | None = None,
) -> dict[str, FileState]:
    """Drop the named `files` entries so the next run claims them again; all or nothing, one conditional write.

    Refuses a URI that is not tracked, is under a live claim, or `unlisted` (the next run would not list it).
    """
    for loaded in _attempts(client, uri, entity):
        state, now = loaded.state, datetime.now(UTC)
        for u in files:
            if (claim := state.claims.get(u)) and _is_live(claim, now):
                raise FloeConfigError(
                    f"entity.name={entity} cannot forget {u}: claimed by run {claim.run_id} until {claim.expires_at}",
                    code="config_invalid_value",
                )
            if u not in state.files:
                retried = " (it has an expired claim: the next run retries it anyway)" if u in state.claims else ""
                raise FloeConfigError(
                    f"entity.name={entity} cannot forget {u}: not in the incremental state{retried}; use the exact URI `floe state inspect` prints",
                    code="config_invalid_value",
                )
            if unlisted and unlisted(state, u):
                raise FloeConfigError(
                    f"entity.name={entity} cannot forget {u}: its partition date is before the listing window, so the next run would not list it; use --full-refresh",
                    code="config_invalid_value",
                )
        removed = {u: state.files.pop(u) for u in dict.fromkeys(files)}  # a repeated --file names it once
        state.updated_at = _now()
        if _persist(client, uri, loaded) is not None:
            return removed
    raise _conflicted(entity)


def release_run(client: StorageClient, uri: str, entity: str, run_id: str) -> list[str]:
    """Expire the live claims of a run that died, as the TTL would; the URIs it held.

    Expired, not dropped: the next run needs them to tell whether the dead run had committed (`skip_committed`).
    """
    for loaded in _attempts(client, uri, entity):
        state, now = loaded.state, datetime.now(UTC)
        live = {u: c for u, c in state.claims.items() if _is_live(c, now)}
        held = [u for u, c in live.items() if c.run_id == run_id]
        if not held:
            runs = ", ".join(sorted({c.run_id for c in live.values()})) or "none"
            raise FloeConfigError(
                f"entity.name={entity} cannot release run {run_id}: it holds no live claim (runs that do: {runs})",
                code="config_invalid_value",
            )
        for u in held:
            live[u].expires_at = live[u].acquired_at
        state.updated_at = _now()
        if _persist(client, uri, loaded) is not None:
            return held
    raise _conflicted(entity)
