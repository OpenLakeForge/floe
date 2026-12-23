"""The incremental `file` mode of an entity run: claim the inputs, renew the claims, promote or release them, and where the state lives."""

import threading
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from floe.config.profile import state_ident
from floe.config.storage import StoragesConfig
from floe.config.types import EntityConfig
from floe.errors import FloeRunError
from floe.report.summary import run_outcome
from floe.run.events import Emitter
from floe.state import (
    CLAIM_TTL_SECONDS,
    Claim,
    EntityState,
    FileState,
    Loaded,
    claim_all,
    claim_inputs,
    promote,
    release,
    renew,
)
from floe.storage.inputs import InputFile, input_hash, suffixes_for_format
from floe.storage.local import LocalClient
from floe.storage.paths import normalize_local_path
from floe.storage.resolve import resolve_path, storage_client
from floe.storage.types import StorageClient
from floe.write.outputs import keyed_part

if TYPE_CHECKING:
    from deltalake import DeltaTable
    from pyiceberg.table import Table

RENEW_INTERVAL_S = float(min(max(CLAIM_TTL_SECONDS // 3, 1), 300))
_SEPARATORS = "/\\"


def _parent(value: str) -> str | None:
    i = max(value.rfind(s) for s in _SEPARATORS)
    return None if i < 0 else value[: max(i, 1)]


def _source_root(raw: str, fmt: str, resolved: Path | None) -> str:
    """The directory the default state lives under."""
    trimmed = raw.rstrip(_SEPARATORS)
    if not trimmed:
        return ""
    cut = next((i for i, c in enumerate(trimmed) if c in "*?["), -1)
    if cut >= 0:
        prefix = trimmed[:cut]
        done = prefix if not prefix or prefix[-1] in _SEPARATORS else _parent(prefix) or prefix
        return done.rstrip(_SEPARATORS)
    if resolved and resolved.is_dir():  # a remote source has no local path to probe
        return trimmed
    if (resolved and resolved.is_file()) or trimmed.lower().endswith(tuple(suffixes_for_format(fmt))):
        # a bare filename lives in the config dir
        return (_parent(trimmed) or ".").rstrip(_SEPARATORS)
    return trimmed


def source_dir(entity: EntityConfig, config_dir: Path, storages: StoragesConfig | None, field: str) -> str:
    """The source root the default state lives under, as configured; "" or "." is the storage's base."""
    src = entity.source
    source_uri, _ = resolve_path(storages, config_dir, src.storage, src.path, field)
    local = source_uri.startswith("local://")
    return _source_root(src.path, src.format, Path(source_uri.removeprefix("local://")) if local else None)


def state_uri(
    entity: EntityConfig, config_dir: Path, storages: StoragesConfig | None = None
) -> tuple[str, StorageClient]:
    """`state.path` if set (a URI on the source storage, else local), else `<source root>/.floe/state/<domain>/<name>/state.json` on the source storage."""
    src, field = entity.source, f"entity.name={entity.name} entity.state.path"
    custom = entity.state and entity.state.path
    if entity.state and entity.state.storage and custom:
        uri, definition = resolve_path(storages, config_dir, entity.state.storage, custom, field)
        return uri, storage_client(definition)
    if custom and "://" not in custom:
        return f"local://{normalize_local_path(config_dir / custom)}", LocalClient()
    if not custom:
        root = source_dir(entity, config_dir, storages, field)
        tail = f".floe/state/{state_ident(entity)}/state.json"
        custom = f"{root}/{tail}" if root and root != "." else tail
    uri, definition = resolve_path(storages, config_dir, src.storage, custom, field)
    return uri, storage_client(definition)


def skipped_report(uri: str, reason: str, warning: str | None = None, status: str = "skipped") -> dict[str, Any]:
    """A file that was not read; `status` "failed" counts `warning` as the error."""
    failed = status == "failed"
    mismatch: dict[str, Any] = {
        "declared_columns_count": 0,
        "input_columns_count": 0,
        "missing_columns": [],
        "extra_columns": [],
        "mismatch_action": "none",
    }
    if warning:
        mismatch["warning"] = warning
    return {
        "input_file": uri,
        "status": status,
        "row_count": 0,
        "accepted_count": 0,
        "rejected_count": 0,
        "skip_reason": reason,
        "mismatch": mismatch,
        "output": {
            "accepted_path": None,
            "rejected_path": None,
            "errors_path": None,
            "archived_path": None,
        },
        "validation": {
            "errors": int(failed),
            "warnings": int(bool(warning) and not failed),
            "rules": [],
        },
    }


def skipped_reports(
    entity: EntityConfig,
    already: list[tuple[InputFile, FileState]],
    active: list[str],
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for f, rec in already:
        if (rec.size, rec.mtime) == (f.source_size, f.source_mtime):
            out.append(skipped_report(f.source_uri, "already_ingested"))
            continue
        change = (
            f"{f.source_uri} (recorded size={rec.size}, mtime={rec.mtime}; current size={f.source_size}, mtime={f.source_mtime}); "
            f"run `floe state forget --entity {entity.name} --file {f.source_uri}` to re-ingest it"
        )
        if entity.incremental.on_changed_file == "fail":
            msg = (
                f"entity.name={entity.name} incremental.on_changed_file=fail previously ingested file changed: {change}"
            )
            out.append(skipped_report(f.source_uri, "already_ingested_changed", msg, "failed"))
            continue
        msg = f"entity.name={entity.name} incremental_mode=file skipping previously ingested file with changed metadata: {change}"
        out.append(skipped_report(f.source_uri, "already_ingested_changed", msg))
    out += [
        skipped_report(
            u,
            "active_claim",
            f"entity.name={entity.name} incremental_mode=file skipping file claimed by another active run: {u}",
        )
        for u in active
    ]
    return out


def _emit_skipped(emit: Emitter, entity: str, reports: list[dict[str, Any]]) -> None:
    for r in reports:
        emit(
            "file_finished",
            entity=entity,
            input=r["input_file"],
            status=r["status"],
            skip_reason=r["skip_reason"],
            rows=0,
            accepted=0,
            rejected=0,
            elapsed_ms=0,
        )


def marker(entity: EntityConfig, file: InputFile, acquired_at: str) -> str:
    """The name of the first accepted part of `file` under a claim taken at `acquired_at`, its commit marker.

    A takeover keeps the claim's `acquired_at`, so a retry derives the dead run's name; a fresh claim gives a new one.
    """
    return keyed_part(f"{input_hash(entity, [file])}:{acquired_at}", 0, "parquet")


class Incremental:
    """Claims the entity's inputs, renews the claims while it runs, then promotes or releases them."""

    def __init__(
        self,
        entity: EntityConfig,
        config_dir: Path,
        run_id: str,
        full_refresh: bool = False,
        storages: StoragesConfig | None = None,
    ) -> None:
        self.entity, self.config_dir, self.run_id = entity, config_dir, run_id
        self.storages = storages
        self.full_refresh = full_refresh
        self.client: StorageClient = LocalClient()
        self.uri = ""
        self.claimed: Loaded | None = None
        self.expired: dict[str, Claim] = {}  # the dead runs' claims this run took over
        # `on_changed_file: reprocess`: the records this run replaces, by URI
        self.reprocessed: dict[str, FileState] = {}
        # the file reports, set once the sink step is done
        self.committed: list[dict[str, Any]] | None = None
        self.writing = False  # the accepted sink write started
        self.advance: Callable[[EntityState, list[str]], None] | None = None
        self.dated: Callable[[str], date | None] | None = None  # an input's partition date
        # the resolved source root and accepted target
        self.binding: dict[str, str] | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def bind(self, accepted: str) -> None:
        """The run's binding: the default state's source root, resolved, and the accepted target."""
        e, field = self.entity, f"entity.name={self.entity.name} source.storage"
        root = source_dir(e, self.config_dir, self.storages, field)
        source, _ = resolve_path(self.storages, self.config_dir, e.source.storage, "" if root == "." else root, field)
        self.binding = {"source": source.rstrip("/"), "accepted": accepted}

    def claim(self, inputs: list[InputFile], emit: Emitter) -> tuple[list[InputFile], list[dict[str, Any]]]:
        """The inputs left to process and the reports of the skipped ones; `row` mode and a full refresh never skip."""
        e = self.entity
        if e.incremental_mode != "file":
            return inputs, []
        self.uri, self.client = state_uri(e, self.config_dir, self.storages)
        if self.full_refresh:
            # `expired` holds the claims it replaced, which `release` restores if the refresh wrote nothing
            claimed, self.expired = claim_all(self.client, self.uri, e.name, self.run_id, inputs)
            self._hold(claimed, emit)
            return inputs, []
        got = claim_inputs(
            self.client,
            self.uri,
            e.name,
            self.run_id,
            inputs,
            e.sink.write_mode.startswith("merge"),
            self.dated,
            e.incremental.on_changed_file == "reprocess",
            self.binding,
        )
        reports = skipped_reports(e, got.already_processed, got.active_claims)
        _emit_skipped(emit, e.name, reports)
        self.expired = got.expired
        if got.claimed:
            done = got.claimed.state.files
            self.reprocessed = {f.source_uri: done[f.source_uri] for f in got.pending if f.source_uri in done}
            self._hold(got.claimed, emit)
        return got.pending, reports

    def skip_committed(
        self, table: "Table | DeltaTable | None", pending: list[InputFile], emit: Emitter
    ) -> list[dict[str, Any]]:
        """Retry guard (append): the reports of the pending inputs a dead run already committed, before any is read.

        `file` mode re-derives each dead run's batch from its expired claims (by `run_id`, with their size and mtime),
        so a retry that also holds new inputs still matches; it looks back to that run's claim. Of that batch it skips
        only the inputs whose size and mtime are still the claim's. Other modes match the whole set.
        """
        e = self.entity
        if table is None or not pending or self.full_refresh:
            return []
        find: Callable[..., bool | None]  # by table kind
        if e.sink.accepted.format == "delta":
            from floe.delta.guard import (
                committed as find,  # lazy: a table exists only with the delta extra
            )
        else:
            from floe.iceberg.write import (
                find_committed as find,  # lazy: a table exists only with the iceberg extra
            )

        if e.incremental_mode != "file":
            done = pending if find(table, input_hash(e, pending)) else []
            return self._skipped(done, emit)
        ours = {f.source_uri for f in pending}
        runs: dict[str, dict[str, Claim]] = {}
        for u, c in self.expired.items():
            runs.setdefault(c.run_id, {})[u] = c
        committed: set[str] = set()
        for claims in runs.values():
            if ours.isdisjoint(claims):
                continue  # new inputs, or a reload after `floe state reset`
            since = min(datetime.fromisoformat(c.acquired_at) for c in claims.values())
            batch = [InputFile(u, "", "", c.size, c.mtime) for u, c in claims.items()]
            found = find(table, input_hash(e, batch), since)
            # fail closed; `run_entity` releases, which puts the dead runs' claims back so the next run fails too
            if found is None:
                raise FloeRunError(
                    f"entity.name={e.name} cannot tell whether a run that died after claiming its inputs at {since} "
                    "committed them: the table's snapshots since then were expired (retention floor: 7 days and at least "
                    "10 snapshots); run `floe state reset` for the entity, then rerun",
                    code="run_state_conflict",
                )
            if found:
                committed |= claims.keys() & ours
        # a file replaced since the dead run's claim is read again, as `skip_published` does
        done = [
            f
            for f in pending
            if f.source_uri in committed
            and ((c := self.expired[f.source_uri]).size, c.mtime) == (f.source_size, f.source_mtime)
        ]
        return self._settle(done, emit)

    def skip_published(self, pending: list[InputFile], parts: list[str], emit: Emitter) -> list[dict[str, Any]]:
        """Retry guard (Parquet append, unique keys, `file` mode): the reports of the pending inputs whose marker
        part a dead run published, before any is read; `parts` is the accepted output's listing.

        A file's marker is published after its other parts, so a listed one means the whole file is there.
        """
        names = {u.rpartition("/")[2] for u in parts}
        done = [
            f
            for f in pending
            if (c := self.expired.get(f.source_uri))
            and (c.size, c.mtime) == (f.source_size, f.source_mtime)
            and marker(self.entity, f, c.acquired_at) in names
        ]
        return self._settle(done, emit)

    def markers(self, pending: list[InputFile]) -> list[str]:
        """The marker part name of each pending input, from this run's claim on it."""
        claims = self.claimed.state.claims if self.claimed else {}
        return [marker(self.entity, f, claims[f.source_uri].acquired_at) for f in pending]

    def claimed_ms(self, pending: list[InputFile]) -> int | None:
        """The oldest claim of `pending` in epoch ms, the version of a Delta commit's `txn`; None without claims."""
        claims = self.claimed.state.claims if self.claimed else {}
        at = [datetime.fromisoformat(c.acquired_at) for f in pending if (c := claims.get(f.source_uri))]
        return int(min(at).timestamp() * 1000) if at else None

    def fence(self, pending: list[InputFile]) -> None:
        """Just before the sink commits: renew this run's claims on `pending`, or fail if another run took one over.

        A run that stalled past its lease may have lost a claim; the new owner's rows must not be overwritten.
        ponytail: the claim is checked, not the commit fenced; a stall over the TTL between here and the commit still slips through.
        """
        if self.claimed and (
            lost := renew(self.client, self.uri, self.run_id, self.claimed, [f.source_uri for f in pending])
        ):
            raise FloeRunError(
                f"entity.name={self.entity.name} incremental_mode=file this run's claim expired and another run took over: {', '.join(lost)}; nothing was committed",
                code="run_state_conflict",
            )

    def _settle(self, done: list[InputFile], emit: Emitter) -> list[dict[str, Any]]:
        # promote now, so a later failure of the other inputs can't release them
        if done and self.claimed:
            promote(
                self.client,
                self.uri,
                self.run_id,
                self.claimed,
                only={f.source_uri for f in done},
                advance=self.advance,
            )
        return self._skipped(done, emit)

    def _skipped(self, files: list[InputFile], emit: Emitter) -> list[dict[str, Any]]:
        reports = [skipped_report(f.source_uri, "already_committed") for f in files]
        _emit_skipped(emit, self.entity.name, reports)
        return reports

    def _hold(self, claimed: Loaded, emit: Emitter) -> None:
        self.claimed = claimed
        self._thread = threading.Thread(target=self._beat, args=(emit,), daemon=True)
        self._thread.start()

    def _beat(self, emit: Emitter) -> None:
        while not self._stop.wait(RENEW_INTERVAL_S):
            try:  # a failed renewal never aborts the run: the next beat retries it
                if self.claimed:
                    renew(self.client, self.uri, self.run_id, self.claimed)
            except Exception as e:  # noqa: BLE001 -- any renewal failure is reported, never fatal
                emit(
                    "log",
                    log_level="warn",
                    code="heartbeat_failed",
                    message=f"entity.name={self.entity.name} claim renewal failed: {e}",
                    entity=self.entity.name,
                    input=None,
                )

    def _end(self) -> Loaded | None:
        self._stop.set()
        if self._thread:
            self._thread.join()
        claimed, self.claimed = self.claimed, None
        return claimed

    def release(self) -> None:
        """The dead runs' claims this run took over go back: the next run checks them again.

        A full refresh puts back the claims it replaced only if it wrote nothing, as its overwrite drops their rows
        and the retry guard would find their run's snapshot behind it.

        A failure after the sink write started and before the sink step was done may follow a commit (one whose
        outcome is unknown, or a failure after it): this run's claims stay, expired as a dead run's, so the next run's
        guard looks for its commit instead of reading the files again. The dead runs' claims it took over are not put
        back: the guard found their batch uncommitted, and this run's claims keep their `acquired_at`. A full refresh
        took them over unchecked and with a new `acquired_at`, so it puts them back and leaves no claims of its own.
        """
        if claimed := self._end():
            unknown = self.writing and self.committed is None and not (self.full_refresh and self.expired)
            restore = {} if unknown or (self.full_refresh and self.committed is not None) else self.expired
            # an older day's released file stays listed for a retry
            release(
                self.client,
                self.uri,
                self.run_id,
                claimed,
                restore,
                unknown or (self.advance is not None and not self.full_refresh),
            )

    def finish(self, files: list[dict[str, Any]]) -> None:
        """Promote unless the entity failed (success, warnings and rejected all commit).

        An abort still writes the files before it, so it promotes those and releases the rest;
        under `overwrite` it releases them all, as the retry rebuilds the output from every file.
        """
        # a file failed unread (`on_changed_file: fail`) holds no claim, so the others still promote
        status, _ = run_outcome([f["status"] for f in files if "skip_reason" not in f])
        if status == "failed" or (status == "aborted" and self.entity.sink.write_mode == "overwrite"):
            return self.release()
        if claimed := self._end():
            only = {f["input_file"] for f in files if f["status"] != "aborted"} if status == "aborted" else None
            promote(self.client, self.uri, self.run_id, claimed, self.full_refresh, only, self.advance, self.binding)
            if only is not None:  # the aborted day's released files stay listed for a retry
                release(
                    self.client,
                    self.uri,
                    self.run_id,
                    claimed,
                    self.expired,
                    self.advance is not None and not self.full_refresh,
                )
