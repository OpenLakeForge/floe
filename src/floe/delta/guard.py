"""The retry guard of a Delta append: the `txn` action `floe:<input_hash>` stamped on the commit, and its lookup."""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportMissingTypeStubs=false
# ^ deltalake ships no usable type stubs

import re
import time
from datetime import datetime, timedelta

from deltalake import CommitProperties, DeltaTable, Transaction

_RETENTION = "delta.setTransactionRetentionDuration"
# every unit delta-rs 1.6.6 parses (`parse_interval`, crates/core/src/table/config.rs), in microseconds
_MICROS = {
    "nanosecond": 1e-3,
    "microsecond": 1,
    "millisecond": 1e3,
    "second": 1e6,
    "minute": 60e6,
    "hour": 3600e6,
    "day": 86400e6,
    "week": 604800e6,
}


_LEGACY = 1  # the constant `txn` version before the `txn` carried the claim time


def _ms(at: datetime) -> int:
    return int(at.timestamp() * 1000)


def stamp(run_id: str, input_hash: str | None, claimed_ms: int | None = None) -> CommitProperties:
    """`floe.run_id` always; with a hash also `floe.input_hash` and the `txn` (always with `last_updated`, or delta-rs never expires it).

    The `txn` version is the claim's `acquired_at` in epoch ms, so `committed` can tell this run's commit from an
    older one of the same batch; no claim (a non-`file` mode) stamps now.
    """
    meta = {"floe.run_id": run_id}
    if input_hash is None:
        return CommitProperties(custom_metadata=meta)
    meta["floe.input_hash"] = input_hash
    return CommitProperties(
        custom_metadata=meta,
        app_transactions=[
            Transaction(f"floe:{input_hash}", claimed_ms or int(time.time() * 1000), int(time.time() * 1000))
        ],
    )


def _retention(table: DeltaTable) -> timedelta | None:
    """The table's `delta.setTransactionRetentionDuration` (`interval 2 days`); None when unset, zero when set but unreadable (any `txn` may be gone)."""
    raw = table.metadata().configuration.get(_RETENTION)
    if raw is None:
        return None
    found = re.fullmatch(r"interval\s+(\d+)\s+([a-z]+?)s?", raw.strip())
    try:
        return (
            timedelta(microseconds=int(found[1]) * _MICROS[found[2]]) if found and found[2] in _MICROS else timedelta(0)
        )
    except OverflowError:
        return timedelta(0)


def committed(table: DeltaTable, input_hash: str, since: datetime | None = None) -> bool | None:
    """Whether the table holds the `txn` of `input_hash`; it is read from the table state, not the history.

    With `since`, only a `txn` stamped at or after it counts: an older one is an earlier load of the same batch.
    A `txn` from before that (version 1) still counts, as it did.

    None when `since`, the claim's `acquired_at`, is older than the table's transaction retention, or the retention
    is set but unreadable: the `txn` may have been expired, so the answer is unknown.
    """
    found = table.transaction_version(f"floe:{input_hash}")
    # a `txn` stamped before the claim time was used has version 1 and no time: it keeps the old meaning (any match), so a run that
    # committed and died across the upgrade is not appended twice
    if found is not None and (since is None or found == _LEGACY or found >= _ms(since)):
        return True
    keep = _retention(table)
    return None if since is not None and keep is not None and datetime.now(since.tzinfo) - since > keep else False
