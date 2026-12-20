"""The sink interface: everything the sync engine needs from a target store.

A sink stores two kinds of data:

* **Mirror rows**: one table (or collection, index, ...) per Salesforce object,
  keyed by the record Id, with a version timestamp. Writes must only land when
  they are at least as new as what is stored (``version_ts``), so replays and
  out-of-order repairs are safe.
* **Service state**: the replay checkpoint per topic, the repair queue and the
  dead letters. These must commit in the **same transaction** as the rows of a
  batch, otherwise a crash can skip or re-apply events.

So a sink needs a transactional store. PostgreSQL is the reference
implementation (``sfsync.sinks.postgres``); any database with transactions and
upserts (MySQL, SQL Server, Snowflake, ...) can implement the same contract.
Targets without transactions (Kafka, S3, a webhook) are better fed from the
PostgreSQL mirror than written directly.

To add a sink: subclass :class:`Sink` and :class:`TopicLock`, then register the
class either in ``sfsync.sinks.BUILTIN`` or through the ``sfsync.sinks`` entry
point group of your own package:

    [project.entry-points."sfsync.sinks"]
    mysql = "my_package.mysql_sink:MySQLSink"

and set ``target.type: mysql`` in the config.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar

from ..changes import ChangeOp

if TYPE_CHECKING:
    from ..config import Config

TypeLookup = Callable[[str, str], "str | None"]  # (sobject, field) -> Salesforce type or None
Checkpoint = tuple[bytes, "datetime | None", datetime]  # replay_id, last_event_ts, updated_at
RepairJob = tuple[str, "datetime | None", int, int]  # sobject, since (None = all rows), attempts, generation


LOADING, LIVE = "loading", "live"


@dataclass
class ObjectState:
    """Whether an object has had its initial load. No stored state at all means
    the object was never loaded: its table only holds rows that events touched."""
    state: str  # LOADING while `bootstrap` runs, LIVE once every row has been loaded
    job_id: str | None = None  # Bulk API query job of a load in progress
    locator: str | None = None  # where that load resumes
    rows: int = 0  # rows loaded so far
    started_at: datetime | None = None
    loaded_at: datetime | None = None


class TopicLock(ABC):
    """Guarantees that only one running copy consumes a topic. A second copy waits
    on :meth:`try_acquire` as a hot standby."""

    @abstractmethod
    def try_acquire(self) -> bool:
        """Take the lock if free. Returns False if another copy holds it."""

    @abstractmethod
    def check(self) -> None:
        """Raise if the lock may have been lost (e.g. its connection died).
        Called before every commit."""

    @abstractmethod
    def close(self) -> None:
        """Release the lock and its resources."""


class Sink(ABC):
    #: Exceptions meaning "the store is unreachable": the engine reconnects
    #: instead of counting them as a bad batch.
    connection_errors: ClassVar[tuple[type[BaseException], ...]] = (ConnectionError,)

    # ------------------------------------------------------------------ lifecycle
    @classmethod
    @abstractmethod
    def open(cls, cfg: Config, type_lookup: TypeLookup) -> Sink:
        """Open a new sink with its own connection. The engine opens one per topic
        plus one for the background repairer, so sinks are never shared across threads."""

    @classmethod
    @abstractmethod
    def open_lock(cls, cfg: Config, key: str) -> TopicLock:
        """Return a lock for ``key`` (one per topic)."""

    @property
    @abstractmethod
    def closed(self) -> bool: ...

    @abstractmethod
    def close(self) -> None: ...

    @abstractmethod
    def ping(self) -> None:
        """Raise if the store is unreachable (used by ``check``)."""

    @abstractmethod
    def transaction(self) -> AbstractContextManager:
        """Context manager for one transaction. Must nest: an inner call is a
        savepoint whose failure rolls back only its own work."""

    @abstractmethod
    def init_base(self) -> None:
        """Create the service tables (checkpoint, repair queue, dead letter, event log)."""

    def reset_cache(self) -> None:
        """Forget cached metadata after a rolled-back transaction."""

    # ------------------------------------------------------------------ mirror rows
    @abstractmethod
    def apply(self, op: ChangeOp, replay_id: bytes | None = None) -> list[str]:
        """Apply an UPSERT or DELETE op. Creates the table and new columns as needed.
        Returns the Ids of rows inserted from a *partial* update (rows never seen
        before): the engine re-reads those through REST."""

    @abstractmethod
    def apply_rest_records(self, sobject: str, records: list[dict[str, Any]],
                           floor_ts: datetime | None = None) -> int:
        """Upsert full records read through REST. Version is ``SystemModstamp``,
        raised to ``floor_ts`` when given. Returns rows written."""

    @abstractmethod
    def mark_missing_deleted(self, sobject: str, ids: list[str], version_ts: datetime | None) -> None:
        """Mark records that no longer exist in Salesforce as deleted."""

    def existing_ids(self, sobject: str, ids: list[str]) -> set[str]:
        """Which of these record Ids already have a row. The engine asks once per
        batch so that it can read every unseen record in one REST call. The
        default (all of them) falls back to one read per event."""
        return set(ids)

    def count_rows(self, sobject: str) -> int | None:
        """Rows in the object's mirror table (deleted ones included), or None if unknown."""
        return None

    # ------------------------------------------------------------------ load state
    def object_state(self, sobject: str) -> ObjectState | None:
        """The object's load state, or None if it was never loaded. Sinks that do
        not track it report every object as live."""
        return ObjectState(LIVE)

    def set_object_state(self, sobject: str, state: ObjectState) -> None:
        """Store the load state. Setting LIVE also makes queued re-reads of the
        object due now (they wait while a load is running). The default stores
        nothing, which fits the default `object_state`: every object is live, and
        an interrupted load starts over."""
        return None

    # ------------------------------------------------------------------ service state
    @abstractmethod
    def load_checkpoint(self, topic: str) -> Checkpoint | None: ...

    @abstractmethod
    def save_checkpoint(self, topic: str, replay_id: bytes, last_event_ts: datetime | None,
                        n_events: int) -> None: ...

    @abstractmethod
    def enqueue_repair(self, sobject: str, since: datetime | None, reason: str) -> None:
        """Persist a pending re-read. Requests for one object merge into the earliest
        ``since`` (None wins) and bump the job's generation."""

    @abstractmethod
    def next_repair(self) -> RepairJob | None:
        """The next due re-read, or None."""

    @abstractmethod
    def finish_repair(self, sobject: str, generation: int) -> None:
        """Remove the job, unless a new request was merged in while it ran
        (its generation no longer matches): then it stays queued."""

    @abstractmethod
    def fail_repair(self, sobject: str, error: str, attempts: int) -> None:
        """Record a failure and push the next attempt back (exponential backoff)."""

    @abstractmethod
    def dead_letter(self, topic: str, replay_id: bytes, schema_id: str, payload: bytes,
                    entity: str | None, record_ids: list[str] | None, error: str) -> None: ...

    @abstractmethod
    def get_state(self, key: str) -> datetime | None:
        """A stored timestamp (e.g. ``last_scheduled_reconcile``), or None."""

    @abstractmethod
    def set_state(self, key: str, value: datetime) -> None: ...

    def log_event(self, topic: str, replay_id: bytes, payload: dict[str, Any]) -> None:
        """Store a raw decoded event (only when ``sync.keep_event_log`` is on)."""
        raise NotImplementedError(f"{type(self).__name__} does not support keep_event_log")
