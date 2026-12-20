"""Apply one batch of events to the database in a single transaction."""
from __future__ import annotations

import io
import json
import logging
import threading
import time
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone

import fastavro

from .changes import REFETCH, RESYNC, UPSERT, ChangeOp, cdc_ops, platform_event_ops
from .config import Config, TopicConfig
from .loader import recognise_loaded, resync_object
from .rest import SalesforceRest
from .sinks import Sink, sink_class
from .sinks.base import LIVE

__all__ = ["RawEvent", "Repairer", "SchemaCache", "TopicProcessor", "TypeCache", "catchup_since", "open_sink",
           "resync_object"]

log = logging.getLogger(__name__)


class TypeCache:
    """Salesforce field types per object, from describe, refreshed once when an unknown field appears."""

    def __init__(self, rest: SalesforceRest | None):
        self.rest = rest
        self._types: dict[str, dict[str, str]] = {}
        self._refreshed: set[tuple[str, str]] = set()
        self._lock = threading.Lock()

    def __call__(self, sobject: str, field: str) -> str | None:
        if self.rest is None:
            return None
        with self._lock:
            if sobject not in self._types:
                self._types[sobject] = self.rest.field_types(sobject)
            types = self._types[sobject]
            if field not in types and (sobject, field) not in self._refreshed:
                self._refreshed.add((sobject, field))
                self._types[sobject] = types = self.rest.field_types(sobject, refresh=True)
            return types.get(field)


@dataclass
class RawEvent:
    replay_id: bytes
    schema_id: str
    payload: bytes


class SchemaCache:
    def __init__(self, fetch_schema_json):
        self._fetch = fetch_schema_json  # schema_id -> JSON string
        self._cache: dict[str, tuple[dict, object]] = {}

    def get(self, schema_id: str) -> tuple[dict, object]:
        if schema_id not in self._cache:
            raw = json.loads(self._fetch(schema_id))
            self._cache[schema_id] = (raw, fastavro.parse_schema(raw))
        return self._cache[schema_id]

    def decode(self, ev: RawEvent) -> tuple[dict, dict]:
        raw, parsed = self.get(ev.schema_id)
        return fastavro.schemaless_reader(io.BytesIO(ev.payload), parsed), raw


def event_to_ops(topic: TopicConfig, payload: dict, schema: dict, overflow_lookback: int) -> list[ChangeOp]:
    if topic.type == "cdc":
        return cdc_ops(payload, schema, overflow_lookback)
    return platform_event_ops(payload, topic)


class Repairer:
    """Background worker for whole-object re-reads (overflow events, expired replay
    positions, dead-lettered events, scheduled reconciliation).

    Work comes from the sf_repair_queue table, written in the same transaction as
    the checkpoint, so a restart never loses a pending re-read. Runs on its own
    connection so a long re-read never blocks the event stream."""

    def __init__(self, cfg: Config, rest: SalesforceRest, types: TypeCache, objects: list[str] | None = None,
                 poll_seconds: float = 5.0):
        self.cfg, self.rest, self.types = cfg, rest, types
        self.objects = objects or []
        self.poll_seconds = poll_seconds
        self.stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._announced: datetime | None = None
        self._recognise_after: dict[str, float] = {}  # object -> monotonic time of the next count check
        self._told_unloaded: set[str] = set()

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="repairer", daemon=True)
        self._thread.start()

    def _connect(self) -> Sink:
        return open_sink(self.cfg, self.types)

    def _loop(self) -> None:
        sink: Sink | None = None
        conn_errors: tuple[type[BaseException], ...] = sink_class(self.cfg.target.type).connection_errors
        while not self.stop.is_set():
            try:
                if sink is None or sink.closed:
                    sink = self._connect()
                self.schedule_reconcile(sink)
                job = sink.next_repair()
                if job is None:
                    self.stop.wait(self.poll_seconds)
                    continue
                self.run_job(sink, *job)
            except conn_errors:
                log.exception("repairer lost its target connection; reconnecting in 10 s")
                sink = None
                self.stop.wait(10)
            except Exception:  # noqa: BLE001 - keep the worker alive whatever happens
                log.exception("repairer loop error")
                self.stop.wait(10)

    def schedule_reconcile(self, sink: Sink, now: datetime | None = None) -> bool:
        """Queue the scheduled reconcile when it is due. Returns True if queued.

        The time of the last run is stored in the target, so restarts (and a
        laptop going to sleep) do not reset the schedule. On the very first
        start the clock starts now: the initial load is `bootstrap`'s job."""
        hours = self.cfg.sync.reconcile_interval_hours
        if not hours or not self.objects:
            return False
        now = now or datetime.now(timezone.utc)
        interval = timedelta(hours=hours)
        last = sink.get_state("last_scheduled_reconcile")
        if last is None:
            with sink.transaction():
                sink.set_state("last_scheduled_reconcile", now)
            log.info("scheduled reconcile every %s h; first run at %s", hours, (now + interval).isoformat())
            return False
        if now < last + interval:
            if self._announced != last:
                self._announced = last
                log.info("next scheduled reconcile at %s", (last + interval).isoformat())
            return False
        since = now - timedelta(hours=self.cfg.sync.reconcile_window_hours)
        # Only objects that had their initial load: for the others the difference
        # is the whole table, which is `bootstrap`'s job, not a nightly re-read.
        # Unknown (None) is queued as well: the job waits until the rows can be counted.
        skipped = [obj for obj in self.objects if self.is_loaded(sink, obj, recheck=True) is False]
        loaded = [obj for obj in self.objects if obj not in skipped]
        with sink.transaction():
            for obj in loaded:
                sink.enqueue_repair(obj, since, "scheduled reconcile")
            sink.set_state("last_scheduled_reconcile", now)
        log.info("scheduled reconcile queued for %d objects (rows modified since %s)", len(loaded),
                 since.isoformat())
        if skipped:
            log.warning("scheduled reconcile skipped for %s: no initial load yet (run `sfsync bootstrap`)",
                        ", ".join(skipped))
        return True

    def is_loaded(self, sink: Sink, sobject: str, recheck: bool = False) -> bool | None:
        """True once the object had its initial load, None if that could not be
        found out. An object without a stored state is checked by row counts (one
        API call); "not loaded" is remembered for six hours unless `recheck` is set."""
        state = sink.object_state(sobject)
        if state is not None:
            return state.state == LIVE
        now = time.monotonic()
        if not recheck and now < self._recognise_after.get(sobject, 0):
            return False
        loaded = recognise_loaded(self.rest, sink, sobject, count_deleted=self.cfg.sync.delete_mode != "hard")
        if loaded is False:  # only a real answer is remembered, never a failed count
            self._recognise_after[sobject] = now + 6 * 3600
        return loaded

    def run_job(self, sink: Sink, sobject: str, since: datetime | None, attempts: int, generation: int) -> None:
        state = sink.object_state(sobject)
        if state is not None and state.state != LIVE:
            # `bootstrap` queues its own catch-up and makes waiting jobs due when it ends.
            sink.fail_repair(sobject, "waiting for the initial load to finish", attempts)
            return
        if self.rest.api_low(self.cfg.sync.api_reserve_percent):
            sink.fail_repair(sobject, f"API allowance low ({self.rest.api_used} of {self.rest.api_max} used); "
                                      "waiting for it to recover", attempts)
            return
        loaded = True if state is not None else self.is_loaded(sink, sobject)
        if loaded is None:
            sink.fail_repair(sobject, "could not count rows in Salesforce to tell whether the object was loaded", attempts)
            return
        if not loaded:
            sink.finish_repair(sobject, generation)
            if sobject not in self._told_unloaded:
                self._told_unloaded.add(sobject)
                log.warning("re-read of %s dropped: the object has no initial load yet, so there is nothing "
                            "to repair (run `sfsync bootstrap --object %s`)", sobject, sobject)
            return
        try:
            n = resync_object(self.rest, sink, sobject, since, self.cfg.sync)
        except sink.connection_errors:
            raise
        except Exception as err:  # noqa: BLE001
            sink.reset_cache()
            log.exception("re-read of %s since %s failed (attempt %d); will retry", sobject, since, attempts + 1)
            sink.fail_repair(sobject, f"{type(err).__name__}: {err}", attempts)
            return
        sink.finish_repair(sobject, generation)
        log.info("re-read %s since %s: %d rows applied", sobject, since, n)


def open_sink(cfg: Config, type_lookup) -> Sink:
    """Open a new connection to the configured target."""
    return sink_class(cfg.target.type).open(cfg, type_lookup)


class TopicProcessor:
    def __init__(self, cfg: Config, topic: TopicConfig, sink: Sink, rest: SalesforceRest | None,
                 schemas: SchemaCache, repairer=None):
        self.cfg, self.topic, self.sink, self.rest = cfg, topic, sink, rest
        self.schemas = schemas

    def handle(self, events: list[RawEvent], latest_replay_id: bytes | None, isolate: bool = False) -> int:
        """Apply a batch atomically with its checkpoint. Returns events applied.

        isolate=True is the fallback after repeated failures: each event gets its
        own savepoint, and an event that still fails goes to sf_dead_letter (plus
        a queued re-read of its object) instead of blocking the stream."""
        if not events:
            if latest_replay_id:
                with self.sink.transaction():
                    self.sink.save_checkpoint(self.topic.name, latest_replay_id, None, 0)
            return 0
        last_ts: datetime | None = None
        dead = 0
        try:
            prepared = None if isolate else [self._prepare(ev) for ev in events]
            prefetched, skipped = ({}, {}) if isolate else self._prefetch(prepared)
            with self.sink.transaction():
                for sobject, (_ids, first_ts) in skipped.items():
                    since = (first_ts or datetime.now(timezone.utc)) \
                        - timedelta(seconds=self.cfg.sync.overflow_lookback_seconds)
                    self.sink.enqueue_repair(sobject, since, "API allowance low: unseen rows not looked up")
                for i, ev in enumerate(events):
                    if isolate:
                        try:
                            with self.sink.transaction():  # savepoint
                                payload, ops = self._prepare(ev)
                                self._apply(ev, payload, ops, {}, {})
                        except self.sink.connection_errors:
                            raise
                        except Exception as err:  # noqa: BLE001
                            self.sink.reset_cache()
                            dead += 1
                            self._dead_letter(ev, err)
                            continue
                    else:
                        payload, ops = prepared[i]
                        self._apply(ev, payload, ops, prefetched, skipped)
                    for op in ops:
                        last_ts = op.version_ts or last_ts
                self.sink.save_checkpoint(self.topic.name, events[-1].replay_id, last_ts, len(events) - dead)
        except Exception:
            self.sink.reset_cache()
            raise
        if last_ts:
            lag = (datetime.now(timezone.utc) - last_ts).total_seconds()
            log.info("%s: applied %d events, lag %.1f s", self.topic.name, len(events) - dead, lag)
        return len(events) - dead

    # ------------------------------------------------------------------
    def _prepare(self, ev: RawEvent) -> tuple[dict, list[ChangeOp]]:
        payload, schema = self.schemas.decode(ev)
        return payload, event_to_ops(self.topic, payload, schema, self.cfg.sync.overflow_lookback_seconds)

    def _prefetch(self, prepared) -> tuple[dict[tuple[str, str], dict | None], dict[str, tuple[set[str], datetime | None]]]:
        """Read everything the batch needs from REST before the transaction opens,
        so no database locks are held during the HTTP calls: gap and diff
        records, and records the mirror has never seen but that an update refers
        to. One call per object (per 2,000 Ids), however many events ask.

        Returns the records by (object, Id), and per object the unseen Ids that
        were *not* looked up because the API allowance is nearly used up, with
        the time of their first event."""
        wanted: dict[str, set[str]] = {}
        updated: dict[str, dict[str, datetime | None]] = {}  # object -> Id -> time of its first update
        created: set[tuple[str, str]] = set()
        for _, ops in prepared:
            for op in ops:
                if op.kind == REFETCH:
                    wanted.setdefault(op.sobject, set()).update(op.record_ids)
                elif op.kind == UPSERT and not op.partial:
                    created.update((op.sobject, i) for i in op.record_ids)
                elif op.kind == UPSERT:
                    for i in op.record_ids:
                        if (op.sobject, i) not in created:
                            updated.setdefault(op.sobject, {}).setdefault(i, op.version_ts)
        skipped: dict[str, tuple[set[str], datetime | None]] = {}
        for sobject, ids in updated.items():
            unseen = set(ids) - wanted.get(sobject, set())
            unseen -= self.sink.existing_ids(sobject, sorted(unseen))
            if not unseen:
                continue
            if self.rest is not None and self.rest.api_low(self.cfg.sync.api_reserve_percent):
                times = [ids[i] for i in unseen if ids[i] is not None]
                skipped[sobject] = (unseen, min(times) if times else None)
                log.warning("%s: API allowance low (%s of %s used); %d unseen %s rows not looked up, "
                            "a re-read is queued instead", self.topic.name, self.rest.api_used,
                            self.rest.api_max, len(unseen), sobject)
            else:
                wanted.setdefault(sobject, set()).update(unseen)
        out: dict[tuple[str, str], dict | None] = {}
        for sobject, ids in wanted.items():
            if self.rest is None:
                raise RuntimeError(f"{sobject} records need a REST re-read but no REST client is configured")
            found = {r["Id"]: r for r in self.rest.fetch_by_ids(sobject, sorted(ids))}
            for i in ids:
                out[(sobject, i)] = found.get(i)
        return out, skipped

    def _apply(self, ev: RawEvent, payload: dict, ops: list[ChangeOp], prefetched, skipped) -> None:
        if self.cfg.sync.keep_event_log:
            self.sink.log_event(self.topic.name, ev.replay_id, payload)
        for op in ops:
            if op.kind == RESYNC:
                self.sink.enqueue_repair(op.sobject, op.since, "overflow event")
            elif op.kind == REFETCH:
                self._refetch(op.sobject, op.record_ids, op.version_ts, prefetched)
            else:
                if op.kind == UPSERT and op.partial and op.sobject in skipped:
                    # Unseen rows that were not looked up: a row built from the changed
                    # fields alone would be incomplete, so leave it to the queued re-read.
                    keep = [i for i in op.record_ids if i not in skipped[op.sobject][0]]
                    if not keep:
                        continue
                    op = replace(op, record_ids=keep)
                missing = self.sink.apply(op, ev.replay_id)
                if missing:
                    self._refetch(op.sobject, missing, op.version_ts, prefetched)

    def _refetch(self, sobject: str, ids: list[str], version_ts: datetime | None, prefetched) -> None:
        if not ids:
            return
        todo = [i for i in ids if (sobject, i) not in prefetched]
        if todo:
            if self.rest is None:
                raise RuntimeError(f"{sobject} {todo[:3]} need a REST re-read but no REST client is configured")
            found = {r["Id"]: r for r in self.rest.fetch_by_ids(sobject, todo)}
            prefetched = {**prefetched, **{(sobject, i): found.get(i) for i in todo}}
        records = [prefetched[(sobject, i)] for i in ids if prefetched[(sobject, i)] is not None]
        gone = [i for i in ids if prefetched[(sobject, i)] is None]
        self.sink.apply_rest_records(sobject, records, floor_ts=version_ts)
        if gone:  # hard-deleted or emptied from the recycle bin
            self.sink.mark_missing_deleted(sobject, gone, version_ts)
        log.info("re-read %d %s records (%d gone)", len(ids), sobject, len(gone))

    def _dead_letter(self, ev: RawEvent, err: Exception) -> None:
        entity, ids, ts = None, None, None
        try:
            payload, _ = self.schemas.decode(ev)
            header = payload.get("ChangeEventHeader") or {}
            entity = header.get("entityName") or (self.topic.object or None)
            ids = list(header.get("recordIds") or []) or None
            ts = header.get("commitTimestamp")
        except Exception:  # noqa: BLE001 - undecodable: keep the raw bytes only
            pass
        log.error("%s: event %s moved to sf_dead_letter after repeated failures: %s",
                  self.topic.name, ev.replay_id.hex(), err)
        self.sink.dead_letter(self.topic.name, ev.replay_id, ev.schema_id, ev.payload, entity, ids,
                              f"{type(err).__name__}: {err}")
        if entity:
            since = (datetime.fromtimestamp(ts / 1000, tz=timezone.utc) if ts else datetime.now(timezone.utc)) \
                - timedelta(seconds=self.cfg.sync.overflow_lookback_seconds)
            self.sink.enqueue_repair(entity, since, "dead-lettered event")


def catchup_since(last_event_ts: datetime | None, updated_at: datetime, lookback_seconds: int) -> datetime:
    base = last_event_ts or updated_at
    return base - timedelta(seconds=lookback_seconds)
