"""PostgreSQL writer: mirror tables, checkpoints and the optional event log.

Every mirror table has one column per Salesforce field (lower-cased API name)
plus system columns:

    id              text primary key (18-character Salesforce Id)
    _sf_deleted     boolean   true once the record is deleted in Salesforce
    _sf_version_ts  timestamptz  commit time of the last change applied
    _sf_replay_id   bytea     replay Id of the event that wrote the row (null from REST)
    _sf_synced_at   timestamptz  when this service last wrote the row

Writes only land when they are at least as new as the row (_sf_version_ts),
so replays, overlaps with the initial load and out-of-order repairs are safe.
"""
from __future__ import annotations

import json
import logging
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any

import psycopg
from psycopg import sql

from ..changes import DELETE, UPSERT, ChangeOp
from .base import LIVE, ObjectState, Sink, TopicLock, TypeLookup

log = logging.getLogger(__name__)

STAGE_MIN_ROWS = 50  # re-read pages at least this large are merged in one statement

SYSTEM_COLUMNS = ("id", "_sf_deleted", "_sf_version_ts", "_sf_replay_id", "_sf_synced_at")

PG_TYPES = {
    "boolean": "boolean",
    "int": "bigint",
    "long": "bigint",
    "double": "numeric",
    "currency": "numeric",
    "percent": "numeric",
    "date": "date",
    "datetime": "timestamptz",
    "time": "time",
}  # everything else (id, reference, string, picklist, textarea, email, ...) -> text


def pg_type_for(sf_type: str | None, sample: Any) -> str:
    if sf_type:
        return PG_TYPES.get(sf_type, "text")
    if isinstance(sample, bool):
        return "boolean"
    if isinstance(sample, (int, float, Decimal)):
        return "numeric"
    return "text"


def convert(value: Any, pg_type: str) -> Any:
    """Convert an Avro or JSON value into what the column expects."""
    if value is None:
        return None
    if pg_type == "timestamptz":
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
        s = str(value).replace("Z", "+00:00")
        if len(s) > 5 and s[-5] in "+-" and s[-3] != ":":
            s = s[:-2] + ":" + s[-2:]
        return datetime.fromisoformat(s)
    if pg_type == "date":
        if isinstance(value, int):
            # CDC sends dates as days since epoch; guard against millisecond values.
            if abs(value) > 1_000_000:
                return datetime.fromtimestamp(value / 1000, tz=timezone.utc).date()
            return date(1970, 1, 1) + timedelta(days=value)
        return date.fromisoformat(str(value)[:10])
    if pg_type == "time":
        if isinstance(value, int):  # milliseconds after midnight
            return (datetime(1970, 1, 1) + timedelta(milliseconds=value)).time()
        return time.fromisoformat(str(value).rstrip("Z"))
    if pg_type == "numeric":
        return Decimal(str(value))
    if pg_type == "bigint":
        return int(Decimal(value)) if isinstance(value, str) else int(value)
    if pg_type == "boolean":
        if isinstance(value, str):  # CSV values from the Bulk API
            return value.strip().lower() == "true"
        return bool(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def connect_db(dsn: str) -> psycopg.Connection:
    """Autocommit connection with timeouts, so a blocked lock or a dead network
    fails fast instead of hanging the stream."""
    return psycopg.connect(dsn, autocommit=True, connect_timeout=15,
                           options="-c lock_timeout=30s -c statement_timeout=10min",
                           keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3)


class PostgresTopicLock(TopicLock):
    """Session-level advisory lock on its own connection."""

    def __init__(self, dsn: str, key: str):
        self.dsn, self.key = dsn, key
        self.conn: psycopg.Connection | None = None

    def try_acquire(self) -> bool:
        if self.conn is None or self.conn.closed:
            self.conn = connect_db(self.dsn)
        return bool(self.conn.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (self.key,)).fetchone()[0])

    def check(self) -> None:
        if self.conn is None:
            raise RuntimeError("lock not held")
        self.conn.execute("SELECT 1")

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:  # noqa: BLE001
                pass
        self.conn = None


class PostgresSink(Sink):
    connection_errors = (psycopg.OperationalError,)

    def __init__(self, conn: psycopg.Connection, schema: str, table_for: Callable[[str], str],
                 type_lookup: TypeLookup, delete_mode: str = "soft"):
        self.conn = conn
        self.schema = schema
        self.table_for = table_for
        self.type_lookup = type_lookup
        self.delete_mode = delete_mode
        self._columns: dict[str, dict[str, str]] = {}  # table -> column -> pg type

    # ------------------------------------------------------------------ lifecycle
    @classmethod
    def open(cls, cfg, type_lookup: TypeLookup) -> PostgresSink:
        return cls(connect_db(cfg.target.dsn), cfg.target.schema, cfg.table_for, type_lookup,
                   cfg.sync.delete_mode)

    @classmethod
    def open_lock(cls, cfg, key: str) -> PostgresTopicLock:
        return PostgresTopicLock(cfg.target.dsn, key)

    @property
    def closed(self) -> bool:
        return bool(self.conn.closed)

    def close(self) -> None:
        self.conn.close()

    def ping(self) -> None:
        self.conn.execute("SELECT 1")

    def transaction(self) -> AbstractContextManager:
        return self.conn.transaction()

    # ------------------------------------------------------------------ DDL
    def init_base(self) -> None:
        with self.conn.transaction():
            self.conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(self.schema)))
            self.conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {}.sf_sync_checkpoint (
                    topic           text PRIMARY KEY,
                    replay_id       bytea NOT NULL,
                    last_event_ts   timestamptz,
                    events_total    bigint NOT NULL DEFAULT 0,
                    updated_at      timestamptz NOT NULL DEFAULT now()
                )""").format(sql.Identifier(self.schema)))
            self.conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {}.sf_repair_queue (
                    sobject         text PRIMARY KEY,
                    since           timestamptz,          -- null = every row
                    reason          text,
                    attempts        int NOT NULL DEFAULT 0,
                    last_error      text,
                    next_attempt_at timestamptz NOT NULL DEFAULT now(),
                    created_at      timestamptz NOT NULL DEFAULT now(),
                    generation      bigint NOT NULL DEFAULT 0  -- bumped on every request
                )""").format(sql.Identifier(self.schema)))
            self.conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {}.sf_sync_state (
                    key         text PRIMARY KEY,
                    value       timestamptz NOT NULL,
                    updated_at  timestamptz NOT NULL DEFAULT now()
                )""").format(sql.Identifier(self.schema)))
            self.conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {}.sf_object_state (
                    sobject     text PRIMARY KEY,
                    state       text NOT NULL,          -- loading | live; no row = never loaded
                    job_id      text,                   -- Bulk API job of a load in progress
                    locator     text,                   -- where that load resumes
                    rows        bigint NOT NULL DEFAULT 0,
                    started_at  timestamptz,
                    loaded_at   timestamptz,
                    updated_at  timestamptz NOT NULL DEFAULT now()
                )""").format(sql.Identifier(self.schema)))
            self.conn.execute(sql.SQL(  # tables created by earlier versions
                "ALTER TABLE {}.sf_repair_queue ADD COLUMN IF NOT EXISTS generation bigint NOT NULL DEFAULT 0"
            ).format(sql.Identifier(self.schema)))
            self.conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {}.sf_dead_letter (
                    id           bigserial PRIMARY KEY,
                    topic        text NOT NULL,
                    replay_id    bytea NOT NULL,
                    schema_id    text,
                    payload      bytea,
                    entity       text,
                    record_ids   text[],
                    error        text,
                    created_at   timestamptz NOT NULL DEFAULT now()
                )""").format(sql.Identifier(self.schema)))
            self.conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {}.sf_event_log (
                    id           bigserial PRIMARY KEY,
                    topic        text NOT NULL,
                    replay_id    bytea NOT NULL,
                    entity       text,
                    change_type  text,
                    record_ids   text[],
                    commit_ts    timestamptz,
                    payload      jsonb,
                    received_at  timestamptz NOT NULL DEFAULT now()
                )""").format(sql.Identifier(self.schema)))

    def reset_cache(self) -> None:
        """Forget known columns, e.g. after a rolled-back transaction that added some."""
        self._columns.clear()

    def _load_columns(self, table: str) -> dict[str, str]:
        if table not in self._columns:
            rows = self.conn.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s", (self.schema, table)).fetchall()
            self._columns[table] = {r[0]: r[1] for r in rows}
        return self._columns[table]

    def ensure_table(self, sobject: str) -> str:
        table = self.table_for(sobject)
        if not self._load_columns(table):
            self.conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {} (
                    id              text PRIMARY KEY,
                    _sf_deleted     boolean NOT NULL DEFAULT false,
                    _sf_version_ts  timestamptz,
                    _sf_replay_id   bytea,
                    _sf_synced_at   timestamptz NOT NULL DEFAULT now()
                )""").format(self._tbl(table)))
            log.info("created table %s.%s", self.schema, table)
            self._columns.pop(table, None)
            self._load_columns(table)
        return table

    def ensure_columns(self, sobject: str, table: str, values: dict[str, Any]) -> dict[str, str]:
        cols = self._load_columns(table)
        out: dict[str, str] = {}
        for field, sample in values.items():
            col = field.lower()
            if col in SYSTEM_COLUMNS:
                continue
            if col not in cols:
                pg_type = pg_type_for(self.type_lookup(sobject, field), sample)
                self.conn.execute(sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}").format(
                    self._tbl(table), sql.Identifier(col), sql.SQL(pg_type)))
                log.info("added column %s.%s (%s)", table, col, pg_type)
                cols[col] = _info_schema_name(pg_type)
            out[field] = _pg_from_info(cols[col])
        return out

    # ------------------------------------------------------------------ DML
    def apply(self, op: ChangeOp, replay_id: bytes | None = None) -> list[str]:
        """Apply one upsert/delete. Returns Ids that need a REST re-read
        (partial updates for rows this mirror has never seen)."""
        table = self.ensure_table(op.sobject)
        needs_refetch: list[str] = []
        if op.kind == UPSERT:
            types = self.ensure_columns(op.sobject, table, op.fields)
            for rid in op.record_ids:
                inserted = self._upsert(table, rid, {f: convert(v, types[f]) for f, v in op.fields.items()
                                                     if f.lower() not in SYSTEM_COLUMNS},
                                        op.version_ts, replay_id, deleted=False, rest=False)
                if inserted and op.partial:
                    needs_refetch.append(rid)
        elif op.kind == DELETE:
            for rid in op.record_ids:
                self._delete(table, rid, op.version_ts, replay_id)
        else:
            raise ValueError(f"sink cannot apply {op.kind}")
        return needs_refetch

    def apply_rest_records(self, sobject: str, records: list[dict], floor_ts: datetime | None = None) -> int:
        """Upsert rows read through REST.

        floor_ts: commit time of the event that triggered this read (gap, diff or
        unknown-row re-reads). The read happened after that commit, so the row is
        at least that new and is applied like an event. Without it (bootstrap,
        reconcile, overflow re-reads) the row loses ties against event-written rows."""
        if not records:
            return 0
        table = self.ensure_table(sobject)
        sample = {}
        for r in records:
            for k, v in r.items():
                if v is not None or k not in sample:
                    sample[k] = v
        types = self.ensure_columns(sobject, table, sample)
        n = 0
        staged: dict[str, tuple[dict[str, Any], datetime | None, bool]] = {}
        # Whole pages of a re-read go through one COPY and one merge statement.
        # Only when every record carries the same fields: a merge writes them all.
        stage = (floor_ts is None and len(records) >= STAGE_MIN_ROWS
                 and all(r.keys() == records[0].keys() for r in records))
        for r in records:
            version = convert(r.get("SystemModstamp"), "timestamptz")
            values = {f: convert(v, types[f]) for f, v in r.items() if f.lower() not in SYSTEM_COLUMNS}
            if floor_ts is not None:
                version = max(v for v in (version, floor_ts) if v is not None)
            deleted = convert(r.get("IsDeleted"), "boolean") or False
            if self.delete_mode == "hard" and deleted:
                # queryAll also returns recycle-bin rows: in hard mode they must not come back.
                self._delete(table, r["Id"], version, None)
                n += 1
                continue
            if stage:
                staged[r["Id"]] = (values, version, deleted)
                continue
            res = self._upsert(table, r["Id"], values, version, None, deleted=deleted, rest=floor_ts is None)
            n += res is not None
        if staged:
            n += self._upsert_staged(table, staged)
        return n

    def _upsert_staged(self, table: str, rows: dict[str, tuple[dict[str, Any], datetime | None, bool]]) -> int:
        """Bulk form of a REST upsert: COPY the rows into a temporary table, then
        merge them with the same version guard as the row-by-row path."""
        cols = [c.lower() for c in next(iter(rows.values()))[0]]
        stage_cols = ["id", *cols, "_sf_deleted", "_sf_version_ts"]
        stage = sql.Identifier("_sfsync_stage")
        idents = sql.SQL(", ").join(sql.Identifier(c) for c in stage_cols)
        updates, guard = self._conflict(cols, rest=True)
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(sql.SQL("DROP TABLE IF EXISTS pg_temp.{}").format(stage))
            cur.execute(sql.SQL("CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT {} FROM {} WITH NO DATA").format(
                stage, idents, self._tbl(table)))
            with cur.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(stage, idents)) as copy:
                for rid, (values, version, deleted) in rows.items():
                    copy.write_row([rid, *values.values(), deleted, version])
            cur.execute(sql.SQL(
                "INSERT INTO {} AS t ({}, _sf_replay_id, _sf_synced_at) SELECT {}, NULL, now() FROM {} "
                "ON CONFLICT (id) DO UPDATE SET {} WHERE {}").format(
                self._tbl(table), idents, idents, stage, sql.SQL(", ").join(updates), guard))
            return cur.rowcount

    def existing_ids(self, sobject: str, ids: list[str]) -> set[str]:
        table = self.table_for(sobject)
        if not ids:
            return set()
        if not self._load_columns(table):
            self._columns.pop(table, None)  # do not cache "no such table"
            return set()
        rows = self.conn.execute(sql.SQL("SELECT id FROM {} WHERE id = ANY(%s)").format(self._tbl(table)),
                                 (list(ids),)).fetchall()
        return {r[0] for r in rows}

    def count_rows(self, sobject: str) -> int | None:
        table = self.table_for(sobject)
        if not self._load_columns(table):
            self._columns.pop(table, None)
            return 0
        return self.conn.execute(sql.SQL("SELECT count(*) FROM {}").format(self._tbl(table))).fetchone()[0]

    def mark_missing_deleted(self, sobject: str, ids: list[str], version_ts: datetime | None) -> None:
        table = self.ensure_table(sobject)
        for rid in ids:
            self._delete(table, rid, version_ts, None)

    def _upsert(self, table: str, rid: str, values: dict[str, Any], version: datetime | None,
                replay_id: bytes | None, deleted: bool, rest: bool) -> bool | None:
        cols = [c.lower() for c in values]
        all_cols = ["id", *cols, "_sf_deleted", "_sf_version_ts", "_sf_replay_id", "_sf_synced_at"]
        params = [rid, *values.values(), deleted, version, replay_id]
        updates, guard = self._conflict(cols, rest)
        q = sql.SQL("INSERT INTO {} AS t ({}) VALUES ({}, now()) ON CONFLICT (id) DO UPDATE SET {} "
                    "WHERE {} RETURNING (xmax = 0)").format(
            self._tbl(table),
            sql.SQL(", ").join(sql.Identifier(c) for c in all_cols),
            sql.SQL(", ").join(sql.Placeholder() * len(params)),
            sql.SQL(", ").join(updates),
            guard,
        )
        row = self.conn.execute(q, params).fetchone()
        return None if row is None else bool(row[0])

    @staticmethod
    def _conflict(cols: list[str], rest: bool) -> tuple[list[sql.Composable], sql.SQL]:
        """SET list and version guard of the upsert, shared by the single-row and staged forms."""
        updates: list[sql.Composable] = [
            sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in cols]
        updates.append(sql.SQL("_sf_deleted = EXCLUDED._sf_deleted"))
        updates.append(sql.SQL("_sf_replay_id = EXCLUDED._sf_replay_id"))
        updates.append(sql.SQL("_sf_synced_at = now()"))
        if rest:
            # SystemModstamp has whole-second precision while event commit times have
            # milliseconds. Against a row last written by REST, a REST row wins inside
            # the same second. Against a row written by an event it must be strictly
            # newer: within that second we cannot tell which is newer, and the event
            # is the safer choice. The stored version never moves backwards.
            updates.append(sql.SQL("_sf_version_ts = GREATEST(t._sf_version_ts, EXCLUDED._sf_version_ts)"))
            guard = sql.SQL("t._sf_version_ts IS NULL OR EXCLUDED._sf_version_ts IS NULL "
                            "OR (t._sf_replay_id IS NULL AND t._sf_version_ts < EXCLUDED._sf_version_ts + interval '1 second') "
                            "OR t._sf_version_ts < EXCLUDED._sf_version_ts")
        else:
            updates.append(sql.SQL("_sf_version_ts = EXCLUDED._sf_version_ts"))
            guard = sql.SQL("t._sf_version_ts IS NULL OR EXCLUDED._sf_version_ts IS NULL "
                            "OR t._sf_version_ts <= EXCLUDED._sf_version_ts")
        return updates, guard

    def _delete(self, table: str, rid: str, version: datetime | None, replay_id: bytes | None) -> None:
        guard = sql.SQL("(_sf_version_ts IS NULL OR %s::timestamptz IS NULL OR _sf_version_ts <= %s)")
        if self.delete_mode == "hard":
            self.conn.execute(sql.SQL("DELETE FROM {} WHERE id = %s AND ").format(self._tbl(table)) + guard,
                              (rid, version, version))
            return
        self.conn.execute(sql.SQL(
            "INSERT INTO {} AS t (id, _sf_deleted, _sf_version_ts, _sf_replay_id) VALUES (%s, true, %s, %s) "
            "ON CONFLICT (id) DO UPDATE SET _sf_deleted = true, _sf_version_ts = EXCLUDED._sf_version_ts, "
            "_sf_replay_id = EXCLUDED._sf_replay_id, _sf_synced_at = now() "
            "WHERE t._sf_version_ts IS NULL OR EXCLUDED._sf_version_ts IS NULL "
            "OR t._sf_version_ts <= EXCLUDED._sf_version_ts").format(self._tbl(table)),
            (rid, version, replay_id))

    # ------------------------------------------------------------------ checkpoint
    def load_checkpoint(self, topic: str) -> tuple[bytes, datetime | None, datetime] | None:
        row = self.conn.execute(sql.SQL(
            "SELECT replay_id, last_event_ts, updated_at FROM {}.sf_sync_checkpoint WHERE topic = %s"
        ).format(sql.Identifier(self.schema)), (topic,)).fetchone()
        return None if row is None else (bytes(row[0]), row[1], row[2])

    def save_checkpoint(self, topic: str, replay_id: bytes, last_event_ts: datetime | None, n_events: int) -> None:
        self.conn.execute(sql.SQL("""
            INSERT INTO {}.sf_sync_checkpoint (topic, replay_id, last_event_ts, events_total, updated_at)
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (topic) DO UPDATE SET replay_id = EXCLUDED.replay_id,
                last_event_ts = COALESCE(EXCLUDED.last_event_ts, sf_sync_checkpoint.last_event_ts),
                events_total = sf_sync_checkpoint.events_total + EXCLUDED.events_total,
                updated_at = now()""").format(sql.Identifier(self.schema)),
            (topic, replay_id, last_event_ts, n_events))

    # ------------------------------------------------------------------ repair queue
    def enqueue_repair(self, sobject: str, since: datetime | None, reason: str) -> None:
        """Persist a pending re-read. Several requests for one object merge into the earliest."""
        self.conn.execute(sql.SQL("""
            INSERT INTO {}.sf_repair_queue (sobject, since, reason) VALUES (%s, %s, %s)
            ON CONFLICT (sobject) DO UPDATE SET
                since = CASE WHEN sf_repair_queue.since IS NULL OR EXCLUDED.since IS NULL THEN NULL
                             ELSE LEAST(sf_repair_queue.since, EXCLUDED.since) END,
                reason = EXCLUDED.reason, next_attempt_at = LEAST(sf_repair_queue.next_attempt_at, now()),
                generation = sf_repair_queue.generation + 1
            """).format(sql.Identifier(self.schema)), (sobject, since, reason))

    def next_repair(self) -> tuple[str, datetime | None, int, int] | None:
        row = self.conn.execute(sql.SQL(
            "SELECT sobject, since, attempts, generation FROM {}.sf_repair_queue WHERE next_attempt_at <= now() "
            "ORDER BY next_attempt_at LIMIT 1").format(sql.Identifier(self.schema))).fetchone()
        return None if row is None else (row[0], row[1], row[2], row[3])

    def finish_repair(self, sobject: str, generation: int) -> None:
        # Only remove the entry if no new request arrived while this re-read ran;
        # otherwise it stays queued and runs again.
        self.conn.execute(sql.SQL(
            "DELETE FROM {}.sf_repair_queue WHERE sobject = %s AND generation = %s"
        ).format(sql.Identifier(self.schema)), (sobject, generation))

    def fail_repair(self, sobject: str, error: str, attempts: int) -> None:
        delay = min(60 * 2 ** attempts, 3600)
        self.conn.execute(sql.SQL(
            "UPDATE {}.sf_repair_queue SET attempts = attempts + 1, last_error = %s, "
            "next_attempt_at = now() + make_interval(secs => %s) WHERE sobject = %s"
        ).format(sql.Identifier(self.schema)), (error[:2000], delay, sobject))

    # ------------------------------------------------------------------ load state
    def object_state(self, sobject: str) -> ObjectState | None:
        row = self.conn.execute(sql.SQL(
            "SELECT state, job_id, locator, rows, started_at, loaded_at FROM {}.sf_object_state WHERE sobject = %s"
        ).format(sql.Identifier(self.schema)), (sobject,)).fetchone()
        return None if row is None else ObjectState(*row)

    def set_object_state(self, sobject: str, state: ObjectState) -> None:
        self.conn.execute(sql.SQL("""
            INSERT INTO {}.sf_object_state (sobject, state, job_id, locator, rows, started_at, loaded_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (sobject) DO UPDATE SET state = EXCLUDED.state, job_id = EXCLUDED.job_id,
                locator = EXCLUDED.locator, rows = EXCLUDED.rows, started_at = EXCLUDED.started_at,
                loaded_at = EXCLUDED.loaded_at, updated_at = now()""").format(sql.Identifier(self.schema)),
            (sobject, state.state, state.job_id, state.locator, state.rows, state.started_at, state.loaded_at))
        if state.state == LIVE:  # re-reads that waited for the load can run now
            self.conn.execute(sql.SQL(
                "UPDATE {}.sf_repair_queue SET next_attempt_at = now(), attempts = 0 WHERE sobject = %s"
            ).format(sql.Identifier(self.schema)), (sobject,))

    def get_state(self, key: str) -> datetime | None:
        row = self.conn.execute(sql.SQL("SELECT value FROM {}.sf_sync_state WHERE key = %s").format(
            sql.Identifier(self.schema)), (key,)).fetchone()
        return None if row is None else row[0]

    def set_state(self, key: str, value: datetime) -> None:
        self.conn.execute(sql.SQL(
            "INSERT INTO {}.sf_sync_state (key, value) VALUES (%s, %s) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()"
        ).format(sql.Identifier(self.schema)), (key, value))

    def dead_letter(self, topic: str, replay_id: bytes, schema_id: str, payload: bytes,
                    entity: str | None, record_ids: list[str] | None, error: str) -> None:
        self.conn.execute(sql.SQL(
            "INSERT INTO {}.sf_dead_letter (topic, replay_id, schema_id, payload, entity, record_ids, error) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)").format(sql.Identifier(self.schema)),
            (topic, replay_id, schema_id, payload, entity, record_ids, error[:4000]))

    def log_event(self, topic: str, replay_id: bytes, payload: dict) -> None:
        header = payload.get("ChangeEventHeader") or {}
        self.conn.execute(sql.SQL(
            "INSERT INTO {}.sf_event_log (topic, replay_id, entity, change_type, record_ids, commit_ts, payload) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)").format(sql.Identifier(self.schema)),
            (topic, replay_id, header.get("entityName"), header.get("changeType"), header.get("recordIds"),
             convert(header.get("commitTimestamp"), "timestamptz"), json.dumps(payload, default=_json_default)))

    def _tbl(self, table: str) -> sql.Composed:
        return sql.SQL("{}.{}").format(sql.Identifier(self.schema), sql.Identifier(table))


def _json_default(v: Any) -> Any:
    if isinstance(v, bytes):
        return v.hex()
    if isinstance(v, (datetime, date, time, Decimal)):
        return str(v)
    raise TypeError(type(v))


_INFO = {"timestamptz": "timestamp with time zone", "time": "time without time zone"}
_INFO_REV = {v: k for k, v in _INFO.items()}


def _info_schema_name(pg_type: str) -> str:
    return _INFO.get(pg_type, pg_type)


def _pg_from_info(data_type: str) -> str:
    return _INFO_REV.get(data_type, data_type)
