"""Processor + PostgreSQL: ordering, idempotency, repair, schema evolution."""
from datetime import date
from decimal import Decimal

import psycopg
import pytest

from sfsync.config import Config, SalesforceConfig, SyncConfig, TargetConfig, TopicConfig
from sfsync.processor import RawEvent, Repairer, SchemaCache, TopicProcessor, TypeCache, resync_object
from sfsync.sinks.base import LIVE, ObjectState
from sfsync.sinks.postgres import PostgresSink

from .fakes import FakeRest, account_schema, encode, header, rid

TS = 1_766_000_000_000
TOPIC = "/data/AccountChangeEvent"


class QueueRepairer:
    def __init__(self):
        self.jobs = []

    def submit(self, obj, since):
        self.jobs.append((obj, since))


@pytest.fixture
def env(dsn, schema):
    cfg = Config(SalesforceConfig(login_url="x"), TargetConfig(dsn=dsn, schema=schema),
                 [TopicConfig(name=TOPIC)], SyncConfig())
    rest = FakeRest()
    conn = psycopg.connect(dsn, autocommit=True)
    sink = PostgresSink(conn, schema, cfg.table_for, TypeCache(rest))
    sink.init_base()
    sink.set_object_state("Account", ObjectState(LIVE))  # as after `sfsync bootstrap`
    schemas = {"s1": account_schema()}
    cache = SchemaCache(lambda sid: __import__("json").dumps(schemas[sid]))
    rep = QueueRepairer()
    proc = TopicProcessor(cfg, cfg.topics[0], sink, rest, cache, rep)
    seq = iter(range(1, 10_000))

    def ev(payload, sid="s1"):
        return RawEvent(next(seq).to_bytes(8, "big"), sid, encode(schemas[sid], payload))

    yield type("Env", (), dict(cfg=cfg, rest=rest, conn=conn, sink=sink, proc=proc, ev=ev, schemas=schemas,
                               rep=rep, schema=schema))
    conn.close()


def row(env, rid_):
    cur = env.conn.execute(f'SELECT * FROM "{env.schema}".account WHERE id = %s', (rid_,))
    r = cur.fetchone()
    return None if r is None else dict(zip([d.name for d in cur.description], r))


def create(env, n, ts, **fields):
    base = {"ChangeEventHeader": header("Account", [rid(n)], "CREATE", ts)}
    base.update(fields)
    return env.ev(base)


def test_create_update_delete_undelete(env):
    a = rid(1)
    env.proc.handle([create(env, 1, TS, Name="Acme", AnnualRevenue=1000.5, NumberOfEmployees=12,
                            SLAExpirationDate__c=20_000,
                            BillingAddress={"Street": "1 Main", "City": "Athens", "State": None,
                                            "PostalCode": "10558", "Country": "GR"}, LastModifiedDate=TS)], None)
    r = row(env, a)
    assert r["name"] == "Acme" and r["annualrevenue"] == Decimal("1000.5") and r["numberofemployees"] == 12
    assert r["billingcity"] == "Athens" and r["slaexpirationdate__c"] == date(2024, 10, 4)
    assert r["lastmodifieddate"].year >= 2025 and r["_sf_deleted"] is False

    upd = env.ev({"ChangeEventHeader": header("Account", [a], "UPDATE", TS + 10,
                                              changed=["Name", "BillingAddress.City", "NumberOfEmployees"],
                                              nulled=["NumberOfEmployees"]),
                  "Name": "Acme 2", "BillingAddress": {"City": "Patras"}})
    env.proc.handle([upd], None)
    r = row(env, a)
    assert (r["name"], r["billingcity"], r["billingstreet"], r["numberofemployees"]) == ("Acme 2", "Patras", "1 Main", None)
    assert r["annualrevenue"] == Decimal("1000.5")  # untouched

    env.proc.handle([env.ev({"ChangeEventHeader": header("Account", [a], "DELETE", TS + 20)})], None)
    assert row(env, a)["_sf_deleted"] is True and row(env, a)["name"] == "Acme 2"
    env.proc.handle([create(env, 1, TS + 30, Name="Back")], None)  # UNDELETE carries all fields like CREATE
    r = row(env, a)
    assert r["_sf_deleted"] is False and r["name"] == "Back"

    cp = env.sink.load_checkpoint(TOPIC)
    assert int.from_bytes(cp[0], "big") == 4


def test_older_event_never_overwrites_newer(env):
    env.proc.handle([create(env, 2, TS + 100, Name="new")], None)
    old = env.ev({"ChangeEventHeader": header("Account", [rid(2)], "UPDATE", TS, changed=["Name"]), "Name": "old"})
    env.proc.handle([old], None)
    assert row(env, rid(2))["name"] == "new"


def test_replaying_a_batch_is_idempotent(env):
    batch = [create(env, 3, TS, Name="A"),
             env.ev({"ChangeEventHeader": header("Account", [rid(3)], "UPDATE", TS + 1, changed=["Name"]), "Name": "B"})]
    env.proc.handle(batch, None)
    env.proc.handle(batch, None)
    assert row(env, rid(3))["name"] == "B"


def test_failed_batch_rolls_back_rows_and_checkpoint(env):
    env.proc.handle([create(env, 4, TS, Name="ok")], None)
    cp_before = env.sink.load_checkpoint(TOPIC)
    bad = RawEvent(b"\x00" * 8, "s1", b"\xff\xff")  # undecodable
    with pytest.raises(Exception):
        env.proc.handle([create(env, 5, TS, Name="lost"), bad], None)
    assert row(env, rid(5)) is None
    assert env.sink.load_checkpoint(TOPIC)[0] == cp_before[0]


def test_partial_update_for_unknown_row_is_refetched(env):
    env.rest.records[("Account", rid(6))] = {"Id": rid(6), "Name": "Full row", "Type": "Customer",
                                             "SystemModstamp": "2025-12-17T19:33:20.000+0000", "IsDeleted": False}
    upd = env.ev({"ChangeEventHeader": header("Account", [rid(6)], "UPDATE", TS, changed=["Type"]), "Type": "Customer"})
    env.proc.handle([upd], None)
    r = row(env, rid(6))
    assert r["name"] == "Full row" and r["type"] == "Customer"
    assert env.rest.calls == [f"fetch Account ['{rid(6)}']"]


def test_gap_event_refetches_and_missing_is_deleted(env):
    env.proc.handle([create(env, 7, TS, Name="x"), create(env, 8, TS, Name="y")], None)
    env.rest.records[("Account", rid(7))] = {"Id": rid(7), "Name": "x fixed",
                                             "SystemModstamp": "2025-12-17T19:33:21.000+0000", "IsDeleted": False}
    gap = env.ev({"ChangeEventHeader": header("Account", [rid(7), rid(8)], "GAP_UPDATE", TS + 5000)})
    env.proc.handle([gap], None)
    assert row(env, rid(7))["name"] == "x fixed"
    assert row(env, rid(8))["_sf_deleted"] is True


def queue_rows(env):
    return env.conn.execute(f'SELECT sobject, since, reason FROM "{env.schema}".sf_repair_queue ORDER BY 1').fetchall()


def test_overflow_is_queued_durably_with_the_checkpoint(env):
    env.proc.handle([env.ev({"ChangeEventHeader": header("Account", [], "GAP_OVERFLOW", TS)})], None)
    env.proc.handle([env.ev({"ChangeEventHeader": header("Account", [], "GAP_OVERFLOW", TS - 60_000)})], None)
    [(obj, since, reason)] = queue_rows(env)
    assert obj == "Account" and reason == "overflow event"
    assert since.timestamp() == (TS - 60_000) / 1000 - 300  # merged to the earliest
    assert env.sink.load_checkpoint(TOPIC) is not None


def test_repairer_runs_queued_job_and_retries_failures(env):
    env.rest.records[("Account", rid(20))] = {"Id": rid(20), "Name": "repaired",
                                              "SystemModstamp": "2099-01-01T00:00:00.000+0000", "IsDeleted": False}
    env.sink.enqueue_repair("Account", None, "test")
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest))
    rep.run_job(env.sink, *env.sink.next_repair())
    assert row(env, rid(20))["name"] == "repaired" and queue_rows(env) == []

    def boom(*a):
        raise RuntimeError("REQUEST_LIMIT_EXCEEDED")
        yield
    env.rest.modified_since = boom
    env.sink.enqueue_repair("Contact", None, "test")
    rep.run_job(env.sink, *env.sink.next_repair())
    r = env.conn.execute(f'SELECT attempts, last_error, next_attempt_at > now() FROM "{env.schema}".sf_repair_queue').fetchone()
    assert r[0] == 1 and "REQUEST_LIMIT_EXCEEDED" in r[1] and r[2] is True
    assert env.sink.next_repair() is None  # backed off


def test_poison_event_isolated_to_dead_letter(env):
    good1 = create(env, 30, TS, Name="good 1")
    bad = env.ev({"ChangeEventHeader": header("Account", [rid(31)], "CREATE", TS), "Description": "not a number"})
    good2 = create(env, 32, TS, Name="good 2")
    # Make the bad event fail on apply: its field maps to a column of an incompatible type.
    env.conn.execute(f'CREATE TABLE IF NOT EXISTS "{env.schema}".account (id text primary key, _sf_deleted boolean not null default false, '
                     f'_sf_version_ts timestamptz, _sf_replay_id bytea, _sf_synced_at timestamptz not null default now(), '
                     f'description numeric, name text)')
    env.sink.reset_cache()
    with pytest.raises(Exception):
        env.proc.handle([good1, bad, good2], None)
    assert row(env, rid(30)) is None  # whole batch rolled back
    assert env.proc.handle([good1, bad, good2], None, isolate=True) == 2
    assert row(env, rid(30))["name"] == "good 1" and row(env, rid(32))["name"] == "good 2"
    dl = env.conn.execute(f'SELECT entity, record_ids, error FROM "{env.schema}".sf_dead_letter').fetchall()
    assert dl[0][0] == "Account" and dl[0][1] == [rid(31)] and "InvalidOperation" in dl[0][2]
    assert queue_rows(env)[0][2] == "dead-lettered event"
    assert int.from_bytes(env.sink.load_checkpoint(TOPIC)[0], "big") == int.from_bytes(good2.replay_id, "big")


def test_reconcile_does_not_overwrite_event_in_same_second(env):
    # Event at .800 wrote the row; a background REST page read earlier (modstamp 19:33:20, real change .300)
    env.proc.handle([create(env, 40, 1_766_000_000_800, Name="from event .800")], None)
    env.sink.apply_rest_records("Account", [{"Id": rid(40), "Name": "stale REST read",
                                             "SystemModstamp": "2025-12-17T19:33:20.000+0000"}])
    assert row(env, rid(40))["name"] == "from event .800"


def test_gap_refetch_wins_same_second(env):
    env.proc.handle([create(env, 41, 1_766_000_000_500, Name="event .500")], None)
    env.rest.records[("Account", rid(41))] = {"Id": rid(41), "Name": "after missed change .800",
                                              "SystemModstamp": "2025-12-17T19:33:20.000+0000", "IsDeleted": False}
    env.proc.handle([env.ev({"ChangeEventHeader": header("Account", [rid(41)], "GAP_UPDATE", 1_766_000_000_800)})], None)
    assert row(env, rid(41))["name"] == "after missed change .800"


def test_new_field_adds_column(env):
    env.schemas["s2"] = account_schema([{"name": "Rating", "type": ["null", "string"], "default": None}])
    p = {"ChangeEventHeader": header("Account", [rid(9)], "CREATE", TS, schema=env.schemas["s2"]),
         "Name": "R", "Rating": "Hot"}
    env.proc.handle([env.ev(p, "s2")], None)
    assert row(env, rid(9))["rating"] == "Hot"


def test_keepalive_saves_position(env):
    env.proc.handle([], (12345).to_bytes(8, "big"))
    assert int.from_bytes(env.sink.load_checkpoint(TOPIC)[0], "big") == 12345


def test_rest_bootstrap_overlap_with_events(env):
    # Event at 19:33:20.500; a bootstrap page read in the same second cannot be proven newer, so the event stays.
    ts = 1_766_000_000_500  # 2025-12-17T19:33:20.500Z
    env.proc.handle([create(env, 10, ts, Name="from event")], None)
    env.rest.records[("Account", rid(10))] = {"Id": rid(10), "Name": "later same second",
                                              "SystemModstamp": "2025-12-17T19:33:20.000+0000", "IsDeleted": False}
    env.rest.records[("Account", rid(11))] = {"Id": rid(11), "Name": "bulk only",
                                              "SystemModstamp": "2025-12-17T19:00:00.000+0000", "IsDeleted": True}
    n = resync_object(env.rest, env.sink, "Account", None)
    assert n == 1
    assert row(env, rid(10))["name"] == "from event"
    assert row(env, rid(10))["_sf_version_ts"].microsecond == 500_000  # never moved backwards
    assert row(env, rid(11))["_sf_deleted"] is True


def test_hard_delete_mode(env):
    env.sink.delete_mode = "hard"
    env.proc.handle([create(env, 12, TS, Name="z")], None)
    env.proc.handle([env.ev({"ChangeEventHeader": header("Account", [rid(12)], "DELETE", TS + 1)})], None)
    assert row(env, rid(12)) is None


def test_repair_request_arriving_during_a_reread_is_kept(env):
    env.sink.enqueue_repair("Account", None, "first")
    job = env.sink.next_repair()
    env.sink.enqueue_repair("Account", None, "arrived while running")  # same since, new request
    env.sink.finish_repair("Account", job[3])
    assert [r[2] for r in queue_rows(env)] == ["arrived while running"]
    env.sink.finish_repair("Account", env.sink.next_repair()[3])
    assert queue_rows(env) == []


def test_hard_mode_rest_reads_do_not_resurrect_deleted_rows(env):
    env.sink.delete_mode = "hard"
    env.proc.handle([create(env, 50, TS, Name="soon gone")], None)
    env.rest.records[("Account", rid(50))] = {"Id": rid(50), "Name": "soon gone", "IsDeleted": True,
                                              "SystemModstamp": "2099-01-01T00:00:00.000+0000"}
    env.rest.records[("Account", rid(51))] = {"Id": rid(51), "Name": "in recycle bin", "IsDeleted": True,
                                              "SystemModstamp": "2099-01-01T00:00:00.000+0000"}
    resync_object(env.rest, env.sink, "Account", None)
    assert row(env, rid(50)) is None and row(env, rid(51)) is None


def test_scheduled_reconcile_survives_restarts_and_repairs_drift(env):
    from datetime import datetime, timedelta, timezone
    env.cfg.sync.reconcile_interval_hours = 24
    env.cfg.sync.reconcile_window_hours = 26
    t0 = datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc)
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])

    assert rep.schedule_reconcile(env.sink, now=t0) is False          # first start: clock starts, nothing queued
    assert env.sink.get_state("last_scheduled_reconcile") == t0
    restarted = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])  # a restart keeps the schedule
    assert restarted.schedule_reconcile(env.sink, now=t0 + timedelta(hours=23)) is False
    assert queue_rows(env) == []

    # The mirror drifted: a row holds an older version than Salesforce, one row is missing.
    env.proc.handle([create(env, 60, TS, Name="stale")], None)
    env.rest.records[("Account", rid(60))] = {"Id": rid(60), "Name": "current", "IsDeleted": False,
                                              "SystemModstamp": "2099-01-01T00:00:00.000+0000"}
    env.rest.records[("Account", rid(61))] = {"Id": rid(61), "Name": "never seen", "IsDeleted": False,
                                              "SystemModstamp": "2099-01-01T00:00:00.000+0000"}

    due = t0 + timedelta(hours=24, minutes=1)
    assert restarted.schedule_reconcile(env.sink, now=due) is True
    [(obj, since, reason)] = queue_rows(env)
    assert obj == "Account" and reason == "scheduled reconcile" and since == due - timedelta(hours=26)
    assert env.sink.get_state("last_scheduled_reconcile") == due
    assert restarted.schedule_reconcile(env.sink, now=due + timedelta(minutes=5)) is False  # not twice

    restarted.run_job(env.sink, *env.sink.next_repair())
    assert row(env, rid(60))["name"] == "current" and row(env, rid(61))["name"] == "never seen"
    assert queue_rows(env) == []


def test_scheduled_reconcile_off(env):
    env.cfg.sync.reconcile_interval_hours = 0
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])
    assert rep.schedule_reconcile(env.sink) is False and env.sink.get_state("last_scheduled_reconcile") is None
