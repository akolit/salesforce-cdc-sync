"""Full path: fake Pub/Sub gRPC server -> TopicSubscriber -> PostgreSQL."""
import threading
import time

import psycopg
import pytest

from sfsync._proto import pubsub_api_pb2 as pb
from sfsync.config import Config, SalesforceConfig, SyncConfig, TargetConfig, TopicConfig
from sfsync.processor import Repairer, TypeCache
from sfsync.subscriber import TopicSubscriber, make_channel

from .fakes import FakePubSub, FakeRest, account_schema, encode, header, rid, start_server

TOPIC = "/data/AccountChangeEvent"
TS = 1_766_000_000_000


@pytest.fixture
def world(dsn, schema):
    fake = FakePubSub(keepalive_s=0.3)
    fake.add_topic(TOPIC, account_schema())
    server, addr = start_server(fake)
    cfg = Config(SalesforceConfig(login_url="x", pubsub_endpoint=addr, pubsub_insecure=True),
                 TargetConfig(dsn=dsn, schema=schema), [TopicConfig(name=TOPIC)],
                 SyncConfig(reconnect_max_backoff_seconds=1, poison_after_failures=2, poison_after_seconds=0))
    rest = FakeRest()
    types = TypeCache(rest)
    repairer = Repairer(cfg, rest, types, ["Account"], poll_seconds=0.2)
    repairer.start()
    conn = psycopg.connect(dsn, autocommit=True)
    from sfsync.sinks.base import LIVE, ObjectState
    from sfsync.sinks.postgres import PostgresSink
    sink = PostgresSink(conn, schema, cfg.table_for, types)
    sink.init_base()
    sink.set_object_state("Account", ObjectState(LIVE))  # as after `sfsync bootstrap`
    subs = []

    def start():
        stop = threading.Event()
        sub = TopicSubscriber(cfg, cfg.topics[0], rest.session, rest, types, repairer, stop, make_channel(cfg))
        t = threading.Thread(target=sub.run, daemon=True)
        t.start()
        subs.append((stop, t))
        return sub, stop, t

    def stop_all():
        for s, t in subs:
            s.set()
            t.join(10)

    def publish_create(n, name, ts=TS):
        p = {"ChangeEventHeader": header("Account", [rid(n)], "CREATE", ts + n), "Name": name}
        return fake.publish(TOPIC, encode(account_schema(), p))

    def count(where="true"):
        return conn.execute(f'SELECT count(*) FROM "{schema}".account WHERE {where}').fetchone()[0]

    def wait(pred, timeout=15):
        end = time.time() + timeout
        while time.time() < end:
            try:
                if pred():
                    return True
            except psycopg.errors.UndefinedTable:
                pass
            time.sleep(0.1)
        raise AssertionError("timed out")

    def checkpoint():
        r = conn.execute(f'SELECT replay_id, events_total FROM "{schema}".sf_sync_checkpoint').fetchone()
        return None if r is None else (int.from_bytes(r[0], "big"), r[1])

    def dead_letters():
        return conn.execute(f'SELECT count(*) FROM "{schema}".sf_dead_letter').fetchone()[0]

    yield type("W", (), dict(fake=fake, cfg=cfg, rest=rest, start=start, stop_all=stop_all,
                             publish_create=publish_create, count=count, wait=wait, checkpoint=checkpoint,
                             conn=conn, schema=schema, dead_letters=dead_letters))
    repairer.stop.set()
    stop_all()
    server.stop(0)
    conn.close()


def test_stream_resume_and_flow_control(world):
    sub, stop, t = world.start()
    world.wait(lambda: world.checkpoint() is not None)  # keepalive stored a position
    for i in range(250):
        last = world.publish_create(i, f"acct {i}")
    world.wait(lambda: world.count() == 250)
    world.wait(lambda: world.checkpoint()[0] == last)
    assert world.fake.max_requested_seen <= 100

    stop.set()
    t.join(10)
    for i in range(250, 260):
        last = world.publish_create(i, f"acct {i}")
    sub2, stop2, t2 = world.start()
    world.wait(lambda: world.count() == 260)
    world.wait(lambda: world.checkpoint()[0] == last)
    assert world.checkpoint()[1] == 260  # each event applied exactly once
    assert sub2.events_applied == 10
    assert world.fake.subscribe_calls[-1][1] == pb.ReplayPreset.CUSTOM


def test_expired_position_resubscribes_and_catches_up(world):
    sub, stop, t = world.start()
    world.wait(lambda: world.checkpoint() is not None)
    world.publish_create(1, "a")
    world.wait(lambda: world.count() == 1)
    stop.set()
    t.join(10)
    # While stopped for "more than 72 hours": a change happens and the stream history is purged.
    world.rest.records[("Account", rid(2))] = {"Id": rid(2), "Name": "changed while down",
                                               "SystemModstamp": "2099-01-01T00:00:00.000+0000", "IsDeleted": False}
    last = world.publish_create(3, "purged")
    world.fake.expire_before(TOPIC, last + 1)
    world.start()
    world.wait(lambda: world.count("name = 'changed while down'") == 1)
    presets = [c[1] for c in world.fake.subscribe_calls]
    assert presets[-2:] == [pb.ReplayPreset.CUSTOM, pb.ReplayPreset.LATEST]
    assert any(c.startswith("since Account") for c in world.rest.calls)
    # and live events keep flowing afterwards
    world.publish_create(4, "after")
    world.wait(lambda: world.count("name = 'after'") == 1)


def test_second_copy_stands_by(world):
    s1, stop1, t1 = world.start()
    world.wait(lambda: world.checkpoint() is not None)
    s2, stop2, t2 = world.start()
    time.sleep(1)
    world.publish_create(1, "only once")
    world.wait(lambda: world.count() == 1)
    assert s1.events_applied + s2.events_applied == 1
    stop1.set()
    t1.join(10)
    # the standby takes over within its 10 s polling interval
    world.publish_create(2, "after failover")
    world.wait(lambda: world.count() == 2, timeout=20)
    assert s2.events_applied == 1


def test_poison_event_does_not_block_the_stream(world):
    sub, stop, t = world.start()
    world.wait(lambda: world.checkpoint() is not None)
    world.publish_create(1, "before")
    world.fake.publish(TOPIC, b"\xff\xff\xff")  # undecodable
    world.publish_create(2, "after")
    world.wait(lambda: world.count() == 2, timeout=30)
    assert world.dead_letters() == 1


def test_recovers_after_database_connections_are_killed(world):
    sub, stop, t = world.start()
    world.wait(lambda: world.checkpoint() is not None)
    world.publish_create(1, "before")
    world.wait(lambda: world.count() == 1)
    # Simulate a database restart: kill every other session to this database.
    world.conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                       "WHERE datname = current_database() AND pid <> pg_backend_pid()")
    world.publish_create(2, "after restart")
    world.wait(lambda: world.count() == 2, timeout=40)
    assert t.is_alive()
