"""Pub/Sub API subscriber: one long-lived gRPC stream per topic."""
from __future__ import annotations

import logging
import queue
import random
import threading
import time
from collections.abc import Iterator

import grpc

from ._proto import pubsub_api_pb2 as pb
from ._proto import pubsub_api_pb2_grpc as pb_grpc
from .auth import Session
from .config import Config, TopicConfig, objects_for_topic
from .processor import RawEvent, Repairer, SchemaCache, TopicProcessor, catchup_since, open_sink
from .rest import SalesforceRest
from .sinks import Sink, TopicLock, sink_class

log = logging.getLogger(__name__)

_STOP = object()


def make_channel(cfg: Config) -> grpc.Channel:
    # No client keepalive pings: the server sends a keepalive response at least every
    # 270 s, and a stall watchdog below handles a silently dead connection.
    opts = [("grpc.max_receive_message_length", 64 * 1024 * 1024)]
    if cfg.salesforce.pubsub_insecure:
        return grpc.insecure_channel(cfg.salesforce.pubsub_endpoint, options=opts)
    return grpc.secure_channel(cfg.salesforce.pubsub_endpoint, grpc.ssl_channel_credentials(), options=opts)


def auth_metadata(session: Session) -> tuple[tuple[str, str], ...]:
    c = session.get()
    return (("accesstoken", c.access_token), ("instanceurl", c.instance_url), ("tenantid", c.tenant_id))


def error_code(err: grpc.RpcError) -> str:
    try:
        for k, v in err.trailing_metadata() or ():
            if k == "error-code":
                return str(v)
    except Exception:  # noqa: BLE001 - metadata is best effort
        pass
    return ""


class ReplayExpired(Exception):
    pass


class LockLost(Exception):
    pass


class TopicSubscriber:
    def __init__(self, cfg: Config, topic: TopicConfig, session: Session, rest: SalesforceRest | None,
                 types, repairer: Repairer | None, stop: threading.Event, channel: grpc.Channel | None = None):
        self.cfg, self.topic, self.session, self.rest = cfg, topic, session, rest
        self.types = types
        self.stop = stop
        self.channel = channel or make_channel(cfg)
        self.stub = pb_grpc.PubSubStub(self.channel)
        self.schemas = SchemaCache(self._schema_json)
        self.sink_cls = sink_class(cfg.target.type)
        self.conn_errors = self.sink_cls.connection_errors
        self.sink: Sink | None = None
        self.processor: TopicProcessor | None = None
        self.lock: TopicLock | None = None
        self._force_latest = False
        self.events_applied = 0
        self._fail_key: bytes | None = None  # first replay id of the batch that keeps failing
        self._fail_count = 0
        self._fail_since = 0.0
        self._isolate_key: bytes | None = None

    # ------------------------------------------------------------------ database
    def _db(self) -> Sink:
        if self.sink is None or self.sink.closed:
            self.sink = open_sink(self.cfg, self.types)
            self.processor = TopicProcessor(self.cfg, self.topic, self.sink, self.rest, self.schemas)
        return self.sink

    def _close_db(self) -> None:
        for c in (self.sink, self.lock):
            try:
                if c is not None:
                    c.close()
            except Exception:  # noqa: BLE001
                pass
        self.sink = self.lock = None

    def _schema_json(self, schema_id: str) -> str:
        return self.stub.GetSchema(pb.SchemaRequest(schema_id=schema_id), metadata=auth_metadata(self.session),
                                   timeout=30).schema_json

    def _acquire_lock(self) -> bool:
        """Hold the sink's topic lock so only one copy consumes this topic."""
        key = f"sfsync:{self.topic.name}"
        waited = False
        while not self.stop.is_set():
            try:
                if self.lock is None:
                    self.lock = self.sink_cls.open_lock(self.cfg, key)
                if self.lock.try_acquire():
                    if waited:
                        log.info("%s: took over as active subscriber", self.topic.name)
                    return True
                if not waited:
                    log.info("%s: another copy is active; standing by", self.topic.name)
                    waited = True
            except self.conn_errors as err:
                log.warning("%s: target unavailable (%s); retrying in 10 s", self.topic.name, err)
                self._close_db()
            self.stop.wait(10)
        return False

    def _check_lock(self) -> None:
        """Called before every commit: if the lock connection died, another copy may
        already be active, so this one must stop writing."""
        try:
            self.lock.check()
        except Exception as err:  # noqa: BLE001
            raise LockLost(str(err)) from err

    # ------------------------------------------------------------------ main loop
    def run(self) -> None:
        backoff = 1.0
        try:
            while not self.stop.is_set():
                if not self._acquire_lock():
                    break
                try:
                    started = time.monotonic()
                    self._subscribe_once()
                    backoff = 1.0
                    continue
                except ReplayExpired:
                    backoff = 1.0
                    continue
                except LockLost as err:
                    log.error("%s: lost the subscriber lock (%s); stepping back to standby", self.topic.name, err)
                    self._close_db()
                    backoff = 1.0
                    continue
                except grpc.RpcError as err:
                    code = err.code() if hasattr(err, "code") else None
                    ecode = error_code(err)
                    if code == grpc.StatusCode.CANCELLED and self.stop.is_set():
                        break
                    if code == grpc.StatusCode.UNAUTHENTICATED or "auth" in ecode.lower():
                        log.warning("%s: token rejected, logging in again", self.topic.name)
                        try:
                            self.session.refresh(self.session.get())
                        except Exception:  # noqa: BLE001 - login endpoint down: back off and retry
                            log.exception("%s: login failed", self.topic.name)
                    else:
                        details = err.details() if hasattr(err, "details") else ""
                        log.warning("%s: stream closed (%s %s %s)", self.topic.name, code, ecode, details)
                except self.conn_errors:
                    log.exception("%s: target connection lost; reconnecting", self.topic.name)
                    self._close_db()
                except Exception:  # decoding, REST or data error inside a batch
                    log.exception("%s: batch failed; retrying from the last checkpoint", self.topic.name)
                if time.monotonic() - started > 300:
                    backoff = 1.0  # a long healthy stream: reconnect quickly
                log.info("%s: reconnecting in %.0f s", self.topic.name, backoff)
                if self.stop.wait(backoff * (0.8 + 0.4 * random.random())):
                    break
                backoff = min(backoff * 2, self.cfg.sync.reconnect_max_backoff_seconds)
        finally:
            self._close_db()

    def _note_failure(self, first_replay: bytes) -> None:
        now = time.monotonic()
        if first_replay != self._fail_key:
            self._fail_key, self._fail_count, self._fail_since = first_replay, 0, now
        self._fail_count += 1
        if (self._fail_count >= self.cfg.sync.poison_after_failures
                and now - self._fail_since >= self.cfg.sync.poison_after_seconds):
            log.error("%s: batch starting at %s failed %d times over %.0f s; isolating its events",
                      self.topic.name, first_replay.hex(), self._fail_count, now - self._fail_since)
            self._isolate_key = first_replay

    # ------------------------------------------------------------------
    def _subscribe_once(self) -> None:
        sink = self._db()
        cp = sink.load_checkpoint(self.topic.name)
        first = pb.FetchRequest(topic_name=self.topic.name, num_requested=self.cfg.sync.batch_size)
        used_custom = False
        if cp and not self._force_latest:
            first.replay_preset = pb.ReplayPreset.CUSTOM
            first.replay_id = cp[0]
            used_custom = True
            log.info("%s: resuming after stored replay position", self.topic.name)
        else:
            first.replay_preset = pb.ReplayPreset.LATEST
            log.info("%s: subscribing from the latest position", self.topic.name)

        requests: queue.Queue = queue.Queue()
        requests.put(first)

        def request_iter() -> Iterator[pb.FetchRequest]:
            while True:
                item = requests.get()
                if item is _STOP:
                    return
                yield item

        call = self.stub.Subscribe(request_iter(), metadata=auth_metadata(self.session))
        done = threading.Event()
        last_seen = [time.monotonic()]

        def watch() -> None:
            while not done.wait(1):
                if self.stop.is_set():
                    call.cancel()
                    return
                if time.monotonic() - last_seen[0] > self.cfg.sync.stall_timeout_seconds:
                    log.warning("%s: nothing from the server for %d s; reconnecting",
                                self.topic.name, self.cfg.sync.stall_timeout_seconds)
                    call.cancel()
                    return

        threading.Thread(target=watch, daemon=True).start()
        got_response = False
        try:
            for resp in call:
                last_seen[0] = time.monotonic()
                got_response = True
                if self._force_latest:
                    self._force_latest = False
                # Keep one request outstanding so the server never waits on us
                # (it closes the stream 60 s after a batch with nothing pending).
                if resp.pending_num_requested == 0:
                    requests.put(pb.FetchRequest(topic_name=self.topic.name, num_requested=self.cfg.sync.batch_size))
                events = [RawEvent(e.replay_id, e.event.schema_id, e.event.payload) for e in resp.events]
                self._check_lock()
                isolate = bool(events) and events[0].replay_id == self._isolate_key
                try:
                    self.events_applied += self.processor.handle(events, resp.latest_replay_id, isolate=isolate)
                except (*self.conn_errors, LockLost):
                    raise
                except Exception:
                    if events:
                        self._note_failure(events[0].replay_id)
                    raise
                if isolate:
                    self._isolate_key = None
                if self.stop.is_set():
                    break
        except grpc.RpcError as err:
            if used_custom and not got_response and _looks_like_replay_error(err):
                self._handle_expired(cp)
                raise ReplayExpired() from err
            raise
        finally:
            done.set()
            requests.put(_STOP)
            call.cancel()

    def _handle_expired(self, cp) -> None:
        since = catchup_since(cp[1], cp[2], self.cfg.sync.overflow_lookback_seconds)
        log.error("%s: replay position expired (outside the 72-hour window); resubscribing from latest "
                  "and re-reading changes since %s", self.topic.name, since)
        # Queue the catch-up durably before moving the position on.
        with self.sink.transaction():
            for obj in objects_for_topic(self.topic):
                self.sink.enqueue_repair(obj, since, "replay position expired")
        self._force_latest = True


def _looks_like_replay_error(err: grpc.RpcError) -> bool:
    text = (error_code(err) + " " + (err.details() if hasattr(err, "details") else "") or "").lower()
    return "replay" in text


def run_all(cfg: Config, session: Session, rest: SalesforceRest | None, types, stop: threading.Event) -> int:
    objects: list[str] = []
    for t in cfg.topics:
        objects += [o for o in objects_for_topic(t) if o not in objects]
    repairer = Repairer(cfg, rest, types, objects) if rest else None
    if repairer:
        repairer.start()
    threads = []
    for topic in cfg.topics:
        sub = TopicSubscriber(cfg, topic, session, rest, types, repairer, stop)
        t = threading.Thread(target=sub.run, name=f"sub:{topic.name}", daemon=True)
        t.start()
        threads.append(t)
    crashed = False
    while not stop.is_set():
        if not all(t.is_alive() for t in threads):
            log.error("a subscriber thread exited unexpectedly; stopping so the supervisor restarts the service")
            crashed = True
            stop.set()
            break
        time.sleep(1)
    if repairer:
        repairer.stop.set()
    for t in threads:
        t.join(timeout=10)
    return 1 if crashed else 0
