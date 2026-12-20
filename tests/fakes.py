"""Test doubles: an Avro CDC schema, a fake Pub/Sub API gRPC server and a fake REST API."""
from __future__ import annotations

import io
import json
import threading
import time
from concurrent import futures

import fastavro
import grpc

from sfsync._proto import pubsub_api_pb2 as pb
from sfsync._proto import pubsub_api_pb2_grpc as pb_grpc
from sfsync.auth import Credentials
from sfsync.rest import SalesforceRest

HEADER = {
    "type": "record", "name": "ChangeEventHeader", "namespace": "com.sforce.eventbus",
    "fields": [
        {"name": "entityName", "type": "string"},
        {"name": "recordIds", "type": {"type": "array", "items": "string"}},
        {"name": "changeType", "type": {"type": "enum", "name": "ChangeType", "symbols": [
            "CREATE", "UPDATE", "DELETE", "UNDELETE", "GAP_CREATE", "GAP_UPDATE", "GAP_DELETE",
            "GAP_UNDELETE", "GAP_OVERFLOW", "SNAPSHOT"]}},
        {"name": "changeOrigin", "type": "string"},
        {"name": "transactionKey", "type": "string"},
        {"name": "sequenceNumber", "type": "int"},
        {"name": "commitTimestamp", "type": "long"},
        {"name": "commitNumber", "type": "long"},
        {"name": "commitUser", "type": "string"},
        {"name": "nulledFields", "type": {"type": "array", "items": "string"}},
        {"name": "diffFields", "type": {"type": "array", "items": "string"}},
        {"name": "changedFields", "type": {"type": "array", "items": "string"}},
    ],
}

ADDRESS = {"type": "record", "name": "Address", "namespace": "com.sforce.eventbus", "fields": [
    {"name": n, "type": ["null", "string"], "default": None} for n in ("Street", "City", "State", "PostalCode", "Country")
]}


def account_schema(extra_fields: list[dict] | None = None) -> dict:
    fields = [
        {"name": "ChangeEventHeader", "type": HEADER},                                   # 0
        {"name": "Name", "type": ["null", "string"], "default": None},                   # 1
        {"name": "Type", "type": ["null", "string"], "default": None},                   # 2
        {"name": "BillingAddress", "type": ["null", ADDRESS], "default": None},          # 3
        {"name": "AnnualRevenue", "type": ["null", "double"], "default": None},          # 4
        {"name": "NumberOfEmployees", "type": ["null", "int"], "default": None},         # 5
        {"name": "Description", "type": ["null", "string"], "default": None},            # 6
        {"name": "SLAExpirationDate__c", "type": ["null", "int"], "default": None},      # 7
        {"name": "LastModifiedDate", "type": ["null", "long"], "default": None},         # 8
    ] + (extra_fields or [])
    return {"type": "record", "name": "AccountChangeEvent", "namespace": "com.sforce.eventbus", "fields": fields}


ACCOUNT_TYPES = {
    "Id": "id", "Name": "string", "Type": "picklist", "BillingStreet": "textarea", "BillingCity": "string",
    "BillingState": "string", "BillingPostalCode": "string", "BillingCountry": "string",
    "BillingAddress": "address", "AnnualRevenue": "currency", "NumberOfEmployees": "int",
    "Description": "textarea", "SLAExpirationDate__c": "date", "LastModifiedDate": "datetime",
    "SystemModstamp": "datetime", "IsDeleted": "boolean", "Rating": "picklist",
}


def bitmap(schema: dict, names: list[str]) -> list[str]:
    """Build changedFields/nulledFields entries the way Salesforce does."""
    top = [f["name"] for f in schema["fields"]]
    value, nested = 0, {}
    for n in names:
        if "." in n:
            parent, child = n.split(".")
            pos = top.index(parent)
            ptype = schema["fields"][pos]["type"]
            rec = next(t for t in (ptype if isinstance(ptype, list) else [ptype]) if isinstance(t, dict))
            kids = [f["name"] for f in rec["fields"]]
            nested[pos] = nested.get(pos, 0) | (1 << kids.index(child))
            value |= 1 << pos
        else:
            value |= 1 << top.index(n)
    out = [hex(value)] if value else []
    out += [f"{pos}-{hex(v)}" for pos, v in sorted(nested.items())]
    return out


def header(entity, ids, change, ts_ms, changed=(), nulled=(), diff=(), schema=None, seq=1):
    schema = schema or account_schema()
    return {
        "entityName": entity, "recordIds": list(ids), "changeType": change, "changeOrigin": "test",
        "transactionKey": "tx", "sequenceNumber": seq, "commitTimestamp": ts_ms, "commitNumber": ts_ms,
        "commitUser": "005000000000001AAA",
        "nulledFields": bitmap(schema, list(nulled)), "diffFields": bitmap(schema, list(diff)),
        "changedFields": bitmap(schema, list(changed)),
    }


def encode(schema: dict, record: dict) -> bytes:
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(schema), record)
    return buf.getvalue()


def rid(n: int, prefix: str = "001") -> str:
    return f"{prefix}{n:012d}AAA"


# ---------------------------------------------------------------------------
class FakeSession:
    def __init__(self):
        self.creds = Credentials("tok", "https://example.my.salesforce.com", "00D000000000001EAA", time.time())
        self.refreshes = 0
        self.http = None

    def get(self):
        return self.creds

    def refresh(self, stale=None):
        self.refreshes += 1
        return self.creds


class FakeRest(SalesforceRest):
    """In-memory org: records keyed by (object, Id), each a dict of REST-style values."""

    def __init__(self, types: dict[str, dict[str, str]] | None = None):
        super().__init__(FakeSession(), "62.0")
        self.types = types or {"Account": dict(ACCOUNT_TYPES)}
        self.records: dict[tuple[str, str], dict] = {}
        self.calls: list[str] = []

    def describe(self, sobject, refresh=False):
        return {"fields": [{"name": n, "type": t} for n, t in self.types[sobject].items()]}

    def fetch_by_ids(self, sobject, ids):
        self.calls.append(f"fetch {sobject} {sorted(ids)}")
        return [dict(self.records[(sobject, i)]) for i in ids if (sobject, i) in self.records]

    def count_modified_since(self, sobject, since, include_deleted=True):
        self.calls.append(f"count {sobject} {since}")
        return sum(include_deleted or not r.get("IsDeleted") for r in self._rows(sobject, since))

    def _rows(self, sobject, since):
        return [dict(r) for (o, _), r in self.records.items() if o == sobject
                and (since is None or r["SystemModstamp"] >= since.strftime("%Y-%m-%dT%H:%M:%S.000+0000"))]

    # Bulk API: a job is a snapshot of the matching rows, served in pages of `bulk_page`.
    bulk_page = 3

    def bulk_create(self, sobject, since):
        self.calls.append(f"bulk {sobject} {since}")
        self.jobs = getattr(self, "jobs", {})
        job_id = f"750{len(self.jobs):015d}"
        self.jobs[job_id] = self._rows(sobject, since)
        return job_id

    def bulk_status(self, job_id):
        return {"id": job_id, "state": "JobComplete", "numberRecordsProcessed": len(self.jobs[job_id])}

    def bulk_wait(self, job_id, on_poll=None):
        return self.bulk_status(job_id)

    def bulk_results(self, sobject, job_id, locator=None, page_rows=50_000, chunk_rows=5_000):
        rows, pos = self.jobs[job_id], int(locator or 0)
        while True:
            self.calls.append(f"results {job_id} {pos}")
            page = [{k: (str(v).lower() if isinstance(v, bool) else v) for k, v in r.items()}
                    for r in rows[pos:pos + self.bulk_page]]
            for r in page:  # like the real client: text values, booleans converted
                for k in r:
                    if self.types[sobject].get(k) == "boolean" and r[k] is not None:
                        r[k] = r[k] == "true"
            pos += self.bulk_page
            nxt = str(pos) if pos < len(rows) else None
            yield page[:2], None, False  # a page arrives in chunks
            yield page[2:], nxt, True
            if nxt is None:
                return

    def modified_since(self, sobject, since):
        self.calls.append(f"since {sobject} {since}")
        rows = [dict(r) for (o, _), r in self.records.items() if o == sobject
                and (since is None or r["SystemModstamp"] >= since.strftime("%Y-%m-%dT%H:%M:%S.000+0000"))]
        for i in range(0, len(rows), 2):  # small pages to exercise paging
            yield rows[i:i + 2]


# ---------------------------------------------------------------------------
class FakePubSub(pb_grpc.PubSubServicer):
    """Enough of the Pub/Sub API for the subscriber: GetTopic, GetSchema and Subscribe
    with replay presets, flow control, keepalives and an expiring retention window."""

    def __init__(self, keepalive_s: float = 0.5):
        self.schemas: dict[str, str] = {}
        self.topics: dict[str, str] = {}  # topic -> schema id
        self.events: dict[str, list[tuple[int, str, bytes]]] = {}
        self.retained_from: dict[str, int] = {}
        self.cond = threading.Condition()
        self.keepalive_s = keepalive_s
        self.subscribe_calls: list[tuple[str, int, int]] = []  # (topic, preset, replay)
        self.max_requested_seen = 0

    def add_topic(self, topic: str, schema: dict) -> str:
        sid = f"schema-{len(self.schemas) + 1}"
        self.schemas[sid] = json.dumps(schema)
        self.topics[topic] = sid
        self.events.setdefault(topic, [])
        self.retained_from.setdefault(topic, 1)
        return sid

    def publish(self, topic: str, payload: bytes, schema_id: str | None = None) -> int:
        with self.cond:
            evs = self.events[topic]
            replay = (evs[-1][0] if evs else 1000) + 7  # not contiguous, like the real thing
            evs.append((replay, schema_id or self.topics[topic], payload))
            self.cond.notify_all()
            return replay

    def expire_before(self, topic: str, replay: int) -> None:
        self.retained_from[topic] = replay

    def _read(self, request_iterator, lock, state, first_seen):
        for req in request_iterator:
            with lock:
                if state["topic"] is None:
                    state.update(topic=req.topic_name, preset=req.replay_preset, replay=req.replay_id)
                    first_seen.set()
                state["pending"] += req.num_requested
                self.max_requested_seen = max(self.max_requested_seen, req.num_requested)
            with self.cond:
                self.cond.notify_all()

    # --- RPCs -------------------------------------------------------------
    def GetTopic(self, request, context):
        return pb.TopicInfo(topic_name=request.topic_name, schema_id=self.topics[request.topic_name],
                            can_subscribe=True, can_publish=False)

    def GetSchema(self, request, context):
        _check_auth(context)
        return pb.SchemaInfo(schema_id=request.schema_id, schema_json=self.schemas[request.schema_id])

    def Subscribe(self, request_iterator, context):
        _check_auth(context)
        lock = threading.Lock()
        state = {"pending": 0, "topic": None, "preset": None, "replay": b""}
        first_seen = threading.Event()

        def reader():
            try:
                self._read(request_iterator, lock, state, first_seen)
            except grpc.RpcError:
                pass  # client went away

        threading.Thread(target=reader, daemon=True).start()
        first_seen.wait(5)
        topic = state["topic"]
        evs = self.events[topic]
        replay_in = int.from_bytes(state["replay"], "big") if state["replay"] else 0
        self.subscribe_calls.append((topic, state["preset"], replay_in))
        if state["preset"] == pb.ReplayPreset.CUSTOM:
            if replay_in < self.retained_from[topic] - 1:
                context.set_trailing_metadata((("error-code", "sfdc.platform.eventbus.grpc.subscription.fetch.replayid.corrupted"),))
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "The Replay ID validation failed")
            pos = next((i for i, e in enumerate(evs) if e[0] > replay_in), len(evs))
        elif state["preset"] == pb.ReplayPreset.EARLIEST:
            pos = 0
        else:
            pos = len(evs)
        while context.is_active():
            with self.cond:
                self.cond.wait_for(lambda: (pos < len(evs) and state["pending"] > 0) or not context.is_active(),
                                   timeout=self.keepalive_s)
                with lock:
                    n = min(state["pending"], len(evs) - pos)
                    batch = evs[pos:pos + n]
                    pos += n
                    state["pending"] -= n
                    pending = state["pending"]
            latest = (evs[pos - 1][0] if pos else 1000).to_bytes(8, "big")
            if batch:
                yield pb.FetchResponse(
                    events=[pb.ConsumerEvent(event=pb.ProducerEvent(id=str(r), schema_id=s, payload=p),
                                             replay_id=r.to_bytes(8, "big")) for r, s, p in batch],
                    latest_replay_id=latest, rpc_id="t", pending_num_requested=pending)
            elif context.is_active():
                yield pb.FetchResponse(latest_replay_id=latest, rpc_id="t", pending_num_requested=pending)


def _check_auth(context):
    md = dict(context.invocation_metadata())
    for k in ("accesstoken", "instanceurl", "tenantid"):
        if not md.get(k):
            context.abort(grpc.StatusCode.UNAUTHENTICATED, f"missing {k}")


def start_server(servicer: FakePubSub) -> tuple[grpc.Server, str]:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    pb_grpc.add_PubSubServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    return server, f"127.0.0.1:{port}"
