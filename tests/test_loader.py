"""Unseen-row lookups, load state, the Bulk API initial load and the staged merge."""
import gzip
import json
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from sfsync.auth import AuthError
from sfsync.loader import bootstrap_object, resync_object
from sfsync.processor import Repairer, TypeCache
from sfsync.rest import BulkJobFailed, SalesforceApiError, SalesforceRest
from sfsync.sinks.base import LIVE, LOADING, ObjectState, Sink

from .fakes import FakeSession, header, rid
from .test_postgres import TS, create, env, queue_rows, row  # noqa: F401 - env is a fixture


def sf_row(n, name, stamp="2025-12-01T00:00:00.000+0000", deleted=False):
    return {"Id": rid(n), "Name": name, "SystemModstamp": stamp, "IsDeleted": deleted}


def update(env, n, ts, **fields):  # noqa: F811
    base = {"ChangeEventHeader": header("Account", [rid(n)], "UPDATE", ts, changed=list(fields))}
    base.update(fields)
    return env.ev(base)


def state(env, obj="Account"):  # noqa: F811
    return env.sink.object_state(obj)


def unload(env):  # noqa: F811
    env.conn.execute(f'DELETE FROM "{env.schema}".sf_object_state')


# ---------------------------------------------------------------- unseen-row lookups
def test_unseen_rows_of_a_batch_are_read_in_one_call(env):  # noqa: F811
    for n in range(100, 140):
        env.rest.records[("Account", rid(n))] = sf_row(n, f"full {n}") | {"Rating": "Hot"}
    env.proc.handle([update(env, n, TS + n, Type="Customer") for n in range(100, 140)], None)
    assert [c.split()[0] for c in env.rest.calls] == ["fetch"]  # one call, not 40
    r = row(env, rid(120))
    assert (r["name"], r["rating"]) == ("full 120", "Hot")  # the whole record, not only the changed field


def test_row_created_earlier_in_the_batch_is_not_looked_up(env):  # noqa: F811
    env.proc.handle([create(env, 150, TS, Name="new"), update(env, 150, TS + 1, Type="Customer")], None)
    assert env.rest.calls == []
    assert (row(env, rid(150))["name"], row(env, rid(150))["type"]) == ("new", "Customer")


def test_existing_rows_need_no_lookup(env):  # noqa: F811
    env.proc.handle([create(env, 151, TS, Name="here")], None)
    env.proc.handle([update(env, 151, TS + 5, Type="Customer")], None)
    assert env.rest.calls == []


def test_low_api_allowance_stops_lookups_and_queues_a_reread(env):  # noqa: F811
    env.cfg.sync.api_reserve_percent = 10
    env.rest.api_used, env.rest.api_max = 95, 100
    env.rest._usage_at = float("inf")  # a fresh reading: no refresh from /limits
    env.proc.handle([create(env, 160, TS, Name="known")], None)
    env.proc.handle([update(env, 160, TS + 5, Type="Customer"), update(env, 161, TS + 6, Type="Customer")], None)
    assert env.rest.calls == []
    assert row(env, rid(160))["type"] == "Customer"  # known rows still follow the stream
    assert row(env, rid(161)) is None  # no half-filled row for the unseen one
    [(obj, since, reason)] = queue_rows(env)
    assert obj == "Account" and "API allowance low" in reason
    assert since == datetime.fromtimestamp((TS + 6) / 1000, tz=timezone.utc) - timedelta(seconds=300)
    # ... and the re-read itself waits until the allowance has recovered
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])
    rep.run_job(env.sink, *env.sink.next_repair())
    assert env.rest.calls == [] and len(queue_rows(env)) == 1


def test_api_usage_is_read_from_response_headers():
    rest = SalesforceRest(FakeSession(), "62.0")
    assert rest.api_low(10) is False  # unknown usage does not block anything
    rest._note_usage(type("R", (), {"headers": {"Sforce-Limit-Info": "api-usage=9100/10000; api-bursts=1/750"}}))
    assert (rest.api_used, rest.api_max) == (9100, 10000)
    assert rest.api_low(10) is True and rest.api_low(5) is False and rest.api_low(0) is False


# ---------------------------------------------------------------- load state
def test_reconcile_skips_an_object_that_was_never_loaded(env, caplog):  # noqa: F811
    unload(env)
    for n in range(200, 210):
        env.rest.records[("Account", rid(n))] = sf_row(n, f"a{n}", "2099-01-01T00:00:00.000+0000")
    env.proc.handle([create(env, 200, TS, Name="only this one")], None)
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])
    t0 = datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc)
    rep.schedule_reconcile(env.sink, now=t0)
    assert rep.schedule_reconcile(env.sink, now=t0 + timedelta(hours=25)) is True
    assert queue_rows(env) == []  # 1 of 10 rows: a missing load, not drift
    assert "has not been loaded: the mirror holds 1 of 10 rows" in caplog.text
    assert state(env) is None
    # a re-read queued for another reason is dropped as well, without reading anything
    env.sink.enqueue_repair("Account", None, "overflow event")
    rep.run_job(env.sink, *env.sink.next_repair())
    assert queue_rows(env) == [] and not any(c.startswith(("since", "bulk")) for c in env.rest.calls)


def test_object_whose_mirror_is_complete_is_recognised_as_loaded(env):  # noqa: F811
    unload(env)
    for n in range(220, 223):
        env.rest.records[("Account", rid(n))] = sf_row(n, f"a{n}")
        env.proc.handle([create(env, n, TS, Name=f"a{n}")], None)
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])
    t0 = datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc)
    rep.schedule_reconcile(env.sink, now=t0)
    rep.schedule_reconcile(env.sink, now=t0 + timedelta(hours=25))
    assert state(env).state == LIVE and [r[0] for r in queue_rows(env)] == ["Account"]


@pytest.mark.parametrize("error", [requests.ReadTimeout("slow"), SalesforceApiError("limit", 403, "REQUEST_LIMIT_EXCEEDED"),
                                   AuthError("login failed")])
def test_failed_row_count_never_drops_a_reread(env, monkeypatch, error):  # noqa: F811
    """Right after an upgrade no object has a state yet; a failed COUNT() says nothing about it."""
    unload(env)
    env.rest.records[("Account", rid(230))] = sf_row(230, "from sf")
    env.proc.handle([create(env, 230, TS, Name="a")], None)
    env.sink.enqueue_repair("Account", None, "wildcard")
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])
    real = env.rest.count_modified_since

    def fails(*a, **kw):
        raise error

    monkeypatch.setattr(env.rest, "count_modified_since", fails)
    job = env.sink.next_repair()
    rep.run_job(env.sink, *job)
    assert len(queue_rows(env)) == 1 and env.sink.next_repair() is None  # kept, with backoff
    t0 = datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc)
    rep.schedule_reconcile(env.sink, now=t0)
    rep.schedule_reconcile(env.sink, now=t0 + timedelta(hours=25))  # queued too: it waits for an answer
    assert len(queue_rows(env)) == 1 and state(env) is None

    monkeypatch.setattr(env.rest, "count_modified_since", real)  # no six-hour wait after a failure
    sobject, since, attempts, generation = env.conn.execute(
        f'SELECT sobject, since, attempts, generation FROM "{env.schema}".sf_repair_queue').fetchone()
    rep.run_job(env.sink, sobject, since, attempts, generation)
    assert state(env).state == LIVE and queue_rows(env) == []


def test_low_allowance_keeps_the_reread_of_an_object_without_a_state(env):  # noqa: F811
    unload(env)
    env.cfg.sync.api_reserve_percent = 10
    env.rest.api_used, env.rest.api_max, env.rest._usage_at = 95, 100, float("inf")
    env.sink.enqueue_repair("Account", None, "overflow event")
    Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"]).run_job(env.sink, *env.sink.next_repair())
    assert env.rest.calls == [] and len(queue_rows(env)) == 1


@pytest.mark.parametrize("mode, loaded", [("hard", True), ("soft", False)])
def test_recycle_bin_rows_only_count_when_the_mirror_keeps_them(env, mode, loaded):  # noqa: F811
    unload(env)
    env.cfg.sync.delete_mode = mode
    env.proc.handle([create(env, 240, TS, Name="a")], None)
    env.rest.records[("Account", rid(240))] = sf_row(240, "a")
    env.rest.records[("Account", rid(241))] = sf_row(241, "gone", deleted=True)
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])
    assert rep.is_loaded(env.sink, "Account") is loaded


def test_bootstrap_works_on_a_sink_without_load_states(env, monkeypatch):  # noqa: F811
    for name in ("object_state", "set_object_state", "existing_ids", "count_rows"):
        monkeypatch.setattr(type(env.sink), name, getattr(Sink, name))
    env.rest.records[("Account", rid(250))] = sf_row(250, "a")
    assert bootstrap_object(env.rest, env.sink, "Account", env.cfg.sync) == 1


def test_rereads_wait_while_a_load_is_running(env):  # noqa: F811
    env.sink.set_object_state("Account", ObjectState(LOADING, job_id="750x"))
    env.sink.enqueue_repair("Account", None, "overflow event")
    rep = Repairer(env.cfg, env.rest, TypeCache(env.rest), ["Account"])
    rep.run_job(env.sink, *env.sink.next_repair())
    assert env.rest.calls == [] and env.sink.next_repair() is None  # pushed back, not dropped
    assert len(queue_rows(env)) == 1
    env.sink.set_object_state("Account", ObjectState(LIVE))
    assert env.sink.next_repair() is not None  # due as soon as the load is done


# ---------------------------------------------------------------- initial load
def test_small_object_is_loaded_through_rest(env):  # noqa: F811
    unload(env)
    for n in range(300, 305):
        env.rest.records[("Account", rid(n))] = sf_row(n, f"a{n}")
    assert bootstrap_object(env.rest, env.sink, "Account", env.cfg.sync) == 5
    assert [c.split()[0] for c in env.rest.calls] == ["count", "since"]
    assert state(env).state == LIVE and state(env).rows == 5


def test_large_object_is_loaded_through_the_bulk_api_and_queues_a_catch_up(env):  # noqa: F811
    unload(env)
    env.cfg.sync.bulk_threshold_rows = 4
    for n in range(310, 318):
        env.rest.records[("Account", rid(n))] = sf_row(n, f"a{n}", deleted=(n == 317)) | {"AnnualRevenue": "12.50"}
    before = datetime.now(timezone.utc)
    lines = []
    assert bootstrap_object(env.rest, env.sink, "Account", env.cfg.sync, progress=lines.append) == 8
    assert [c.split()[0] for c in env.rest.calls] == ["count", "bulk", "results", "results", "results"]
    assert row(env, rid(312))["name"] == "a312" and str(row(env, rid(312))["annualrevenue"]) == "12.50"
    assert row(env, rid(317))["_sf_deleted"] is True and row(env, rid(316))["_sf_deleted"] is False
    st = state(env)
    assert (st.state, st.rows, st.job_id) == (LIVE, 8, None) and st.loaded_at >= before
    [(obj, since, reason)] = queue_rows(env)  # changes made during the load are re-read afterwards
    assert reason == "catch-up after initial load" and since <= before - timedelta(seconds=890)
    assert any("of 8 rows" in line for line in lines)


def test_interrupted_bulk_load_resumes_where_it_stopped(env, monkeypatch):  # noqa: F811
    unload(env)
    env.cfg.sync.bulk_threshold_rows = 4
    for n in range(320, 329):
        env.rest.records[("Account", rid(n))] = sf_row(n, f"a{n}")
    real = env.rest.bulk_results

    def dies_in_second_page(*a, **kw):
        for i, item in enumerate(real(*a, **kw)):
            if i == 3:
                raise requests.ConnectionError("network down")
            yield item

    monkeypatch.setattr(env.rest, "bulk_results", dies_in_second_page)
    with pytest.raises(requests.ConnectionError):
        bootstrap_object(env.rest, env.sink, "Account", env.cfg.sync)
    st = state(env)
    assert (st.state, st.rows, st.locator) == (LOADING, 3, "3") and st.job_id
    assert queue_rows(env) == []

    monkeypatch.setattr(env.rest, "bulk_results", real)
    env.rest.calls.clear()
    assert bootstrap_object(env.rest, env.sink, "Account", env.cfg.sync) == 9
    assert env.rest.calls == [f"results {st.job_id} 3", f"results {st.job_id} 6"]  # same job, from page two
    assert state(env).state == LIVE
    assert env.conn.execute(f'SELECT count(*) FROM "{env.schema}".account').fetchone()[0] == 9

    env.rest.calls.clear()  # --restart starts over with a new job
    bootstrap_object(env.rest, env.sink, "Account", env.cfg.sync, restart=True)
    assert [c.split()[0] for c in env.rest.calls][:2] == ["count", "bulk"]


def test_load_does_not_overwrite_events_that_arrived_meanwhile(env):  # noqa: F811
    unload(env)
    env.cfg.sync.bulk_threshold_rows = 1
    for n in range(330, 400):
        env.rest.records[("Account", rid(n))] = sf_row(n, "snapshot", "2025-12-17T19:33:20.000+0000")
    env.rest.bulk_page = 70  # one page, large enough for the staged merge
    env.proc.handle([create(env, 330, 1_766_000_000_500, Name="newer event")], None)  # same second, .500
    bootstrap_object(env.rest, env.sink, "Account", env.cfg.sync)
    assert row(env, rid(330))["name"] == "newer event" and row(env, rid(331))["name"] == "snapshot"
    assert row(env, rid(330))["_sf_version_ts"].microsecond == 500_000


def test_large_window_reread_uses_the_bulk_api(env):  # noqa: F811
    env.cfg.sync.bulk_threshold_rows = 3
    for n in range(400, 406):
        env.rest.records[("Account", rid(n))] = sf_row(n, f"a{n}", "2099-01-01T00:00:00.000+0000")
    env.rest.records[("Account", rid(499))] = sf_row(499, "old")
    since = datetime(2098, 1, 1, tzinfo=timezone.utc)
    assert resync_object(env.rest, env.sink, "Account", since, env.cfg.sync) == 6
    assert [c.split()[0] for c in env.rest.calls] == ["count", "bulk", "results", "results"]
    env.rest.calls.clear()
    env.cfg.sync.bulk_threshold_rows = 0  # Bulk API switched off
    resync_object(env.rest, env.sink, "Account", since, env.cfg.sync)
    assert [c.split()[0] for c in env.rest.calls] == ["since"]


# ---------------------------------------------------------------- staged merge
def test_staged_merge_matches_row_by_row_upserts(env):  # noqa: F811
    env.sink.apply_rest_records("Account", [sf_row(500, "older rest row", "2025-01-01T00:00:00.000+0000")])
    env.proc.handle([create(env, 501, 1_766_000_000_500, Name="event row")], None)
    page = [sf_row(n, f"n{n}", "2025-12-17T19:33:20.000+0000") | {
        "AnnualRevenue": "1.5", "NumberOfEmployees": "7", "SLAExpirationDate__c": "2026-03-01",
        "Description": 'multi\nline, "quoted"'} for n in range(500, 600)]
    page.append(dict(page[0], Name="last one wins"))  # a repeated Id must not break the merge
    assert env.sink.apply_rest_records("Account", page) == 99  # all but the event-written row
    assert row(env, rid(500))["name"] == "last one wins"
    assert row(env, rid(501))["name"] == "event row"
    r = row(env, rid(550))
    assert (str(r["annualrevenue"]), r["numberofemployees"], str(r["slaexpirationdate__c"])) == ("1.5", 7, "2026-03-01")
    assert r["description"] == 'multi\nline, "quoted"' and r["_sf_replay_id"] is None
    assert env.sink.apply_rest_records("Account", page) == 99  # idempotent


# ---------------------------------------------------------------- Bulk API over HTTP
CSV_PAGES = {
    None: ('"Id","Name","IsDeleted","Description"\n'
           '"001000000000001AAA","Ac""me","false","two\nlines"\n'
           '"001000000000002AAA","","true",""\n', "MTAw"),
    "MTAw": ('"Id","Name","IsDeleted","Description"\n"001000000000003AAA","Ünï","false","x"\n', "null"),
}


class BulkHandler(BaseHTTPRequestHandler):
    polls = 0
    fail = False
    seen: list = []

    def log_message(self, *a):
        pass

    def _send(self, body: bytes, ctype="application/json", extra=None, encoding=None):
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Sforce-Limit-Info", "api-usage=41/15000")
        if encoding:
            self.send_header("Content-Encoding", encoding)
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        type(self).seen.append(("POST", self.path, body))
        self._send(json.dumps({"id": "750JOB", "state": "UploadComplete"}).encode())

    def do_GET(self):
        url = urlparse(self.path)
        q = parse_qs(url.query)
        type(self).seen.append(("GET", url.path, q))
        if url.path.endswith("/describe"):
            self._send(json.dumps({"fields": [{"name": "Id", "type": "id"}, {"name": "Name", "type": "string"},
                                              {"name": "IsDeleted", "type": "boolean"},
                                              {"name": "BillingAddress", "type": "address"},
                                              {"name": "Description", "type": "textarea"}]}).encode())
        elif url.path.endswith("/results"):
            text, nxt = CSV_PAGES[q.get("locator", [None])[0]]
            self._send(gzip.compress(text.encode()), "text/csv", {"Sforce-Locator": nxt}, encoding="gzip")
        elif url.path.endswith("/750JOB"):
            type(self).polls += 1
            st = ("Failed" if type(self).fail else "JobComplete") if type(self).polls >= 3 else "InProgress"
            self._send(json.dumps({"id": "750JOB", "state": st, "numberRecordsProcessed": 3,
                                   "errorMessage": "INVALID_FIELD: gone"}).encode())
        elif url.path.endswith("/queryAll"):
            self._send(json.dumps({"totalSize": 26_000_000, "records": []}).encode())
        else:
            self.send_error(404)


@pytest.fixture
def bulk_rest():
    BulkHandler.polls, BulkHandler.fail, BulkHandler.seen = 0, False, []
    server = ThreadingHTTPServer(("127.0.0.1", 0), BulkHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    session = FakeSession()
    session.http = requests.Session()
    session.creds.instance_url = f"http://127.0.0.1:{server.server_port}"
    rest = SalesforceRest(session, "62.0")
    rest._sleep = lambda s: None
    yield rest
    server.shutdown()


def test_bulk_query_job_over_http(bulk_rest):
    since = datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert bulk_rest.count_modified_since("Account", since) == 26_000_000
    job = bulk_rest.bulk_create("Account", since)
    post = next(e for e in BulkHandler.seen if e[0] == "POST")
    assert post[1] == "/services/data/v62.0/jobs/query"
    assert post[2] == {"operation": "queryAll", "query": "SELECT Id, Name, IsDeleted, Description FROM Account "
                                                         "WHERE SystemModstamp >= 2026-01-01T00:00:00Z"}
    assert bulk_rest.bulk_wait(job)["numberRecordsProcessed"] == 3 and BulkHandler.polls == 3
    out = list(bulk_rest.bulk_results("Account", job, None, page_rows=2, chunk_rows=1))
    assert [(len(r), loc, end) for r, loc, end in out] == [(1, None, False), (1, None, False), (0, "MTAw", True),
                                                           (1, None, False), (0, None, True)]
    rows = [r for chunk, _, _ in out for r in chunk]
    assert rows[0] == {"Id": "001000000000001AAA", "Name": 'Ac"me', "IsDeleted": False, "Description": "two\nlines"}
    assert rows[1] == {"Id": "001000000000002AAA", "Name": None, "IsDeleted": True, "Description": None}
    assert rows[2]["Name"] == "Ünï"
    results = [e[2] for e in BulkHandler.seen if e[1].endswith("/results")]
    assert results == [{"maxRecords": ["2"]}, {"maxRecords": ["2"], "locator": ["MTAw"]}]
    assert (bulk_rest.api_used, bulk_rest.api_max) == (41, 15000)
    # resuming from a stored locator reads only the remaining page
    assert [r["Id"] for c, _, _ in bulk_rest.bulk_results("Account", job, "MTAw") for r in c] == ["001000000000003AAA"]


def test_failed_bulk_job_raises(bulk_rest):
    BulkHandler.fail = True
    with pytest.raises(BulkJobFailed, match="INVALID_FIELD"):
        bulk_rest.bulk_wait(bulk_rest.bulk_create("Account", None))
