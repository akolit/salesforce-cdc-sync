from datetime import datetime, timezone

from sfsync.auth import Session
from sfsync.config import SalesforceConfig
from sfsync.rest import SalesforceRest


class Resp:
    def __init__(self, status, body):
        self.status_code, self._body, self.text = status, body, str(body)

    def json(self):
        return self._body

    def raise_for_status(self):
        assert self.status_code < 400


class FakeHttp:
    def __init__(self):
        self.log = []
        self.token_n = 0

    def post(self, url, data, timeout):
        self.log.append(("POST", url, data["grant_type"]))
        self.token_n += 1
        return Resp(200, {"access_token": f"t{self.token_n}", "instance_url": "https://acme.my.salesforce.com",
                          "id": "https://login.salesforce.com/id/00D5g000000abcdEAA/0055g000000xyzAAA"})

    def request(self, method, url, headers, timeout, params=None, json=None):
        self.log.append((method, url, headers["Authorization"], params))
        if headers["Authorization"] == "Bearer t1":
            return Resp(401, {})  # first token "expired"
        if "/composite/sobjects/" in url:
            assert method == "POST" and json["fields"] == ["Id", "Name", "SystemModstamp"]
            return Resp(200, [{"attributes": {}, "Id": i, "Name": "n"} if i.endswith("1AAA") else None for i in json["ids"]])
        if url.endswith("/query"):
            return Resp(200, {"records": []})
        if url.endswith("/queryAll"):
            return Resp(200, {"records": [{"attributes": {}, "Id": "a"}], "nextRecordsUrl": "/services/data/v62.0/query/01g-2000"})
        if "01g-2000" in url:
            return Resp(200, {"records": [{"attributes": {}, "Id": "b"}]})
        if url.endswith("/describe"):
            return Resp(200, {"fields": [{"name": "Id", "type": "id"}, {"name": "Name", "type": "string"},
                                         {"name": "BillingAddress", "type": "address"},
                                         {"name": "SystemModstamp", "type": "datetime"}]})
        raise AssertionError(url)


def test_client_credentials_login_reads_org_id_and_refreshes_on_401():
    http = FakeHttp()
    s = Session(SalesforceConfig(login_url="https://acme.my.salesforce.com", client_id="k", client_secret="s"), http)
    assert s.get().tenant_id == "00D5g000000abcdEAA"
    rest = SalesforceRest(s, "62.0")
    pages = list(rest.modified_since("Account", datetime(2026, 1, 1, tzinfo=timezone.utc)))
    assert [r["Id"] for p in pages for r in p] == ["a", "b"]
    soql = next(e[3]["q"] for e in http.log if e[0] == "GET" and e[1].endswith("/queryAll") and e[3])
    assert soql == ("SELECT Id, Name, SystemModstamp FROM Account WHERE SystemModstamp >= 2026-01-01T00:00:00Z "
                    "ORDER BY SystemModstamp")
    assert http.token_n == 2  # logged in again after the 401
    recs = rest.fetch_by_ids("Account", ["001000000000001AAA", "001000000000002AAA"])
    assert recs == [{"Id": "001000000000001AAA", "Name": "n"}]


def test_discover_lists_cdc_and_platform_events(capsys, tmp_path, monkeypatch):
    from sfsync import cli

    class DiscoverHttp(FakeHttp):
        def request(self, method, url, headers, timeout, params=None, json=None):
            if url.endswith("/tooling/query"):
                return Resp(200, {"records": [
                    {"DeveloperName": "ChangeEvents_AccountChangeEvent", "EventChannel": "ChangeEvents",
                     "SelectedEntity": "AccountChangeEvent"},
                    {"DeveloperName": "Mirror_chn_Contact", "EventChannel": "Mirror__chn",
                     "SelectedEntity": "ContactChangeEvent"}]})
            if url.endswith("/sobjects"):
                return Resp(200, {"sobjects": [{"name": "Account"}, {"name": "Contact_Change__e"}]})
            if url.endswith("/Contact_Change__e/describe"):
                return Resp(200, {"fields": [{"name": "ReplayId", "type": "string"},
                                             {"name": "Record_Id__c", "type": "string"},
                                             {"name": "Operation__c", "type": "string"}]})
            raise AssertionError(url)

    import requests
    monkeypatch.setattr(requests, "Session", DiscoverHttp)
    cfg = tmp_path / "c.yaml"
    cfg.write_text("salesforce: {login_url: 'https://acme.my.salesforce.com', client_id: k, client_secret: s}\n"
                   "database: {dsn: 'postgresql://x'}\ntopics: []\n")
    assert cli.main(["--config", str(cfg), "discover"]) == 0
    out = capsys.readouterr().out
    assert "/data/AccountChangeEvent" in out and "/data/Mirror__chn" in out
    assert "/event/Contact_Change__e" in out and "Record_Id__c, Operation__c" in out
