"""Salesforce REST API: describe, query and queryAll, used for typing columns,
bootstrapping tables and repairing gaps."""
from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import datetime, timezone

import requests

from .auth import Session

log = logging.getLogger(__name__)

# Field types that are compound containers in describe; their parts are real
# fields of their own (BillingStreet, BillingCity, ...), so the container is skipped.
COMPOUND_TYPES = {"address", "location"}
# Field types that cannot be selected in bulk or are not useful in a mirror.
SKIP_TYPES = COMPOUND_TYPES | {"base64"}

IDS_PER_REQUEST = 2000  # sObject Collections retrieve limit


class SalesforceApiError(RuntimeError):
    def __init__(self, message: str, status: int, body: str):
        super().__init__(message)
        self.status, self.body = status, body


class SalesforceRest:
    def __init__(self, session: Session, api_version: str):
        self.session = session
        self.api_version = api_version
        self._describe: dict[str, dict] = {}

    # ------------------------------------------------------------------
    def _request(self, method: str, path_or_url: str, **kw) -> requests.Response:
        for attempt in (1, 2):
            creds = self.session.get()
            url = path_or_url if path_or_url.startswith("http") else creds.instance_url.rstrip("/") + path_or_url
            resp = self.session.http.request(
                method, url, headers={"Authorization": f"Bearer {creds.access_token}"}, timeout=120, **kw
            )
            if resp.status_code == 401 and attempt == 1:
                self.session.refresh(creds)
                continue
            if resp.status_code >= 400:
                raise SalesforceApiError(f"{method} {url.split('?')[0]} -> {resp.status_code}: {resp.text[:500]}",
                                         resp.status_code, resp.text)
            return resp
        raise AssertionError("unreachable")

    def _base(self) -> str:
        return f"/services/data/v{self.api_version}"

    # ------------------------------------------------------------------
    def describe(self, sobject: str, refresh: bool = False) -> dict:
        if refresh or sobject not in self._describe:
            self._describe[sobject] = self._request("GET", f"{self._base()}/sobjects/{sobject}/describe").json()
        return self._describe[sobject]

    def field_types(self, sobject: str, refresh: bool = False) -> dict[str, str]:
        """Field name -> Salesforce field type (string, datetime, date, double, ...)."""
        return {f["name"]: f["type"] for f in self.describe(sobject, refresh)["fields"]}

    def selectable_fields(self, sobject: str) -> list[str]:
        return [f["name"] for f in self.describe(sobject)["fields"] if f["type"] not in SKIP_TYPES]

    def query_all(self, soql: str) -> Iterator[list[dict]]:
        """Yield pages of records (deleted and archived rows included)."""
        resp = self._request("GET", f"{self._base()}/queryAll", params={"q": soql}).json()
        while True:
            records = resp.get("records", [])
            for r in records:
                r.pop("attributes", None)
            if records:
                yield records
            nxt = resp.get("nextRecordsUrl")
            if not nxt:
                return
            resp = self._request("GET", nxt).json()

    def tooling_query(self, soql: str) -> list[dict]:
        out, resp = [], self._request("GET", f"{self._base()}/tooling/query", params={"q": soql}).json()
        while True:
            out.extend(resp.get("records", []))
            if not resp.get("nextRecordsUrl"):
                return out
            resp = self._request("GET", resp["nextRecordsUrl"]).json()

    def list_sobjects(self) -> list[dict]:
        return self._request("GET", f"{self._base()}/sobjects").json()["sobjects"]

    # ------------------------------------------------------------------
    def fetch_by_ids(self, sobject: str, ids: list[str]) -> list[dict]:
        """Current values of the given records. Uses the sObject Collections endpoint
        (POST, Ids and fields in the body), so wide objects never hit URL length limits.
        Records that no longer exist are simply absent from the result."""
        unique = sorted({_soql_id(x) for x in ids})
        return self._with_field_retry(sobject, lambda: self._retrieve(sobject, unique))

    def _retrieve(self, sobject: str, ids: list[str]) -> list[dict]:
        fields = self.selectable_fields(sobject)
        out: list[dict] = []
        for i in range(0, len(ids), IDS_PER_REQUEST):
            resp = self._request("POST", f"{self._base()}/composite/sobjects/{sobject}",
                                 json={"ids": ids[i : i + IDS_PER_REQUEST], "fields": fields}).json()
            for r in resp:
                if r:
                    r.pop("attributes", None)
                    out.append(r)
        return out

    def modified_since(self, sobject: str, since: datetime | None) -> Iterator[list[dict]]:
        soql = self._with_field_retry(sobject, lambda: self._since_soql(sobject, since, probe=True))
        yield from self.query_all(soql)

    def _since_soql(self, sobject: str, since: datetime | None, probe: bool) -> str:
        fields = ", ".join(self.selectable_fields(sobject))
        soql = f"SELECT {fields} FROM {sobject}"
        if since is not None:
            soql += " WHERE SystemModstamp >= " + since.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        soql += " ORDER BY SystemModstamp"
        if probe:  # validate the field list cheaply before the real query starts
            self._request("GET", f"{self._base()}/query", params={"q": f"SELECT {fields} FROM {sobject} LIMIT 0"})
        return soql

    def _with_field_retry(self, sobject: str, fn):
        """A field deleted or hidden since the last describe makes the query fail with
        INVALID_FIELD: refresh describe once and try again."""
        try:
            return fn()
        except SalesforceApiError as err:
            if "INVALID_FIELD" not in err.body:
                raise
            log.warning("%s: field list out of date, refreshing describe", sobject)
            self.describe(sobject, refresh=True)
            return fn()


def _soql_id(value: str) -> str:
    if not value.isalnum() or len(value) not in (15, 18):
        raise ValueError(f"not a Salesforce Id: {value!r}")
    return value
