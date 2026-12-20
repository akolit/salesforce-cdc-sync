"""Salesforce REST API: describe, query and queryAll, used for typing columns,
bootstrapping tables and repairing gaps."""
from __future__ import annotations

import codecs
import csv
import logging
import re
import time
from collections.abc import Callable, Iterator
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

# Every REST response reports the org's rolling 24-hour API usage, e.g.
# "Sforce-Limit-Info: api-usage=10018/100000".
_API_USAGE = re.compile(r"api-usage=(\d+)/(\d+)")
_USAGE_MAX_AGE = 300  # seconds before a "low" reading is refreshed from /limits

csv.field_size_limit(2**31 - 1)  # long and rich text fields exceed the 128 KB default


class SalesforceApiError(RuntimeError):
    def __init__(self, message: str, status: int, body: str):
        super().__init__(message)
        self.status, self.body = status, body


class BulkJobFailed(RuntimeError):
    """A Bulk API 2.0 query job ended as Failed or Aborted."""


class SalesforceRest:
    def __init__(self, session: Session, api_version: str):
        self.session = session
        self.api_version = api_version
        self._describe: dict[str, dict] = {}
        self.api_used: int | None = None  # calls used in the rolling 24 hours, from the last response
        self.api_max: int | None = None
        self._usage_at = 0.0
        self._sleep: Callable[[float], None] = time.sleep

    # ------------------------------------------------------------------
    def _request(self, method: str, path_or_url: str, headers: dict[str, str] | None = None,
                 **kw) -> requests.Response:
        for attempt in (1, 2):
            creds = self.session.get()
            url = path_or_url if path_or_url.startswith("http") else creds.instance_url.rstrip("/") + path_or_url
            resp = self.session.http.request(
                method, url, headers={"Authorization": f"Bearer {creds.access_token}", **(headers or {})},
                timeout=120, **kw
            )
            self._note_usage(resp)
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

    # ------------------------------------------------------------------ API allowance
    def _note_usage(self, resp) -> None:
        m = _API_USAGE.search((getattr(resp, "headers", None) or {}).get("Sforce-Limit-Info", "") or "")
        if m:
            self.api_used, self.api_max = int(m.group(1)), int(m.group(2))
            self._usage_at = time.monotonic()

    def api_low(self, reserve_percent: float) -> bool:
        """True when less than ``reserve_percent`` of the org's daily API requests
        is left. Unknown usage (no REST call made yet) counts as not low. A low
        reading older than five minutes is refreshed with one call to /limits,
        because the allowance is a rolling 24-hour window and recovers by itself."""
        if not reserve_percent or self.api_max is None:
            return False
        if self._is_low(reserve_percent) and time.monotonic() - self._usage_at > _USAGE_MAX_AGE:
            self._usage_at = time.monotonic()  # also throttles the refresh when it fails
            try:
                self._request("GET", f"{self._base()}/limits")
            except Exception as err:  # noqa: BLE001 - e.g. REQUEST_LIMIT_EXCEEDED: still low
                log.warning("could not refresh API usage: %s", err)
        return self._is_low(reserve_percent)

    def _is_low(self, reserve_percent: float) -> bool:
        return (self.api_max - self.api_used) < self.api_max * reserve_percent / 100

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
        soql = f"SELECT {fields} FROM {sobject}{_where_since(since)} ORDER BY SystemModstamp"
        if probe:  # validate the field list cheaply before the real query starts
            self._request("GET", f"{self._base()}/query", params={"q": f"SELECT {fields} FROM {sobject} LIMIT 0"})
        return soql

    def count_modified_since(self, sobject: str, since: datetime | None, include_deleted: bool = True) -> int:
        """How many rows a re-read would return. Deleted rows still in the recycle
        bin count too unless ``include_deleted`` is False. One API call."""
        soql = f"SELECT COUNT() FROM {sobject}{_where_since(since)}"
        resource = "queryAll" if include_deleted else "query"
        return int(self._request("GET", f"{self._base()}/{resource}", params={"q": soql}).json()["totalSize"])

    # ------------------------------------------------------------------ Bulk API 2.0 query
    # For reads too large for the REST query API: the query runs as a server-side
    # job and the result is downloaded as CSV in large pages, a handful of API
    # calls per million rows. The SOQL travels in the POST body, so wide objects
    # never hit the URL length limit.
    def bulk_create(self, sobject: str, since: datetime | None) -> str:
        """Start a query job for rows modified since ``since`` (all rows when None),
        deleted rows included. Returns the job Id."""
        fields = ", ".join(self.selectable_fields(sobject))
        soql = f"SELECT {fields} FROM {sobject}{_where_since(since)}"  # no ORDER BY: it disables PK chunking
        return self._request("POST", f"{self._base()}/jobs/query",
                             json={"operation": "queryAll", "query": soql}).json()["id"]

    def bulk_status(self, job_id: str) -> dict:
        return self._request("GET", f"{self._base()}/jobs/query/{job_id}").json()

    def bulk_wait(self, job_id: str, on_poll: Callable[[dict], None] | None = None) -> dict:
        """Poll until the job is complete. Raises BulkJobFailed if it failed or was aborted."""
        delay = 2.0
        while True:
            info = self.bulk_status(job_id)
            state = info.get("state")
            if state == "JobComplete":
                return info
            if state in ("Failed", "Aborted"):
                raise BulkJobFailed(f"bulk query job {job_id} {state}: {info.get('errorMessage') or 'no message'}")
            if on_poll:
                on_poll(info)
            self._sleep(delay)
            delay = min(delay * 1.5, 30.0)

    def bulk_results(self, sobject: str, job_id: str, locator: str | None = None, page_rows: int = 50_000,
                     chunk_rows: int = 5_000) -> Iterator[tuple[list[dict], str | None, bool]]:
        """Yield ``(records, next_locator, page_end)`` for a completed job.

        Each HTTP page (``page_rows`` rows) is streamed and handed over in chunks
        of ``chunk_rows`` so memory stays flat. ``page_end`` is True on the last
        chunk of a page; ``next_locator`` is then where the next page starts
        (None after the last page) and is the position to store for a resume.
        Values arrive as text (empty = null), except booleans, which are
        converted here."""
        booleans = {n for n, t in self.field_types(sobject).items() if t == "boolean"}
        while True:
            params: dict[str, str | int] = {"maxRecords": page_rows}
            if locator:
                params["locator"] = locator
            resp = self._request("GET", f"{self._base()}/jobs/query/{job_id}/results", params=params,
                                 headers={"Accept": "text/csv"}, stream=True)
            nxt = (getattr(resp, "headers", None) or {}).get("Sforce-Locator")
            nxt = None if nxt in (None, "", "null") else nxt
            chunk: list[dict] = []
            try:
                for record in _csv_records(resp, booleans):
                    chunk.append(record)
                    if len(chunk) >= chunk_rows:
                        yield chunk, None, False
                        chunk = []
            finally:
                close = getattr(resp, "close", None)
                if close:
                    close()
            yield chunk, nxt, True
            if nxt is None:
                return
            locator = nxt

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


def _where_since(since: datetime | None) -> str:
    if since is None:
        return ""
    return " WHERE SystemModstamp >= " + since.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _csv_records(resp, booleans: set[str]) -> Iterator[dict]:
    """Rows of a Bulk API CSV response as REST-like dicts, read as a stream."""
    reader = csv.reader(_text_lines(resp))
    header = next(reader, None)
    if not header:
        return
    for row in reader:
        if not row:
            continue
        record = {h: (v if v != "" else None) for h, v in zip(header, row, strict=False)}
        for name in booleans:
            if record.get(name) is not None:
                record[name] = record[name].lower() == "true"
        yield record


def _text_lines(resp) -> Iterator[str]:
    """Decode a streamed response into lines that keep their line ending, which
    is what the csv module needs to read quoted values spanning several lines."""
    decoder = codecs.getincrementaldecoder("utf-8")()
    pending = ""
    for data in resp.iter_content(chunk_size=65536):
        pending += decoder.decode(data)
        lines = pending.split("\n")
        pending = lines.pop()
        for line in lines:
            yield line + "\n"
    pending += decoder.decode(b"", final=True)
    if pending:
        yield pending


def _soql_id(value: str) -> str:
    if not value.isalnum() or len(value) not in (15, 18):
        raise ValueError(f"not a Salesforce Id: {value!r}")
    return value
