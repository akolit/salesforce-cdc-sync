"""Whole-object reads: the initial load (`bootstrap`) and re-reads of a time window.

Small reads use the REST query API. Reads above ``sync.bulk_threshold_rows`` use
the Bulk API 2.0: the query runs as a server-side job and the result comes back
as CSV in large pages, so tens of millions of rows cost a few hundred API calls
instead of tens of thousands, and the SOQL is never limited by URL length.

Every object has a load state in the target (see ``ObjectState``):

* no state: never loaded. Its table only holds rows that events touched.
* ``loading``: `bootstrap` is running, or was interrupted and resumes where it stopped.
* ``live``: every row has been loaded; the scheduled reconcile covers it.
"""
from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone

import requests

from .config import SyncConfig
from .rest import BulkJobFailed, SalesforceApiError, SalesforceRest
from .sinks import Sink
from .sinks.base import LIVE, LOADING, ObjectState

log = logging.getLogger(__name__)

# A mirror holding at least this share of the object's rows counts as loaded.
LOADED_RATIO = 0.98
# The re-read queued after a load starts this long before the load did, to cover
# transactions that were still open when it started.
CATCHUP_LOOKBACK_SECONDS = 900

Progress = Callable[[str], None]


def is_large(rest: SalesforceRest, sobject: str, since: datetime | None, sync: SyncConfig) -> bool:
    """Should this read go through the Bulk API? Costs one COUNT() call."""
    if sync.bulk_threshold_rows <= 0:
        return False
    try:
        n = rest.count_modified_since(sobject, since)
    except (SalesforceApiError, requests.RequestException) as err:
        # COUNT() over a very large table can time out, which is an answer in itself.
        log.warning("%s: could not count rows (%s); using the Bulk API", sobject, err)
        return True
    return n > sync.bulk_threshold_rows


def _bulk_job(rest: SalesforceRest, sobject: str, since: datetime | None,
              on_created: Callable[[str], None] | None = None, progress: Progress | None = None) -> str:
    """Create a query job and wait for it. A field removed or hidden since the
    last describe fails the job once: refresh describe and try again."""
    for attempt in (1, 2):
        job_id = rest.bulk_create(sobject, since)
        if on_created:
            on_created(job_id)
        try:
            rest.bulk_wait(job_id, (lambda info: progress(f"{sobject}: Salesforce is preparing the data "
                                                          f"({info.get('state')})")) if progress else None)
            return job_id
        except BulkJobFailed as err:
            if attempt == 2 or not any(m in str(err) for m in ("INVALID_FIELD", "No such column")):
                raise
            log.warning("%s: field list out of date, refreshing describe", sobject)
            rest.describe(sobject, refresh=True)
    raise AssertionError("unreachable")


def _bulk_pages(rest: SalesforceRest, sobject: str, since: datetime | None, sync: SyncConfig) -> Iterator[list[dict]]:
    job_id = _bulk_job(rest, sobject, since)
    for records, _, _ in rest.bulk_results(sobject, job_id, None, sync.bulk_page_rows):
        if records:
            yield records


def resync_object(rest: SalesforceRest, sink: Sink, sobject: str, since: datetime | None,
                  sync: SyncConfig | None = None) -> int:
    """Re-read rows modified since `since` (all rows when None), committing per page."""
    sync = sync or SyncConfig()
    pages = _bulk_pages(rest, sobject, since, sync) if is_large(rest, sobject, since, sync) \
        else rest.modified_since(sobject, since)
    total = 0
    for page in pages:
        with sink.transaction():
            total += sink.apply_rest_records(sobject, page)
    return total


def bootstrap_object(rest: SalesforceRest, sink: Sink, sobject: str, sync: SyncConfig, restart: bool = False,
                     force_rest: bool = False, progress: Progress | None = None) -> int:
    """Load every row of an object and mark it live. Returns rows read.

    Safe while the stream runs: loaded rows never overwrite newer events, and a
    re-read of everything modified since the load began is queued at the end.
    A Bulk API load that is interrupted resumes from the last stored page."""
    say = progress or (lambda _msg: None)
    state = sink.object_state(sobject)
    resume = (not restart and not force_rest and state is not None and state.state == LOADING
              and bool(state.job_id) and _job_usable(rest, state.job_id))
    if resume:
        started, job_id, locator, rows = state.started_at or datetime.now(timezone.utc), state.job_id, \
            state.locator, state.rows
        say(f"{sobject}: resuming the load at {rows:,} rows")
        rest.bulk_wait(job_id)
    else:
        started, job_id, locator, rows = datetime.now(timezone.utc), None, None, 0
        sink.set_object_state(sobject, ObjectState(LOADING, started_at=started))
        if force_rest or not is_large(rest, sobject, None, sync):
            for page in rest.modified_since(sobject, None):
                with sink.transaction():
                    sink.apply_rest_records(sobject, page)
                rows += len(page)
            _finish(sink, sobject, started, rows)
            return rows
        job_id = _bulk_job(
            rest, sobject, None, progress=progress,
            on_created=lambda j: sink.set_object_state(sobject, ObjectState(LOADING, job_id=j, started_at=started)))

    total = int(rest.bulk_status(job_id).get("numberRecordsProcessed") or 0)
    t0, rows0, last_say = time.monotonic(), rows, 0.0
    done_in_page = 0
    for records, next_locator, page_done in rest.bulk_results(sobject, job_id, locator, sync.bulk_page_rows):
        with sink.transaction():
            if records:
                sink.apply_rest_records(sobject, records)
            done_in_page += len(records)
            if page_done:  # the stored position only moves when a whole page is in
                rows += done_in_page
                done_in_page = 0
                locator = next_locator
                sink.set_object_state(sobject, ObjectState(LOADING, job_id, locator, rows, started))
        now = time.monotonic()
        if now - last_say >= 10:
            last_say = now
            say(_progress_line(sobject, rows + done_in_page, total, rows + done_in_page - rows0, now - t0))
    _finish(sink, sobject, started, rows)
    return rows


def _job_usable(rest: SalesforceRest, job_id: str) -> bool:
    try:
        return rest.bulk_status(job_id).get("state") in ("UploadComplete", "InProgress", "JobComplete")
    except SalesforceApiError as err:
        log.warning("stored Bulk API job %s is gone (%s); starting the load again", job_id, err)
        return False


def _finish(sink: Sink, sobject: str, started: datetime, rows: int) -> None:
    since = started - timedelta(seconds=CATCHUP_LOOKBACK_SECONDS)
    with sink.transaction():
        sink.enqueue_repair(sobject, since, "catch-up after initial load")
        sink.set_object_state(sobject, ObjectState(LIVE, rows=rows, started_at=started,
                                                   loaded_at=datetime.now(timezone.utc)))


def _progress_line(sobject: str, rows: int, total: int, done: int, seconds: float) -> str:
    rate = done / seconds if seconds > 0 else 0
    line = f"{sobject}: {rows:,}"
    if total:
        line += f" of {total:,} rows ({100 * rows / total:.0f}%)"
        if rate > 0 and total > rows:
            line += f", about {timedelta(seconds=int((total - rows) / rate))} left"
    else:
        line += " rows"
    return line + f", {rate:,.0f} rows/s"


def recognise_loaded(rest: SalesforceRest, sink: Sink, sobject: str, count_deleted: bool = True) -> bool | None:
    """For an object without a stored state: decide from row counts whether it was
    loaded (by an earlier version, or because it is small and events filled it)
    and store LIVE if so. A mirror that holds a fraction of the rows is a missing
    initial load, not drift for the reconcile to repair.

    Returns None when the rows could not be counted: that says nothing about the
    object, so callers must not drop work because of it. ``count_deleted`` is
    False for a mirror that does not keep deleted rows (``delete_mode: hard``)."""
    mirror = sink.count_rows(sobject)
    if mirror is None:
        return False
    try:
        in_salesforce = rest.count_modified_since(sobject, None, include_deleted=count_deleted)
    except sink.connection_errors:
        raise
    except Exception as err:  # noqa: BLE001 - timeout, API limit, failed login, ...
        log.warning("%s: could not count rows in Salesforce (%s), so it is not known whether the object was loaded. "
                    "If it was, `sfsync bootstrap --object %s --mark-loaded` records that", sobject, err, sobject)
        return None
    if mirror >= in_salesforce * LOADED_RATIO:
        sink.set_object_state(sobject, ObjectState(LIVE, rows=mirror, loaded_at=datetime.now(timezone.utc)))
        log.info("%s: mirror holds %d of %d rows; marked as loaded", sobject, mirror, in_salesforce)
        return True
    log.warning("%s has not been loaded: the mirror holds %d of %d rows. Re-reads are skipped until "
                "`sfsync bootstrap --object %s` has run", sobject, mirror, in_salesforce, sobject)
    return False
