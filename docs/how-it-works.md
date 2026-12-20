# How it works

```
Salesforce                                   sfsync                                  Target (PostgreSQL)
──────────                                   ──────                                  ───────────────────
record change ──► Change Data Capture        one gRPC stream per topic                mirror table per object
                  event bus (72 h)  ──────►  Pub/Sub API Subscribe  ──decode Avro──►  + checkpoint per topic
                                             (flow control, 100/request)              (same transaction)
REST API (describe, query, retrieve) ◄────── gap / overflow / bootstrap re-reads
Bulk API 2.0 (large reads)
```

1. **Login** with the OAuth client credentials (or JWT) flow. The Pub/Sub API
   needs the access token, the instance URL and the org Id on every call; tokens
   are refreshed when rejected.
2. **Subscribe** to each configured topic over gRPC (`api.pubsub.salesforce.com:7443`),
   resuming after the stored replay Id, or from the latest event on first start.
   The client keeps one request for up to 100 events outstanding, so Salesforce
   pushes events as soon as they happen.
3. **Decode** each event with its Avro schema (fetched once per schema Id and cached).
4. **Turn events into row changes** (table below) and apply them, together with
   the new replay Id, in **one database transaction**.
5. A **background repairer** handles whole-object re-reads (overflow events,
   expired replay positions, dead-lettered events and the nightly reconcile) on
   its own connection, so a long re-read never blocks the stream.

## Events to rows

| Event | Action |
| --- | --- |
| CDC `CREATE`, `UNDELETE` | Upsert all non-null fields |
| CDC `UPDATE` | Update only the fields in `changedFields` (nulls come from `nulledFields`). Compound fields are flattened (`BillingAddress.City` → `billingcity`). If the row was never seen, the full record is read through REST |
| CDC `DELETE` | Mark deleted (`_sf_deleted = true`), or delete the row with `delete_mode: hard` |
| Merged events (several record Ids) | Applied to each record |
| Field listed in `diffFields` (large text sent as a diff) | The record is re-read through REST |
| Person name changed (Contact, Lead, User, ...) | Events carry the parts (`FirstName`, `LastName`, ...) but not the formatted `Name`, so the record is also re-read through REST |
| Platform event | Mapping from `config.yaml`: record Id field, operation field, then values from a field map, a JSON field, or a REST re-read |

## Ordering and idempotency

Delivery is **at least once**: after a crash, a failover or a lost lock, a batch
can be received again (in a rare window a standby can even take over just
before the old copy's last commit). Applying is **idempotent**, so this is safe.

Every row stores `_sf_version_ts`, the commit time of the change that wrote it.
A write only lands if it is at least as new as the row. That makes it safe to:

* replay a batch after a crash (the checkpoint did not move, so the batch comes again),
* run `bootstrap` while streaming (older REST rows never overwrite newer events),
* re-read records at any time (`reconcile`).

## Gap and overflow events

Salesforce sometimes cannot generate a normal change event and sends a
placeholder instead:

| Header `changeType` | Meaning | What sfsync does |
| --- | --- | --- |
| `GAP_CREATE`, `GAP_UPDATE`, `GAP_DELETE`, `GAP_UNDELETE` | The change happened but its field values could not be captured (e.g. a change made directly in the database by Salesforce, or an internal error) | Re-reads the listed records through REST (batched, before the transaction opens). Records that no longer exist are marked deleted |
| `GAP_OVERFLOW` | More than 100,000 changes in one transaction (e.g. a mass update); no per-record events follow | Queues a background re-read of every row of that object modified since the event's commit time minus `overflow_lookback_seconds` |
| Wildcard record Id (`001*`) | Every record of the object changed (e.g. a custom field's type changed) | Queues a full re-read of the object, since those records usually keep their `SystemModstamp` |

Queued re-reads live in `sf_repair_queue`, written in the same transaction as
the checkpoint, so a restart never loses one. Several requests for the same
object merge into the earliest start time; a request that arrives while a
re-read of that object is running keeps the job queued, so it runs again.
Failures (e.g. API limit reached) back off exponentially up to one hour.
Re-reads only run for loaded objects; see [load state](#initial-load-and-load-state).

## Failure handling

| Failure | Behaviour |
| --- | --- |
| Service stopped < 72 h | Resumes after the stored replay Id; nothing is lost |
| Stopped > 72 h, or sandbox refreshed | Salesforce rejects the replay Id. sfsync re-subscribes from the latest event and queues a re-read of every object of the topic since the last checkpoint |
| A batch keeps failing (bad data, type drift) | Retried with backoff. After `poison_after_failures` attempts over `poison_after_seconds`, the batch is applied event by event; events that still fail go to `sf_dead_letter` and their object is queued for a re-read |
| Target database restart or failover | Reconnects, takes the topic lock again, resumes from the checkpoint |
| Lock connection lost | Stops writing at once and returns to standby, so two copies never write together |
| Server silent for `stall_timeout_seconds` | Reconnects (Salesforce normally sends a keepalive every 270 s) |
| Token expired | Logs in again and reconnects |
| Field deleted or access removed in Salesforce | Refreshes `describe` and retries the read without it |
| Initial load interrupted | The object stays `loading` and its re-reads wait. Run `sfsync bootstrap` for it again: a Bulk API load resumes after the last complete page, a REST load starts over |
| Daily API allowance nearly used up | Lookups of unseen rows stop and queued re-reads wait with backoff; rows in the mirror keep following the stream. Usage is checked again at most every five minutes |
| A subscriber thread dies | The process exits with code 1 so Docker/systemd restarts it |

## Initial load and load state

`sfsync bootstrap` loads every row of an object. It first counts the rows: up to
`bulk_threshold_rows` it pages through the REST query API, above that it starts
a Bulk API 2.0 query job and downloads the result as CSV, 50,000 rows per call.
Each chunk is copied into a temporary table and merged with one statement under
the usual version guard, and the position in the result is stored with it, so
an interrupted load resumes from the last complete page. The page size is
`bulk_page_rows`.

Each object has a state in `sf_object_state`:

| State | Meaning | Re-reads (reconcile, overflow, catch-up) |
| --- | --- | --- |
| no row | Never loaded: the table holds only rows that events touched | Skipped, with a warning that names the row counts |
| `loading` | A bootstrap is running or was interrupted | Wait until it is done |
| `live` | Every row was loaded | Run |

A bootstrap ends by queueing a re-read of everything modified since shortly
before it began, which picks up changes made while it ran. An object without a
state whose table already holds at least 98% of the rows in Salesforce is
marked `live` automatically (checked with one `COUNT()` call when a re-read is
due; "not loaded" is remembered for six hours, except by the scheduled
reconcile). Rows in the recycle bin are left out of the count with
`delete_mode: hard`. If the count fails, re-reads wait and try again.

## Rows the mirror has not seen

An `UPDATE` event carries only the changed fields. When it refers to a record
that has no row yet, sfsync reads the whole record through REST so the row is
complete. Before a batch is applied it asks the database which of the batch's
record Ids are missing and reads them all in one call per object, outside the
transaction. When the daily API allowance is nearly used up
(`api_reserve_percent`), these lookups stop: updates to rows that exist are
still applied, no half-filled rows are created, and a re-read of the object is
queued for when the allowance has recovered. For an object that was never loaded
that re-read is dropped; its `bootstrap` reads those rows.

## The nightly reconcile

CDC is reliable, but not everything changes through it (formula fields, some
system updates, field access granted later). Every `reconcile_interval_hours`
(default 24) the repairer re-reads rows whose `SystemModstamp` falls in the last
`reconcile_window_hours` (default 26) and applies them through the same version
guard. `sfsync reconcile --since 3d` does the same on demand, for the
objects you name (all configured ones without `--object`). The scheduled run only covers loaded objects (see above), and a window with more than
`bulk_threshold_rows` rows is read through the Bulk API.

The time of the last scheduled run is stored in `sf_sync_state`, so restarts
and a host going to sleep do not reset the schedule. On the very first start
the clock starts then (the initial load is `bootstrap`'s job), and the log says
when the next run is due ("next scheduled reconcile at ..."). It only finds
rows whose `SystemModstamp` falls in the window: it repairs changes the stream
missed, not edits made directly in the mirror to older rows.

## Schema evolution

* A new object gets a new table on its first event or read.
* A new field gets a new column (`ALTER TABLE ... ADD COLUMN`) with a type from
  `describe`.
* Deleted fields keep their column (no data is dropped).
* A field whose type changes in Salesforce is not migrated: the event fails,
  ends up in `sf_dead_letter`, and the column needs a manual `ALTER`.
