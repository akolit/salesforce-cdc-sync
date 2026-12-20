# Changelog

Newest first. No version has been tagged yet: every entry below is on `main`.

## Batched lookups, Bulk API initial load, load state ([#3](https://github.com/akolit/salesforce-cdc-sync/pull/3))

Added:

* `sfsync bootstrap` loads objects above `sync.bulk_threshold_rows` through the
  Bulk API 2.0, shows its progress, and resumes an interrupted load when it is
  run again. New options: `--restart`, `--rest`, `--mark-loaded`.
* A bootstrap ends by queueing a re-read of the changes made while it ran.
* Load state per object in the new service table `sf_object_state`, with a
  query for it in `deploy/monitoring.sql`.
* API allowance guard: below `sync.api_reserve_percent` of the org's daily API
  requests, lookups of unseen rows stop and queued re-reads wait.
* New settings: `sync.bulk_threshold_rows`, `sync.bulk_page_rows`,
  `sync.api_reserve_percent`.
* Optional sink methods `existing_ids`, `count_rows`, `object_state` and
  `set_object_state`. The defaults keep existing third-party sinks working.

Changed:

* Records the mirror has not seen are read in one REST call per object and
  batch, before the transaction opens, instead of one call per event.
* Re-read pages of 50 rows or more are written with `COPY` and one merge
  statement. Reconcile and repair windows above the threshold use the Bulk API.
* **The scheduled reconcile and queued re-reads skip objects that were never
  loaded.** See [Upgrading](README.md#upgrading).

## Reconcile schedule survives restarts ([#2](https://github.com/akolit/salesforce-cdc-sync/pull/2))

* The time of the last scheduled reconcile is stored in the new service table
  `sf_sync_state`, so restarts and a sleeping host no longer postpone it. The
  log says when the next one is due.
* New required sink methods `get_state` and `set_state`.

## Review fixes ([#1](https://github.com/akolit/salesforce-cdc-sync/pull/1))

* Wildcard record Ids (`001*`) queue a full re-read of the object.
* `delete_mode: hard` no longer brings recycle-bin rows back during re-reads.
* A re-read requested while one for the same object runs is no longer lost
  (`generation` column in `sf_repair_queue`).
* A changed person name (Contact, Lead, User) re-reads the record, so the
  formatted `name` column stays current.

## Initial release

* Salesforce CDC and platform events to PostgreSQL through the Pub/Sub API.
