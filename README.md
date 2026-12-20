# salesforce-cdc-sync

[![CI](https://github.com/akolit/salesforce-cdc-sync/actions/workflows/ci.yml/badge.svg)](https://github.com/akolit/salesforce-cdc-sync/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Keep a copy of your Salesforce records in your own database, updated within
seconds of each change.

`sfsync` subscribes to Salesforce **Change Data Capture** (or your own platform
events) through the **Pub/Sub API** (gRPC) and writes every create, update,
delete and undelete into one table per object. PostgreSQL is the built-in
target; the target is a plug-in, so other databases can be added
([docs/sinks.md](docs/sinks.md)).

* **Near real time**: changes usually land within a few seconds.
* **At-least-once delivery, idempotent apply**: each batch of rows and its
  replay position commit in one transaction, and rows only move forward in
  time, so an event that is delivered twice (after a restart, a failover or a
  replay) never loses or corrupts data.
* **Self-healing**: gap events, overflow events, diff-encoded text fields and
  outages longer than the 72-hour retention are repaired automatically through
  the REST API, plus a nightly reconcile of every loaded object as a safety net.
* **Large initial loads**: big objects are loaded through the Bulk API 2.0, and
  an interrupted load resumes where it stopped.
* **Zero schema work**: tables and columns are created from Salesforce
  `describe`; new fields become new columns.
* **Small**: one Python process, no Kafka, no middleware. Runs in Docker, on a
  VM with systemd, or on a laptop.

> Not affiliated with or endorsed by Salesforce. "Salesforce" is a trademark of
> Salesforce, Inc.

## Contents

* [How it works](#how-it-works)
* [What you need](#what-you-need)
* [Salesforce setup](#salesforce-setup) (full guide: [docs/salesforce-setup.md](docs/salesforce-setup.md))
* [Install](#install)
* [Configure](#configure)
* [Commands](#commands)
* [Going live](#going-live)
* [Upgrading](#upgrading)
* [Tables](#tables)
* [Limits it consumes](#limits-it-consumes)
* [Gap and overflow handling](#gap-and-overflow-handling)
* [Monitoring](#monitoring)
* [Known limitations](#known-limitations)
* [Contributing](#contributing)

## How it works

```
 Salesforce                                sfsync                                  Your database
 ──────────                                ──────                                  ─────────────
 record change ─► Change Data Capture ──►  Pub/Sub API stream per topic  ──────►  one table per object
                  (events kept 72 h)       decode Avro, map to row changes        + checkpoint, same transaction
 REST and Bulk API ◄─────────────────────  re-reads for gaps, overflows, bootstrap
```

1. Salesforce publishes a change event for every change to the objects you
   select for CDC.
2. `sfsync run` keeps one gRPC stream open per topic and receives events as
   they happen (up to 100 per batch).
3. Each event is decoded and turned into an upsert or delete. Updates carry only
   the changed fields, so only those columns are written.
4. The batch and the stream position (replay Id) commit together. After a
   restart the stream resumes from the last committed position.
5. When an event cannot carry the data (gap or overflow events, more than 72
   hours of downtime), the record or object is re-read through the REST API, or
   the Bulk API when there are many rows.

Details: [docs/how-it-works.md](docs/how-it-works.md).

## What you need

| | |
| --- | --- |
| **Salesforce** | Enterprise, Performance, Unlimited or Developer edition (API access). Change Data Capture is included; see [limits](#limits-it-consumes) for volumes |
| **A Salesforce admin** | For a one-time setup: integration user, External Client App, CDC object selection |
| **Python 3.11+** | Or Docker |
| **A target database** | PostgreSQL 12+ (tested on 16). The user needs `CREATE` on the database (to create the schema) or on an existing schema, and `TEMP` on the database (granted to everyone by default) |
| **Network** | Outbound HTTPS to your My Domain (`*.my.salesforce.com`) and outbound TCP **7443** to `api.pubsub.salesforce.com`. Nothing inbound |

## Salesforce setup

A short version of [docs/salesforce-setup.md](docs/salesforce-setup.md), which
has the click paths and the reasons:

1. **Integration user**: create a dedicated user (the *Salesforce Integration*
   license with the *Minimum Access - API Only Integrations* profile is enough
   for most objects).
2. **Permissions** (permission set on that user):
   * **API Enabled**.
   * **Read** and **View All Records** on every object you sync. CDC ignores
     sharing, but only delivers events for objects the user can *view all*.
   * **Field-level read access** on every field you want. Fields the user cannot
     read are silently missing from events and REST reads; `sfsync check` lists
     them.
   * **View All Users** if you sync `User`; **View All Data** for objects with no
     View All option (Task, Event).
3. **External Client App** (Setup → External Client App Manager → New): enable
   OAuth with the `api` scope, tick **Enable Client Credentials Flow**, then on
   the **Policies** tab set **Run As** to the integration user. Copy the
   consumer key and secret.
4. **Session settings**: "Lock sessions to the IP address from which they
   originated" must be off.
5. **Enable CDC** on the objects you need:
   * *Default channel*: Setup → Integrations → **Change Data Capture** → add the
     objects to *Selected Entities*. Topics are `/data/AccountChangeEvent`,
     `/data/Invoice__ChangeEvent` (custom objects), one per object.
   * *Custom channel*: one topic such as `/data/Mirror__chn` carrying several
     objects. Created with the Metadata or Tooling API (no Setup UI); see the guide.
6. **Find your topics**: `sfsync discover` lists every CDC topic and custom
   platform event the integration user can see, ready for `config.yaml`. In the
   Developer Console (Tooling API) you can also run
   `SELECT DeveloperName, EventChannel, SelectedEntity FROM PlatformEventChannelMember`.

## Install

**With pip** (Python 3.11+):

```bash
git clone https://github.com/akolit/salesforce-cdc-sync.git
cd salesforce-cdc-sync
python -m venv .venv && . .venv/bin/activate
pip install .
sfsync --help
```

**With Docker**:

```bash
docker build -t sfsync .
docker run --rm --env-file .env -v "$PWD/config.yaml:/config/config.yaml:ro" sfsync check
```

`deploy/docker-compose.yml` starts PostgreSQL and the sync together for a local
trial; `deploy/sfsync.service` is a systemd unit for a VM.

## Configure

```bash
cp config.example.yaml config.yaml
cp .env.example .env          # then fill in the secrets
```

Secrets stay in the environment; `config.yaml` refers to them as `${VAR}` or
`${VAR:-default}`:

```bash
export SF_LOGIN_URL=https://your-domain.my.salesforce.com   # sandbox: https://your-domain--uat.sandbox.my.salesforce.com
export SF_CLIENT_ID=...          # External Client App consumer key
export SF_CLIENT_SECRET=...      # consumer secret
export DATABASE_URL=postgresql://sfsync:password@db-host:5432/mirror
```

The main sections of `config.yaml` ([full example](config.example.yaml)):

```yaml
salesforce:
  login_url: ${SF_LOGIN_URL}
  auth: client_credentials          # or jwt
  client_id: ${SF_CLIENT_ID}
  client_secret: ${SF_CLIENT_SECRET}
  api_version: "62.0"

target:
  type: postgres                    # the sink; see docs/sinks.md
  dsn: ${DATABASE_URL}
  schema: salesforce

sync:
  delete_mode: soft                 # soft: keep deleted rows flagged | hard: delete them
  reconcile_interval_hours: 24      # nightly safety net (0 = off)

topics:
  - name: /data/AccountChangeEvent  # standard channel: one object per topic
    type: cdc
  - name: /data/Mirror__chn         # custom channel: list its objects
    type: cdc
    objects: [Contact, Opportunity, Invoice__c]
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `salesforce.auth` | `client_credentials` | `jwt` uses `username` + `private_key_file` instead of a secret |
| `salesforce.jwt_audience` | login or test URL | JWT only: the token audience. Defaults to `https://test.salesforce.com` when `login_url` is a sandbox, otherwise `https://login.salesforce.com` |
| `salesforce.api_version` | `62.0` | REST API version for describe/query |
| `target.type` | `postgres` | Which sink writes the data |
| `target.schema` | `salesforce` | Schema for mirror and service tables |
| `sync.batch_size` | `100` | Events per request (Pub/Sub API max 100) |
| `sync.delete_mode` | `soft` | `soft` sets `_sf_deleted = true`; `hard` deletes the row |
| `sync.keep_event_log` | `false` | Also store every raw event in `sf_event_log` (contains record data) |
| `sync.reconcile_interval_hours` / `reconcile_window_hours` | `24` / `26` | Built-in scheduled re-read of recently modified rows |
| `sync.overflow_lookback_seconds` | `300` | Safety margin for overflow and catch-up re-reads |
| `sync.poison_after_failures` / `poison_after_seconds` | `5` / `600` | When a failing batch is split and bad events dead-lettered |
| `sync.bulk_threshold_rows` | `50000` | Reads of more rows than this use the Bulk API 2.0 (`0` = always REST) |
| `sync.bulk_page_rows` | `50000` | Rows per Bulk API result download |
| `sync.api_reserve_percent` | `10` | Stop REST lookups of unseen rows, and hold back re-reads, when less than this share of the daily API requests is left (`0` = off) |
| `sync.stall_timeout_seconds` | `900` | Reconnect if the server sends nothing at all for this long |
| `sync.tables` | `{}` | Table name overrides, e.g. `{Account: accounts}` |
| `topics[].objects` | derived | Objects on a custom channel (required for custom channels) |

Platform event topics (`type: platform_event`) take a field mapping; see the
commented example in [config.example.yaml](config.example.yaml).

## Commands

All commands take `--config path/to/config.yaml` (default `config.yaml`) and
`--log-level`.

| Command | What it does |
| --- | --- |
| `sfsync discover` | Lists the org's CDC topics and custom platform events with their fields, so you know what to put in `config.yaml` |
| `sfsync check` | Logs in, checks each topic can be subscribed, downloads its schema, lists object fields missing from the events (usually field access), checks the target |
| `sfsync init-db` | Creates the schema and service tables (`run` and `bootstrap` also do this) |
| `sfsync run` | Streams all topics until stopped (SIGTERM/Ctrl-C). Takes a lock per topic, so a second copy waits as a hot standby |
| `sfsync bootstrap --object Account` / `--all` | Loads every existing row (deleted ones too) and marks the object as loaded. Objects above `sync.bulk_threshold_rows` go through the Bulk API 2.0; an interrupted Bulk API load resumes where it stopped when you run the command again (objects already loaded are loaded again, so name the remaining ones with `--object`). `--restart` starts over, `--rest` forces the REST query API, `--mark-loaded` only records that a table already holds every row |
| `sfsync reconcile --since 26h` | Re-reads rows modified in the window (`30m`, `26h`, `3d` or an ISO timestamp) and fixes any drift |

## Going live

```bash
sfsync discover                # 1. find the topics, edit config.yaml
sfsync check                   # 2. login, topics, field access, database
sfsync run &                   # 3. start streaming FIRST...
sfsync bootstrap --all         # 4. ...then load existing rows
```

Starting the stream before the bootstrap means no change can slip between the
two; the version guard makes the overlap harmless, and the bootstrap ends by
queueing a re-read of everything modified since it began.

**Load each object before you rely on its table.** Until an object has been
loaded, its table only holds the rows that events touched, and the scheduled
reconcile and other queued re-reads skip it: the difference to Salesforce is the whole
table, which is the bootstrap's job (the log says so, with the row counts).
`sf_object_state` shows which objects are loaded. A table that already holds
every row (loaded by an earlier version, or a small object the events filled)
is recognised by comparing row counts and marked as loaded by itself.

Run **one active copy per topic** (extra copies just wait on the lock). Use Docker's `restart: always` or
systemd `Restart=always`: the process exits non-zero when something it cannot
recover from happens.

Sandbox and production need separate configs and separate target schemas or
databases: replay Ids are only valid in the org that issued them.

## Upgrading

Install the new version and restart `sfsync run`: new service tables are created
at startup, and the stream resumes from its checkpoint. What changed is in
[CHANGELOG.md](CHANGELOG.md).

Coming from a version without `sf_object_state`: an object is marked as loaded
by itself if its table holds at least 98% of the rows in Salesforce. **The
nightly reconcile and other queued re-reads stop for every other object** until you
run `sfsync bootstrap --object <name>`; its stream keeps running. Look for "has
not been loaded" in the log. If the table is complete but was not recognised,
record it with `sfsync bootstrap --object <name> --mark-loaded`. When the rows
cannot be counted ("could not count rows" in the log), re-reads wait instead of
being skipped. The check runs when a re-read of the object is due,
so objects can be missing from `sf_object_state` until the first scheduled
reconcile after the upgrade.

## Tables

Each object gets `<schema>.<object name lower-cased>` (`salesforce.account`,
`salesforce.invoice__c`):

| Column | Meaning |
| --- | --- |
| `id` | Salesforce record Id (18 characters), primary key |
| one column per field | Lower-cased API name: `name`, `billingcity`, `my_field__c`. Types from `describe` (numbers → `numeric`, dates → `date`/`timestamptz`, checkboxes → `boolean`, everything else → `text`) |
| `_sf_deleted` | `true` once deleted in Salesforce (`delete_mode: soft`) |
| `_sf_version_ts` | Commit time of the last change applied |
| `_sf_replay_id` | Replay Id of the event that wrote the row (null when written from REST) |
| `_sf_synced_at` | When sfsync last wrote the row |

Service tables in the same schema:

| Table | Purpose |
| --- | --- |
| `sf_sync_checkpoint` | One row per topic: replay Id, time of the last event, event count, last update |
| `sf_repair_queue` | Pending whole-object re-reads (overflow, expired position, dead letters, scheduled reconcile, catch-up after a load, lookups skipped on a low API allowance) |
| `sf_dead_letter` | Events that kept failing. Should stay empty: alert on any row |
| `sf_object_state` | One row per loaded object: `loading` or `live`, rows loaded, and where an interrupted load resumes. No row means the object was never loaded |
| `sf_sync_state` | Small service state, e.g. `last_scheduled_reconcile` |
| `sf_event_log` | Raw events, only with `keep_event_log: true` |

## Limits it consumes

sfsync uses two separate Salesforce allocations:

**1. Event delivery allocation (the one to watch).** Every event delivered to a
subscriber over the Pub/Sub API counts, per subscriber: two copies of sfsync
consuming the same topic (not a standby, which receives nothing) count twice.
Default rolling 24-hour allocation for CDC:

| Edition | Events delivered per 24 h |
| --- | --- |
| Developer | 10,000 |
| Enterprise | 25,000 |
| Performance / Unlimited | 50,000 |
| With the CDC add-on license | +100,000 per day (≈3 million per month), and no limit on selected objects |

Without the add-on you can also select at most **5 objects** for CDC. A mass
update of 100,000 records is 100,000 events, so for busy orgs the add-on (or the
Platform Events add-on, which some orgs already have) is usually needed. Check
usage with the REST `limits` resource (`DailyDeliveredPlatformEvents`). See
[Change Data Capture Allocations](https://developer.salesforce.com/docs/platform/change-data-capture/guide/cdc-allocations.html).

**2. Daily API requests (usually small).** The REST API is used for logins,
`describe`, re-reads of gap/diff records and of records the mirror has not seen
yet (one call per object and batch, up to 2,000 Ids), overflow and catch-up
re-reads and the nightly reconcile (one call per page of up to 2,000 rows).
Reads of more than `sync.bulk_threshold_rows` rows, including `bootstrap`, use
the Bulk API 2.0 instead: about one call per 50,000 rows, so a 10-million-row
object is a few hundred calls. With every object loaded, steady-state streaming
uses only a handful of REST calls per hour. An object that is streamed without
a bootstrap costs up to one call per event batch, because updates keep arriving
for rows the mirror has not seen.

sfsync reads the org's usage from the `Sforce-Limit-Info` header of every REST
response. When less than `sync.api_reserve_percent` (default 10) of the daily
requests is left, it stops looking up unseen rows and holds back queued
re-reads. The skipped rows are re-read once the allowance has recovered, if the
object is loaded; otherwise `bootstrap` brings them in. Commands you start
yourself (`bootstrap`, `reconcile`) and re-reads of gap and diff records are not
held back. Rows already in the mirror keep following the stream throughout.

Other limits worth knowing:

* **Retention**: events are kept 72 hours. Longer outages are caught up by
  re-reading changed rows (automatic).
* **Pub/Sub API**: at most 100 events per fetch request; streams are closed by
  Salesforce after a period without a pending request (sfsync always keeps one
  pending) and send a keepalive every ~270 s.
* **Field access changes** take up to 10 minutes to affect a running stream.

## Gap and overflow handling

| Event | Cause | What sfsync does |
| --- | --- | --- |
| `GAP_CREATE` / `GAP_UPDATE` / `GAP_DELETE` / `GAP_UNDELETE` | Salesforce could not capture the field values (e.g. internal or direct database changes) | Re-reads those records through REST in the same batch; records that no longer exist are marked deleted |
| `GAP_OVERFLOW` | A single transaction changed more than 100,000 records | Queues a background re-read of the object's rows modified since the event (minus `overflow_lookback_seconds`) |
| Wildcard record Id (e.g. `001*`) | Every record of the object changed, e.g. after a field type change | Queues a full re-read of the object (those records usually keep their `SystemModstamp`) |
| Field in `diffFields` | Large text fields sent as a diff | Re-reads the record |
| Replay Id rejected | Down more than 72 hours, or sandbox refreshed | Re-subscribes from the latest event and re-reads every object of the topic since the last checkpoint |

Re-reads are queued in `sf_repair_queue` in the same transaction as the
checkpoint, so a crash never loses one; failures back off up to an hour. A
re-read waits while the object is being loaded, the API allowance is low or the
rows of an unmarked object cannot be counted, and
is dropped if the object was never loaded: run `sfsync bootstrap` for it.
Details and the full failure table: [docs/how-it-works.md](docs/how-it-works.md).

## Monitoring

[`deploy/monitoring.sql`](deploy/monitoring.sql) has ready queries. The key
alerts:

* `now() - updated_at` in `sf_sync_checkpoint` above 15 minutes: the stream is
  stuck (keepalives refresh it every ~270 s even when idle).
* Any row in `sf_dead_letter`.
* Rows in `sf_repair_queue` with `attempts > 3`. Waiting for a running load,
  the API allowance or a row count also counts as an attempt; `last_error` says which.
* Objects of your topics that are missing from `sf_object_state` (never loaded),
  or `loading` for longer than the load should take (interrupted).
* Event delivery usage near the allocation (Salesforce side).

## Known limitations

* **Formula and roll-up summary fields are not in change events.** They are
  filled by `bootstrap` and the nightly reconcile only, so they can be up to a
  day stale. Compute them in a view if you need them live.
* **Some system-maintained fields change without a change event.** For example,
  logging an activity (Task/Event) updates `LastActivityDate` and `SystemModstamp`
  on the related Account and Contact, but no event is published for them (seen
  in practice). The nightly reconcile picks these up, so they can be up to a day stale.
* **Fields the integration user cannot read are silently missing.** Run
  `sfsync check` after any permission change.
* **An object that was never loaded is not reconciled.** Its table holds only
  rows that events touched until `sfsync bootstrap` has run for it.
* **Row counts decide whether an unmarked object counts as loaded.** With
  `delete_mode: soft`, rows long purged from Salesforce still count in the
  mirror, so a never-loaded object with many deletes can be taken for loaded. Run
  `sfsync bootstrap` for every object to be sure.
* **The Bulk API load reads one result page at a time.** A very large object
  takes hours; it can be interrupted and resumed, and Salesforce keeps the
  result of a query job for a limited time (start again with `--restart` if the
  stored job is gone; sfsync does this by itself when the job no longer exists).
* **No column type migrations.** If a field's type changes in Salesforce, the
  affected events go to `sf_dead_letter` until the column is altered by hand.
  Deleted fields keep their column.
* **Blob fields** (`base64`, e.g. attachment bodies) are not synced; compound
  fields (addresses, geolocations) are stored as their component columns.
* **One process, one stream per topic.** Each topic is applied sequentially;
  spread very busy objects across separate topics if one stream cannot keep up.
* **Records purged from the recycle bin during an outage longer than 72 hours**
  are not detected: the catch-up re-read only finds rows that still exist.
* **PostgreSQL is the only built-in target.** Others can be added as sinks
  ([docs/sinks.md](docs/sinks.md)).

## Contributing

Issues and pull requests are welcome; see [CONTRIBUTING.md](CONTRIBUTING.md).
Tests run without a Salesforce org (a fake Pub/Sub server is included):

```bash
pip install -e '.[dev]'
pytest                                                          # unit tests
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/test pytest   # + PostgreSQL and end-to-end
```

## License

[MIT](LICENSE). `proto/pubsub_api.proto` is from
[developerforce/pub-sub-api](https://github.com/developerforce/pub-sub-api) (CC0-1.0).
