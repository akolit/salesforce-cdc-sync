# Targets (sinks)

The sync engine (Salesforce login, Pub/Sub streams, event decoding, gap and
overflow repair) is separate from the store it writes to. A **sink** is that
store. `target.type` in `config.yaml` chooses it:

```yaml
target:
  type: postgres
  dsn: ${DATABASE_URL}
  schema: salesforce
  options: {}        # sink-specific extras
```

| Type | Status |
| --- | --- |
| `postgres` | Built in. PostgreSQL 12 or newer (tested on 16) |

## What a sink must guarantee

The engine's "at-least-once delivery, idempotent apply" behaviour depends on two properties of the target:

1. **Transactions.** The rows of a batch, the topic checkpoint, queued repairs
   and dead letters commit together or not at all. Without this, a crash between
   "rows written" and "checkpoint saved" re-applies or skips events.
2. **Conditional upserts.** A write only lands if its `version_ts` is at least
   the stored one, so replays and out-of-order repairs never overwrite newer data.

Plus a **topic lock** (one active consumer per topic, others wait as hot
standbys). PostgreSQL uses advisory locks; other stores can use a lock table,
`GET_LOCK` (MySQL), `sp_getapplock` (SQL Server), etc.

Any SQL database with transactions fits: MySQL/MariaDB, SQL Server, Oracle,
Snowflake, SQLite (single process). Stores without transactions (Kafka, S3,
Elasticsearch, a webhook) are better fed **from** the PostgreSQL mirror, for
example with logical replication, Debezium, or a scheduled export, than written
directly.

## Writing a sink

Implement two classes from [`sfsync/sinks/base.py`](../sfsync/sinks/base.py),
whose docstrings are the contract:

```python
from sfsync.sinks.base import Sink, TopicLock

class MySQLTopicLock(TopicLock):
    def try_acquire(self) -> bool: ...
    def check(self) -> None: ...
    def close(self) -> None: ...

class MySQLSink(Sink):
    connection_errors = (pymysql.OperationalError,)

    @classmethod
    def open(cls, cfg, type_lookup): ...           # cfg.target.dsn, cfg.target.options, cfg.table_for(obj)
    @classmethod
    def open_lock(cls, cfg, key): ...
    closed / close / ping / transaction / init_base
    apply / apply_rest_records / mark_missing_deleted
    load_checkpoint / save_checkpoint
    enqueue_repair / next_repair / finish_repair / fail_repair
    dead_letter / log_event (optional)
    existing_ids / count_rows                      # optional: batch lookups of unseen rows
    object_state / set_object_state                # optional: load state per object
```

Useful pieces to reuse from `sfsync/sinks/postgres.py`: `convert()` (Avro/JSON
values to Python dates, decimals, booleans) and the Salesforce-type to column
type table `PG_TYPES`. `type_lookup(sobject, field)` returns the Salesforce field
type from `describe`, for choosing column types.

Register the class in one of two ways:

* **In this repository**: add it to `BUILTIN` in `sfsync/sinks/__init__.py`
  (import the driver lazily so PostgreSQL users do not need it), add the driver as
  an optional dependency in `pyproject.toml`, and add tests modelled on
  `tests/test_postgres.py`.
* **As your own package**: declare an entry point and `pip install` it next to
  this one:

  ```toml
  [project.entry-points."sfsync.sinks"]
  mysql = "my_package.mysql_sink:MySQLSink"
  ```

Then set `target.type: mysql`.
