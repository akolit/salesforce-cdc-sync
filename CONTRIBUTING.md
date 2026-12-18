# Contributing

Thanks for helping. Bug reports, docs fixes and new sinks are all welcome.

## Development setup

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest                      # unit tests (no database needed)

# Database and end-to-end tests need a disposable PostgreSQL:
docker run -d --name sfsync-test -e POSTGRES_PASSWORD=postgres -p 5433:5432 postgres:16
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5433/postgres pytest
ruff check .
```

The end-to-end tests run a fake Pub/Sub API gRPC server and an in-memory REST API
(`tests/fakes.py`), so no Salesforce org is needed.

## Pull requests

* One topic per PR, with a test that fails without the change.
* `pytest` and `ruff check .` must pass (CI runs both on Python 3.11 to 3.13).
* Update `README.md` or `docs/` when behaviour or configuration changes.
* **Never include data from a real org**: no org Ids, record Ids, My Domain URLs,
  usernames, consumer keys or secrets, in code, tests, issues or logs you paste.

## Adding a sink

Read [docs/sinks.md](docs/sinks.md). In short: implement `sfsync.sinks.base.Sink`
and `TopicLock`, add tests modelled on `tests/test_postgres.py`, and register the
class in `sfsync/sinks/__init__.py` (or ship it as a separate package through the
`sfsync.sinks` entry point).

## Regenerating the gRPC stubs

Only needed after upgrading `grpcio`/`protobuf` or the proto file:
`scripts/gen_proto.sh`. `proto/pubsub_api.proto` comes from
[developerforce/pub-sub-api](https://github.com/developerforce/pub-sub-api) (CC0-1.0).

## Reporting security issues

Please do not open a public issue for a vulnerability. Use GitHub's
"Report a vulnerability" (Security tab) instead.
