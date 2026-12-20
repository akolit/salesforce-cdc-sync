"""Command line: sfsync <command> --config config.yaml

  init-db     create the target schema and service tables
  discover    show which change events this org publishes (CDC and platform events)
  check       verify login, topic access, event schemas and the database
  run         stream events into the target until stopped
  bootstrap   load every row of one or more objects (initial load / rebuild);
              large objects go through the Bulk API and an interrupted load resumes
  reconcile   re-read rows modified recently and fix any drift
"""
from __future__ import annotations

import argparse
import logging
import re
import signal
import sys
import threading
from datetime import datetime, timedelta, timezone

from . import config as config_mod
from .auth import Session
from .loader import bootstrap_object, resync_object
from .processor import TypeCache, open_sink
from .rest import SKIP_TYPES, SalesforceRest

log = logging.getLogger("sfsync")


def _parse_since(text: str) -> datetime:
    m = re.fullmatch(r"(\d+)([mhd])", text)
    if m:
        n, unit = int(m.group(1)), m.group(2)
        delta = {"m": timedelta(minutes=n), "h": timedelta(hours=n), "d": timedelta(days=n)}[unit]
        return datetime.now(timezone.utc) - delta
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _all_objects(cfg: config_mod.Config) -> list[str]:
    seen: list[str] = []
    for t in cfg.topics:
        for o in config_mod.objects_for_topic(t):
            if o not in seen:
                seen.append(o)
    return seen


def _context(cfg):
    session = Session(cfg.salesforce)
    rest = SalesforceRest(session, cfg.salesforce.api_version)
    types = TypeCache(rest)
    sink = open_sink(cfg, types)
    return session, rest, types, sink


def cmd_init_db(cfg, args) -> int:
    sink = open_sink(cfg, lambda *_: None)
    sink.init_base()
    sink.close()
    print(f"{cfg.target.type} target ready (schema {cfg.target.schema})")
    return 0


def cmd_run(cfg, args) -> int:
    from .subscriber import run_all

    session, rest, types, sink = _context(cfg)
    sink.init_base()
    sink.close()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    log.info("starting %d subscription(s)", len(cfg.topics))
    return run_all(cfg, session, rest, types, stop)


def cmd_bootstrap(cfg, args) -> int:
    from .sinks.base import LIVE, ObjectState

    _, rest, _, sink = _context(cfg)
    sink.init_base()
    objects = _all_objects(cfg) if args.all else args.object
    if not objects:
        print("name objects with --object, or use --all", file=sys.stderr)
        return 2
    for obj in objects:
        if args.mark_loaded:
            # For tables loaded before load states existed, or filled some other way.
            sink.set_object_state(obj, ObjectState(LIVE, rows=sink.count_rows(obj) or 0,
                                                   loaded_at=datetime.now(timezone.utc)))
            print(f"{obj}: marked as loaded")
            continue
        n = bootstrap_object(rest, sink, obj, cfg.sync, restart=args.restart, force_rest=args.rest,
                             progress=lambda msg: print(msg, flush=True))
        print(f"{obj}: {n:,} rows loaded. A re-read of the changes made during the load is queued; "
              "`sfsync run` picks it up.", flush=True)
    return 0


def cmd_reconcile(cfg, args) -> int:
    _, rest, _, sink = _context(cfg)
    since = _parse_since(args.since)
    for obj in args.object or _all_objects(cfg):
        n = resync_object(rest, sink, obj, since, cfg.sync)
        print(f"{obj}: {n} rows re-read since {since.isoformat()}")
    return 0


def cmd_discover(cfg, args) -> int:
    """Answer: does this org use Change Data Capture, custom platform events, or both?"""
    session = Session(cfg.salesforce)
    rest = SalesforceRest(session, cfg.salesforce.api_version)
    print(f"Org {session.get().tenant_id} at {session.get().instance_url}\n")
    members = rest.tooling_query(
        "SELECT DeveloperName, EventChannel, SelectedEntity FROM PlatformEventChannelMember")
    cdc = [m for m in members if str(m.get("SelectedEntity", "")).endswith("ChangeEvent")]
    print("Change Data Capture (topics to use with type: cdc)")
    if not cdc:
        print("  none selected")
    for m in sorted(cdc, key=lambda m: (m["EventChannel"], m["SelectedEntity"])):
        channel = m["EventChannel"]
        topic = f"/data/{m['SelectedEntity']}" if channel == "ChangeEvents" else f"/data/{channel}"
        print(f"  {topic:45s} object event {m['SelectedEntity']}")
    events = [o["name"] for o in rest.list_sobjects() if o["name"].endswith("__e")]
    print("\nCustom platform events (topics to use with type: platform_event)")
    if not events:
        print("  none defined")
    for name in sorted(events):
        fields = [f["name"] for f in rest.describe(name)["fields"]
                  if f["name"] not in ("CreatedDate", "CreatedById", "ReplayId", "EventUuid")]
        print(f"  /event/{name:38s} fields: {', '.join(fields)}")
    return 0


def cmd_check(cfg, args) -> int:
    import json

    from ._proto import pubsub_api_pb2 as pb
    from ._proto import pubsub_api_pb2_grpc as pb_grpc
    from .changes import compound_column
    from .subscriber import auth_metadata, make_channel

    ok = True
    session = Session(cfg.salesforce)
    creds = session.get()
    print(f"[ok] login: {creds.instance_url} org {creds.tenant_id}")
    rest = SalesforceRest(session, cfg.salesforce.api_version)
    stub = pb_grpc.PubSubStub(make_channel(cfg))
    for topic in cfg.topics:
        try:
            info = stub.GetTopic(pb.TopicRequest(topic_name=topic.name), metadata=auth_metadata(session))
        except Exception as err:  # noqa: BLE001
            print(f"[FAIL] topic {topic.name}: {err}")
            ok = False
            continue
        if not info.can_subscribe:
            print(f"[FAIL] topic {topic.name}: integration user cannot subscribe")
            ok = False
            continue
        if not info.schema_id:
            # Custom channels carry several objects, each with its own event schema;
            # the topic itself has none. Check each object's event definition instead.
            print(f"[ok] topic {topic.name}: multi-object channel")
            for obj in config_mod.objects_for_topic(topic):
                ev = obj[:-3] + "__ChangeEvent" if obj.endswith("__c") else obj + "ChangeEvent"
                try:
                    ev_fields = {f["name"] for f in rest.describe(ev)["fields"]}
                except Exception as err:  # noqa: BLE001
                    print(f"     {obj}: cannot describe {ev}: {err}")
                    continue
                desc = rest.describe(obj)
                missing = [f["name"] for f in desc["fields"] if f["type"] not in SKIP_TYPES and f["name"] not in ev_fields]
                hidden = sorted(ev_fields - {f["name"] for f in desc["fields"]} - {"ChangeEventHeader", "ReplayId"})
                print(f"     {obj}: {len(missing)} readable fields not in the event; "
                      f"{len(hidden)} event fields hidden from the integration user")
            continue
        schema = json.loads(stub.GetSchema(pb.SchemaRequest(schema_id=info.schema_id),
                                           metadata=auth_metadata(session)).schema_json)
        names: set[str] = set()
        for f in schema["fields"]:
            t = f["type"]
            rec = next((x for x in (t if isinstance(t, list) else [t]) if isinstance(x, dict) and x.get("type") == "record"), None)
            if rec and f["name"] != "ChangeEventHeader":
                names.update(compound_column(f["name"], k["name"]) for k in rec["fields"])
            names.add(f["name"])
        print(f"[ok] topic {topic.name}: {len(schema['fields'])} event fields")
        if topic.type == "cdc":
            for obj in config_mod.objects_for_topic(topic):
                desc = rest.describe(obj)
                missing = [f["name"] for f in desc["fields"] if f["type"] not in SKIP_TYPES and f["name"] not in names]
                if missing:
                    print(f"     {obj}: {len(missing)} readable fields not in the event: {', '.join(missing[:20])}")
                    print("     (formula and some system fields are never in CDC events; others may lack field access)")
    try:
        sink = open_sink(cfg, lambda *_: None)
        sink.ping()
        sink.close()
        print(f"[ok] {cfg.target.type} target reachable")
    except Exception as err:  # noqa: BLE001
        print(f"[FAIL] target: {err}")
        ok = False
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="sfsync", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--config", "-c", default="config.yaml")
    p.add_argument("--log-level", default="INFO")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init-db")
    sub.add_parser("discover")
    sub.add_parser("check")
    sub.add_parser("run")
    b = sub.add_parser("bootstrap")
    b.add_argument("--object", action="append", default=[])
    b.add_argument("--all", action="store_true")
    b.add_argument("--restart", action="store_true", help="start again instead of resuming an interrupted load")
    b.add_argument("--rest", action="store_true", help="always use the REST query API, never the Bulk API")
    b.add_argument("--mark-loaded", action="store_true",
                   help="do not load anything: record that the table already holds every row")
    r = sub.add_parser("reconcile")
    r.add_argument("--since", default="26h", help="e.g. 26h, 3d, or an ISO timestamp")
    r.add_argument("--object", action="append", default=[])
    args = p.parse_args(argv)
    logging.basicConfig(level=args.log_level.upper(),
                        format="%(asctime)s %(levelname)s %(threadName)s %(name)s: %(message)s")
    cfg = config_mod.load(args.config)
    return {"init-db": cmd_init_db, "discover": cmd_discover, "check": cmd_check, "run": cmd_run,
            "bootstrap": cmd_bootstrap, "reconcile": cmd_reconcile}[args.cmd](cfg, args)


if __name__ == "__main__":
    sys.exit(main())
