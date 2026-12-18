"""Turn decoded events into row-level change operations.

Two event styles are supported:

* Change Data Capture (CDC): <Object>ChangeEvent payloads with a ChangeEventHeader.
* Custom platform events (<Name>__e) that a Flow or trigger publishes on each
  change. Their layout is described per topic in config.yaml.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .config import TopicConfig

UPSERT, DELETE, REFETCH, RESYNC = "upsert", "delete", "refetch", "resync"


@dataclass
class ChangeOp:
    sobject: str
    kind: str  # upsert | delete | refetch | resync
    record_ids: list[str]
    version_ts: datetime | None  # Salesforce commit time; rows only move forward in time
    fields: dict[str, Any] = field(default_factory=dict)  # Salesforce field name -> raw value
    since: datetime | None = None  # resync only
    partial: bool = False  # True when only changed fields are present (CDC UPDATE)


def ms_to_dt(value: int | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc)


# ----------------------------------------------------------------------------
# CDC bitmap fields (changedFields, nulledFields, diffFields)
#
# The first entry is a hex bitmap over the top-level fields of the event
# schema ("0x..."), bit 0 = first field. Further entries "<pos>-0x..." are
# bitmaps over the nested fields of the compound field at position <pos>.
# See "Event Deserialization Considerations" in the Pub/Sub API guide.
# ----------------------------------------------------------------------------

def _record_schema(avro_type: Any) -> dict | None:
    """Return the record schema inside an optional union, or None."""
    if isinstance(avro_type, dict) and avro_type.get("type") == "record":
        return avro_type
    if isinstance(avro_type, list):
        for t in avro_type:
            if isinstance(t, dict) and t.get("type") == "record":
                return t
    return None


def _bits(hex_bitmap: str) -> list[int]:
    value = int(hex_bitmap, 16)
    out, i = [], 0
    while value:
        if value & 1:
            out.append(i)
        value >>= 1
        i += 1
    return out


def decode_bitmap(schema: dict, bitmaps: list[str] | None) -> list[str]:
    """Return field names; nested names come back as 'Parent.Child'."""
    names: list[str] = []
    top = schema["fields"]
    for entry in bitmaps or []:
        if entry.startswith("0x"):
            names.extend(top[i]["name"] for i in _bits(entry) if i < len(top))
        elif "-" in entry:
            pos, bitmap = entry.split("-", 1)
            parent = top[int(pos)]
            child_schema = _record_schema(parent["type"])
            if child_schema is None:
                continue
            kids = child_schema["fields"]
            names.extend(f"{parent['name']}.{kids[i]['name']}" for i in _bits(bitmap) if i < len(kids))
    return names


def compound_column(parent: str, child: str) -> str:
    """Salesforce name of a compound field's part.

    BillingAddress.City -> BillingCity, Address.City (Lead) -> City,
    Name.FirstName -> FirstName, Location__c.Latitude -> Location__Latitude__s.
    """
    if parent == "Name":
        return child
    if parent.endswith("Address"):
        return parent[: -len("Address")] + child
    if parent.endswith("__c"):
        return f"{parent[:-3]}__{child}__s"
    return parent + child


def _flatten(name: str, value: Any, out: dict[str, Any]) -> None:
    if isinstance(value, dict):
        for k, v in value.items():
            out[compound_column(name, k)] = v
    else:
        out[name] = value


# ----------------------------------------------------------------------------
# CDC
# ----------------------------------------------------------------------------

def cdc_ops(payload: dict, schema: dict, overflow_lookback: int = 300) -> list[ChangeOp]:
    header = payload["ChangeEventHeader"]
    sobject = header["entityName"]
    change = header["changeType"]
    ids = list(header.get("recordIds") or [])
    ts = ms_to_dt(header.get("commitTimestamp"))

    if any("*" in i for i in ids):
        # A wildcard Id (e.g. "001*") means every record of the object changed, for
        # example after a field type change. Those records usually keep their
        # SystemModstamp, so only a full re-read catches them.
        return [ChangeOp(sobject, RESYNC, [], ts, since=None)]
    if change == "GAP_OVERFLOW":
        since = (ts or datetime.now(timezone.utc)) - timedelta(seconds=overflow_lookback)
        return [ChangeOp(sobject, RESYNC, [], ts, since=since)]
    if change.startswith("GAP_"):
        return [ChangeOp(sobject, REFETCH, ids, ts)]
    if change == "DELETE":
        return [ChangeOp(sobject, DELETE, ids, ts)]

    if decode_bitmap(schema, header.get("diffFields")):
        # A long text field arrived as a diff; the full value has to be re-read.
        return [ChangeOp(sobject, REFETCH, ids, ts)]

    values: dict[str, Any] = {}
    if change in ("CREATE", "UNDELETE"):
        for f in schema["fields"]:
            name = f["name"]
            if name == "ChangeEventHeader":
                continue
            if payload.get(name) is not None:
                _flatten(name, payload[name], values)
    elif change == "UPDATE":
        changed = decode_bitmap(schema, header.get("changedFields"))
        nulled = decode_bitmap(schema, header.get("nulledFields"))
        if not changed and not nulled:
            # Very old API versions: fall back to every non-null value.
            for f in schema["fields"]:
                if f["name"] != "ChangeEventHeader" and payload.get(f["name"]) is not None:
                    _flatten(f["name"], payload[f["name"]], values)
        for name in changed + nulled:
            if "." in name:
                parent, child = name.split(".", 1)
                v = (payload.get(parent) or {}).get(child)
                values[compound_column(parent, child)] = None if name in nulled else v
            elif name in nulled:
                cs = _record_schema(next((f["type"] for f in schema["fields"] if f["name"] == name), None))
                if cs is not None:  # a whole compound field was cleared
                    for kid in cs["fields"]:
                        values[compound_column(name, kid["name"])] = None
                else:
                    values[name] = None
            elif isinstance(payload.get(name), dict):
                # Compound parent flagged at top level. Its parts are listed
                # separately ("Parent.Child") when only some changed; take
                # the non-null parts only when no such list exists.
                if not any(n.startswith(name + ".") for n in changed):
                    for k, v in payload[name].items():
                        if v is not None:
                            values[compound_column(name, k)] = v
            else:
                values[name] = payload.get(name)
    else:
        raise ValueError(f"unknown changeType {change!r}")

    values.pop("Id", None)
    ops = [ChangeOp(sobject, UPSERT, ids, ts, values, partial=(change == "UPDATE"))]
    # Person names (Contact, Lead, User, ...) arrive as a compound "Name" whose parts
    # are flattened to FirstName, LastName, ... The formatted Name itself is never in
    # the event, so re-read the record whenever a part changes.
    name_schema = _record_schema(next((f["type"] for f in schema["fields"] if f["name"] == "Name"), None))
    if name_schema is not None and any(k["name"] in values for k in name_schema["fields"]):
        ops.append(ChangeOp(sobject, REFETCH, ids, ts))
    return ops


# ----------------------------------------------------------------------------
# Custom platform events
# ----------------------------------------------------------------------------

PE_SYSTEM_FIELDS = {"CreatedDate", "CreatedById", "EventUuid", "ReplayId"}


def platform_event_ops(payload: dict, topic: TopicConfig) -> list[ChangeOp]:
    rid = payload.get(topic.record_id_field)
    if not rid:
        raise ValueError(f"event on {topic.name} has no {topic.record_id_field}")
    ts_raw = payload.get(topic.timestamp_field)
    ts = ms_to_dt(ts_raw) if isinstance(ts_raw, int) else _parse_ts(ts_raw)

    kind = UPSERT
    if topic.operation_field:
        op_value = str(payload.get(topic.operation_field) or "").upper()
        kind = topic.operations.get(op_value)
        if kind is None:
            raise ValueError(f"event on {topic.name}: unknown operation {op_value!r}")
    if kind == UPSERT and topic.refetch:
        kind = REFETCH
    if kind != UPSERT:
        return [ChangeOp(topic.object, kind, [rid], ts)]

    skip = PE_SYSTEM_FIELDS | {topic.record_id_field, topic.operation_field, topic.payload_json_field}
    values: dict[str, Any] = {}
    if topic.payload_json_field:
        raw = payload.get(topic.payload_json_field) or "{}"
        values.update(json.loads(raw))
        values.pop("attributes", None)
    if topic.fields:
        for src, dst in topic.fields.items():
            if src in payload:
                values[dst] = payload[src]
    elif not topic.payload_json_field:
        for k, v in payload.items():
            if k in skip:
                continue
            name = k[:-3] if topic.strip_suffix and k.endswith("__c") else k
            values[name] = v
    values.pop("Id", None)
    return [ChangeOp(topic.object, UPSERT, [rid], ts, values)]


def _parse_ts(value: Any) -> datetime | None:
    if not value:
        return None
    s = str(value).replace("Z", "+00:00")
    if len(s) > 5 and s[-5] in "+-" and s[-3] != ":":  # +0000 -> +00:00
        s = s[:-2] + ":" + s[-2:]
    dt = datetime.fromisoformat(s)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
