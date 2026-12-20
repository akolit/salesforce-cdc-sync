"""Configuration loading.

The YAML file may reference environment variables as ${NAME} or ${NAME:-default}.
Secrets (client secret, private key path, database password) belong in the
environment, never in the file itself.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from typing import Any

import yaml

_ENV = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def _expand(value: Any) -> Any:
    if isinstance(value, str):
        return _ENV.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, list):
        return [_expand(v) for v in value]
    if isinstance(value, dict):
        return {k: _expand(v) for k, v in value.items()}
    return value


@dataclass
class SalesforceConfig:
    login_url: str
    client_id: str = ""
    client_secret: str = ""
    auth: str = "client_credentials"  # client_credentials | jwt
    username: str = ""  # jwt only
    private_key_file: str = ""  # jwt only
    jwt_audience: str = ""  # jwt only; default login.salesforce.com, or test.salesforce.com for sandboxes
    api_version: str = "62.0"
    pubsub_endpoint: str = "api.pubsub.salesforce.com:7443"
    pubsub_insecure: bool = False  # tests only: plaintext gRPC to a local fake server


@dataclass
class TargetConfig:
    """Where mirror rows go. ``type`` names a sink (see sfsync.sinks); the other
    keys are read by that sink. ``options`` holds sink-specific extras."""
    dsn: str = ""
    schema: str = "salesforce"
    type: str = "postgres"
    options: dict[str, Any] = field(default_factory=dict)


@dataclass
class TopicConfig:
    name: str
    type: str = "cdc"  # cdc | platform_event
    # Objects carried by this topic. Derived from the topic name for single-object
    # CDC channels (/data/AccountChangeEvent -> Account); required for custom
    # channels (/data/Mirror__chn) so reconcile knows what to re-read.
    objects: list[str] = field(default_factory=list)
    # ---- platform_event only ----
    object: str = ""  # target Salesforce object, e.g. Contact
    record_id_field: str = "Record_Id__c"
    operation_field: str = ""  # empty -> every event is an upsert
    operations: dict[str, str] = field(default_factory=lambda: {
        "CREATE": "upsert", "INSERT": "upsert", "UPDATE": "upsert",
        "UNDELETE": "upsert", "DELETE": "delete",
    })
    timestamp_field: str = "CreatedDate"  # event field used as the version time
    fields: dict[str, str] = field(default_factory=dict)  # event field -> column (Salesforce field name)
    payload_json_field: str = ""  # event field holding a JSON object of record fields
    strip_suffix: bool = False  # map Name__c -> Name when no explicit fields mapping
    refetch: bool = False  # ignore the payload, re-read the record through REST


@dataclass
class SyncConfig:
    batch_size: int = 100  # Pub/Sub API maximum is 100
    delete_mode: str = "soft"  # soft (flag _sf_deleted) | hard (DELETE the row)
    keep_event_log: bool = False
    overflow_lookback_seconds: int = 300
    reconnect_max_backoff_seconds: int = 60
    poison_after_failures: int = 5  # failed attempts on the same batch before events are isolated
    poison_after_seconds: int = 600  # ... and only once it has been failing this long
    reconcile_interval_hours: float = 24  # 0 disables the built-in scheduled reconcile
    reconcile_window_hours: float = 26
    # Re-reads of more rows than this go through the Bulk API 2.0 instead of the
    # REST query API (0 = never use the Bulk API).
    bulk_threshold_rows: int = 50_000
    bulk_page_rows: int = 50_000  # rows per Bulk API result download
    # Stop looking up unseen rows through REST when less than this share of the
    # org's daily API requests is left (0 = no guard).
    api_reserve_percent: float = 10
    stall_timeout_seconds: int = 900  # reconnect if the server sends nothing (not even a keepalive) this long
    tables: dict[str, str] = field(default_factory=dict)  # object -> table name override


@dataclass
class Config:
    salesforce: SalesforceConfig
    target: TargetConfig
    topics: list[TopicConfig]
    sync: SyncConfig = field(default_factory=SyncConfig)

    def table_for(self, sobject: str) -> str:
        return self.sync.tables.get(sobject, sobject.lower())


def objects_for_topic(topic: TopicConfig) -> list[str]:
    if topic.objects:
        return topic.objects
    if topic.type == "platform_event":
        return [topic.object] if topic.object else []
    name = topic.name.rsplit("/", 1)[-1]
    if name.endswith("__ChangeEvent"):
        return [name[: -len("__ChangeEvent")] + "__c"]
    if name.endswith("ChangeEvent"):
        return [name[: -len("ChangeEvent")]]
    return []


def _target_section(raw: dict) -> dict:
    if "target" in raw:
        return raw["target"] or {}
    if "database" in raw:  # older name for the same section
        return raw["database"] or {}
    raise ValueError("config needs a 'target' section")


def load(path: str) -> Config:
    with open(path, encoding="utf-8") as fh:
        raw = _expand(yaml.safe_load(fh))
    cfg = Config(
        salesforce=SalesforceConfig(**raw["salesforce"]),
        target=TargetConfig(**_target_section(raw)),
        topics=[TopicConfig(**t) for t in raw.get("topics", [])],
        sync=SyncConfig(**(raw.get("sync") or {})),
    )
    from .sinks import sink_class  # validates target.type early, with a clear message

    sink_class(cfg.target.type)
    if not 1 <= cfg.sync.batch_size <= 100:
        raise ValueError("sync.batch_size must be between 1 and 100")
    for t in cfg.topics:
        if t.type not in ("cdc", "platform_event"):
            raise ValueError(f"topic {t.name}: type must be cdc or platform_event")
        if t.type == "platform_event" and not t.object:
            raise ValueError(f"topic {t.name}: platform_event topics need 'object'")
    return cfg
