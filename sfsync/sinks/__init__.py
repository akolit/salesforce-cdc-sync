"""Target stores. ``target.type`` in the config picks one."""
from __future__ import annotations

from importlib import import_module
from importlib.metadata import entry_points

from .base import Sink, TopicLock, TypeLookup

__all__ = ["Sink", "TopicLock", "TypeLookup", "BUILTIN", "sink_class"]

BUILTIN = {
    "postgres": "sfsync.sinks.postgres:PostgresSink",
}


def sink_class(name: str) -> type[Sink]:
    """Resolve a sink type: built-in first, then the ``sfsync.sinks`` entry point group."""
    target = BUILTIN.get(name)
    if target is None:
        for ep in entry_points(group="sfsync.sinks"):
            if ep.name == name:
                return ep.load()
        known = sorted(set(BUILTIN) | {ep.name for ep in entry_points(group="sfsync.sinks")})
        raise ValueError(f"unknown target type {name!r}; available: {', '.join(known)}")
    module, _, attr = target.partition(":")
    return getattr(import_module(module), attr)
