"""LamportKV: Lamport-clocked Multi-Paxos key-value store for CSC 3351 Honors."""

from __future__ import annotations

from typing import Any

from lamportkv.clock import LamportClock, LamportTimestamp
from lamportkv.paxos import (
    Ballot,
    KVCommand,
    LogEntry,
    MultiPaxosEngine,
    PaxosMessage,
    SlotState,
)
from lamportkv.trace import (
    EventType,
    TraceEvent,
    TraceLogger,
    TraceViolation,
    load_trace_jsonl,
    merge_traces,
    verify_clock_condition,
)

__all__ = [
    "Ballot",
    "EventType",
    "KVCommand",
    "LamportClock",
    "LamportKVClient",
    "LamportKVNode",
    "LamportTimestamp",
    "LogEntry",
    "MultiPaxosEngine",
    "OperationRecord",
    "PaxosMessage",
    "SlotState",
    "TraceEvent",
    "TraceLogger",
    "TraceViolation",
    "load_trace_jsonl",
    "merge_traces",
    "parse_host_port",
    "parse_peers",
    "verify_clock_condition",
]


def __getattr__(name: str) -> Any:
    """Lazily expose CLI-runnable module symbols to avoid runpy RuntimeWarnings."""
    if name in ("LamportKVNode", "parse_host_port", "parse_peers"):
        from lamportkv import node

        return getattr(node, name)
    if name in ("LamportKVClient", "OperationRecord"):
        from lamportkv import client

        return getattr(client, name)
    raise AttributeError(f"module 'lamportkv' has no attribute {name!r}")
