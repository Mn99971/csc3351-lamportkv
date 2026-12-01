"""Structured event/trace logger and causal-consistency verifier.

Records distributed execution events with the schema:
``(lamport_ts, node_id, event_type, payload, causal_deps)`` plus a deterministic
``event_id`` (``"<node_id>:<lamport_ts>"``) and exports them to JSON Lines
(JSONL) files for offline causal ordering and history verification.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from threading import Lock
from typing import IO, Any, Iterable, Sequence

from lamportkv.clock import LamportClock


class EventType(StrEnum):
    """Canonical event types recorded across LamportKV nodes and clients."""

    LOCAL = "local"
    MSG_SEND = "msg_send"
    MSG_RECV = "msg_recv"
    MSG_DROP = "msg_drop"
    PAXOS_PREPARE = "paxos_prepare"
    PAXOS_PROMISE = "paxos_promise"
    PAXOS_ACCEPT = "paxos_accept"
    PAXOS_ACCEPTED = "paxos_accepted"
    PAXOS_DECIDE = "paxos_decide"
    KV_APPLY = "kv_apply"
    CLIENT_INVOKE = "client_invoke"
    CLIENT_RESPONSE = "client_response"
    NODE_START = "node_start"
    NODE_CRASH = "node_crash"
    NODE_RECOVER = "node_recover"
    FAULT_INJECT = "fault_inject"


@dataclass(frozen=True, slots=True)
class TraceEvent:
    """Single immutable structured trace record.

    Attributes:
        lamport_ts: Logical clock value when the event occurred.
        node_id: Identifier of the node or client recording the event.
        event_type: Semantic category of the event (e.g., :class:`EventType`).
        payload: Event-specific JSON-serializable metadata.
        causal_deps: Tuple of upstream ``event_id`` strings that causally
            precede this event (e.g., the node's immediately prior local event
            and/or the sender's event ID for a received message).
        event_id: Unique identifier for this event, defaulting to
            ``f"{node_id}:{lamport_ts}"``.
        wall_time_ns: Optional wall-clock timestamp in nanoseconds (for latency
            analysis and debugging; not used for causal ordering).
    """

    lamport_ts: int
    node_id: str
    event_type: str
    payload: dict[str, Any] = field(default_factory=dict)
    causal_deps: tuple[str, ...] = ()
    event_id: str = ""
    wall_time_ns: int | None = None

    def __post_init__(self) -> None:
        if self.lamport_ts < 0:
            raise ValueError(f"lamport_ts must be non-negative, got {self.lamport_ts}")
        if not self.node_id:
            raise ValueError("node_id must be a non-empty string")
        if not self.event_type:
            raise ValueError("event_type must be a non-empty string")
        if not self.event_id:
            object.__setattr__(self, "event_id", f"{self.node_id}:{self.lamport_ts}")

    @property
    def sort_key(self) -> tuple[int, str, str]:
        """Return total-order Lamport sort key ``(lamport_ts, node_id, event_id)``."""
        return (self.lamport_ts, self.node_id, self.event_id)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the event to a JSON-compatible dictionary."""
        record: dict[str, Any] = {
            "event_id": self.event_id,
            "lamport_ts": self.lamport_ts,
            "node_id": self.node_id,
            "event_type": str(self.event_type),
            "payload": self.payload,
            "causal_deps": list(self.causal_deps),
        }
        if self.wall_time_ns is not None:
            record["wall_time_ns"] = self.wall_time_ns
        return record

    def to_json(self) -> str:
        """Serialize the event to a compact JSON line."""
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceEvent:
        """Deserialize a :class:`TraceEvent` from a dictionary."""
        return cls(
            lamport_ts=int(data["lamport_ts"]),
            node_id=str(data["node_id"]),
            event_type=str(data["event_type"]),
            payload=dict(data.get("payload", {})),
            causal_deps=tuple(str(dep) for dep in data.get("causal_deps", ())),
            event_id=str(data.get("event_id", "")),
            wall_time_ns=(
                int(data["wall_time_ns"])
                if data.get("wall_time_ns") is not None
                else None
            ),
        )

    @classmethod
    def from_json(cls, line: str) -> TraceEvent:
        """Deserialize a :class:`TraceEvent` from a JSONL line."""
        return cls.from_dict(json.loads(line))


class TraceLogger:
    """Lamport-clocked structured trace logger with streaming JSONL export.

    Each recorded event advances the associated :class:`LamportClock` (unless
    ``advance_clock=False``) and optionally links to the immediately preceding
    local event on the same node to preserve intra-node program order in
    ``causal_deps``.

    Args:
        node_id: Node identifier recorded on every event.
        clock: :class:`LamportClock` instance for this node. If omitted, a new
            clock initialized at ``0`` is created for ``node_id``.
        output_path: Optional file path to stream JSONL events as they occur.
        auto_flush: Flush the output file after every write when ``True``.
        include_wall_time: Attach ``time.time_ns()`` to each recorded event.
    """

    def __init__(
        self,
        node_id: str,
        clock: LamportClock | None = None,
        output_path: str | Path | None = None,
        *,
        auto_flush: bool = True,
        include_wall_time: bool = True,
    ) -> None:
        if not node_id:
            raise ValueError("node_id must be a non-empty string")
        if clock is not None and clock.node_id != node_id:
            raise ValueError(
                f"Clock node_id ({clock.node_id!r}) does not match logger node_id ({node_id!r})"
            )
        self._node_id = node_id
        self._clock = clock if clock is not None else LamportClock(node_id)
        self._output_path = Path(output_path) if output_path is not None else None
        self._auto_flush = auto_flush
        self._include_wall_time = include_wall_time

        self._events: list[TraceEvent] = []
        self._last_event_id: str | None = None
        self._lock = Lock()
        self._fh: IO[str] | None = None

        if self._output_path is not None:
            self._output_path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = self._output_path.open("a", encoding="utf-8")

    @property
    def node_id(self) -> str:
        """Return the node identifier for this logger."""
        return self._node_id

    @property
    def clock(self) -> LamportClock:
        """Return the underlying :class:`LamportClock`."""
        return self._clock

    @property
    def last_event_id(self) -> str | None:
        """Return the most recently recorded local ``event_id``, if any."""
        with self._lock:
            return self._last_event_id

    @property
    def events(self) -> tuple[TraceEvent, ...]:
        """Return an immutable snapshot of all events recorded in memory."""
        with self._lock:
            return tuple(self._events)

    def record(
        self,
        event_type: EventType | str,
        payload: dict[str, Any] | None = None,
        *,
        causal_deps: Iterable[str] | None = None,
        remote_ts: int | None = None,
        advance_clock: bool = True,
        is_send: bool = False,
        include_local_prev: bool = True,
    ) -> TraceEvent:
        """Record a trace event and stream it to disk if configured.

        Args:
            event_type: Category of the event.
            payload: Optional JSON-serializable event metadata dictionary.
            causal_deps: Optional explicit upstream ``event_id`` dependencies.
            remote_ts: If provided, updates the Lamport clock via
                :meth:`LamportClock.on_receive`.
            advance_clock: When ``True`` and ``remote_ts`` is ``None``,
                advances the clock via ``send_event()`` (when ``is_send=True``
                or ``event_type == EventType.MSG_SEND``) or ``tick()``.
            is_send: Explicitly mark this event as an outgoing send event.
            include_local_prev: When ``True``, automatically prepends the
                node's immediately preceding ``event_id`` to ``causal_deps``.

        Returns:
            The newly created :class:`TraceEvent`.
        """
        event_type_str = str(event_type)
        with self._lock:
            if remote_ts is not None:
                lamport_ts = self._clock.on_receive(remote_ts)
            elif advance_clock:
                if is_send or event_type_str == EventType.MSG_SEND:
                    lamport_ts = self._clock.send_event()
                else:
                    lamport_ts = self._clock.tick()
            else:
                lamport_ts = self._clock.time

            deps: list[str] = []
            if include_local_prev and self._last_event_id is not None:
                deps.append(self._last_event_id)
            if causal_deps is not None:
                for dep in causal_deps:
                    if dep and dep not in deps:
                        deps.append(dep)

            event = TraceEvent(
                lamport_ts=lamport_ts,
                node_id=self._node_id,
                event_type=event_type_str,
                payload=dict(payload) if payload is not None else {},
                causal_deps=tuple(deps),
                wall_time_ns=time.time_ns() if self._include_wall_time else None,
            )

            self._events.append(event)
            self._last_event_id = event.event_id

            if self._fh is not None:
                self._fh.write(event.to_json() + "\n")
                if self._auto_flush:
                    self._fh.flush()

            return event

    def log_local(
        self,
        event_type: EventType | str = EventType.LOCAL,
        payload: dict[str, Any] | None = None,
        *,
        causal_deps: Iterable[str] | None = None,
    ) -> TraceEvent:
        """Record a local internal event using :meth:`LamportClock.tick`."""
        return self.record(event_type, payload, causal_deps=causal_deps)

    def log_send(
        self,
        payload: dict[str, Any] | None = None,
        *,
        event_type: EventType | str = EventType.MSG_SEND,
        causal_deps: Iterable[str] | None = None,
    ) -> TraceEvent:
        """Record an outgoing message event using :meth:`LamportClock.send_event`."""
        return self.record(event_type, payload, causal_deps=causal_deps, is_send=True)

    def log_receive(
        self,
        remote_ts: int,
        payload: dict[str, Any] | None = None,
        *,
        event_type: EventType | str = EventType.MSG_RECV,
        sender_event_id: str | None = None,
        causal_deps: Iterable[str] | None = None,
    ) -> TraceEvent:
        """Record an incoming message event using :meth:`LamportClock.on_receive`.

        If ``sender_event_id`` is provided, it is automatically added to
        ``causal_deps`` so the cross-node happens-before edge can be verified.
        """
        extra_deps = list(causal_deps) if causal_deps is not None else []
        if sender_event_id is not None:
            extra_deps.append(sender_event_id)
        return self.record(
            event_type,
            payload,
            causal_deps=extra_deps,
            remote_ts=remote_ts,
        )

    def export_jsonl(self, path: str | Path) -> Path:
        """Export all in-memory events to ``path`` as JSON Lines."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            snapshot = list(self._events)
        with target.open("w", encoding="utf-8") as fh:
            for event in snapshot:
                fh.write(event.to_json() + "\n")
        return target

    def close(self) -> None:
        """Flush and close the backing JSONL stream, if open."""
        with self._lock:
            if self._fh is not None:
                self._fh.flush()
                self._fh.close()
                self._fh = None

    def __enter__(self) -> TraceLogger:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


@dataclass(frozen=True, slots=True)
class TraceViolation:
    """Description of a causal or Lamport-clock invariant violation."""

    event_id: str
    reason: str
    related_event_id: str | None = None


def load_trace_jsonl(path: str | Path) -> list[TraceEvent]:
    """Load trace events from a JSONL file."""
    source = Path(path)
    events: list[TraceEvent] = []
    with source.open("r", encoding="utf-8") as fh:
        for line_no, raw in enumerate(fh, start=1):
            stripped = raw.strip()
            if not stripped:
                continue
            try:
                events.append(TraceEvent.from_json(stripped))
            except (json.JSONDecodeError, KeyError, ValueError) as exc:
                raise ValueError(
                    f"Malformed trace record at {source}:{line_no}: {exc}"
                ) from exc
    return events


def merge_traces(paths: Sequence[str | Path]) -> list[TraceEvent]:
    """Load multiple per-node JSONL traces and sort by Lamport total order."""
    merged: list[TraceEvent] = []
    for path in paths:
        merged.extend(load_trace_jsonl(path))
    merged.sort(key=lambda ev: ev.sort_key)
    return merged


def verify_clock_condition(
    events: Sequence[TraceEvent],
    *,
    strict_deps: bool = False,
) -> list[TraceViolation]:
    """Verify Lamport's Clock Condition and per-node monotonicity on a trace.

    Checks:
    1. Event IDs are unique.
    2. For every event ``e`` and every causal dependency ``d`` in
       ``e.causal_deps`` present in ``events``, ``C(d) < C(e)``.
    3. If ``strict_deps=True``, every referenced ``d`` in ``e.causal_deps``
       must exist in ``events``.

    Args:
        events: Collection of trace events (single-node or merged multi-node).
        strict_deps: Whether missing causal dependency IDs should be flagged
            as violations.

    Returns:
        A list of :class:`TraceViolation` objects. An empty list means all
        checked Lamport causal invariants hold.
    """
    violations: list[TraceViolation] = []
    by_id: dict[str, TraceEvent] = {}

    for event in events:
        if event.event_id in by_id:
            violations.append(
                TraceViolation(
                    event_id=event.event_id,
                    reason="Duplicate event_id detected (clock failed to advance strictly on same node)",
                    related_event_id=event.event_id,
                )
            )
        else:
            by_id[event.event_id] = event

    for event in events:
        for dep_id in event.causal_deps:
            dep_event = by_id.get(dep_id)
            if dep_event is None:
                if strict_deps:
                    violations.append(
                        TraceViolation(
                            event_id=event.event_id,
                            reason=f"Missing causal dependency {dep_id!r} in trace",
                            related_event_id=dep_id,
                        )
                    )
                continue
            if not (dep_event.lamport_ts < event.lamport_ts):
                violations.append(
                    TraceViolation(
                        event_id=event.event_id,
                        reason=(
                            f"Clock Condition violated: dependency {dep_id} has "
                            f"ts={dep_event.lamport_ts} >= event ts={event.lamport_ts}"
                        ),
                        related_event_id=dep_id,
                    )
                )

    return violations
