"""Lamport logical clock implementation for distributed event ordering.

Implements the logical clock rules from Leslie Lamport's 1978 paper,
"Time, Clocks, and the Ordering of Events in a Distributed System":

1. **IR1 (Local / Send Event)**: Process ``P_i`` increments its logical clock
   ``C_i`` before each local event or message transmission:
   ``C_i := C_i + 1``.
2. **IR2 (Receive Event)**: When ``P_i`` receives a message carrying timestamp
   ``remote_ts``, it updates its clock to strictly exceed both its local clock
   and the received timestamp:
   ``C_i := max(C_i, remote_ts) + 1``.

Together these rules satisfy the **Clock Condition**: if event ``a`` causally
precedes event ``b`` (``a -> b``), then ``C(a) < C(b)``. Pairing the scalar
logical timestamp with a deterministic ``node_id`` tie-breaker yields a total
order (:class:`LamportTimestamp`) consistent with causal partial order.
"""

from __future__ import annotations

from dataclasses import dataclass
from threading import Lock
from typing import Any


@dataclass(frozen=True, order=True, slots=True)
class LamportTimestamp:
    """Totally ordered Lamport timestamp ``(time, node_id)``.

    Comparison orders primarily by ``time`` and breaks ties deterministically
    using lexicographical ``node_id`` order, extending the causal partial order
    into a strict total order across distinct nodes.
    """

    time: int
    node_id: str

    def __post_init__(self) -> None:
        if self.time < 0:
            raise ValueError(f"Lamport timestamp must be non-negative, got {self.time}")
        if not self.node_id:
            raise ValueError("node_id must be a non-empty string")

    def to_dict(self) -> dict[str, Any]:
        """Serialize this timestamp into a JSON-compatible dictionary."""
        return {"time": self.time, "node_id": self.node_id}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> LamportTimestamp:
        """Deserialize a timestamp from a dictionary."""
        return cls(time=int(data["time"]), node_id=str(data["node_id"]))

    def __str__(self) -> str:
        return f"({self.time}, {self.node_id})"


class LamportClock:
    """Thread-safe Lamport logical clock for a single distributed node.

    Args:
        node_id: Unique identifier for the node owning this clock.
        initial_time: Starting logical counter value (defaults to ``0``).

    Raises:
        ValueError: If ``node_id`` is empty or ``initial_time`` is negative.
    """

    def __init__(self, node_id: str, initial_time: int = 0) -> None:
        if not node_id:
            raise ValueError("node_id must be a non-empty string")
        if initial_time < 0:
            raise ValueError(f"initial_time must be non-negative, got {initial_time}")
        self._node_id = node_id
        self._time = initial_time
        self._lock = Lock()

    @property
    def node_id(self) -> str:
        """Return the owning node's identifier."""
        return self._node_id

    @property
    def time(self) -> int:
        """Return the current logical clock value without advancing it."""
        with self._lock:
            return self._time

    @property
    def timestamp(self) -> LamportTimestamp:
        """Return the current totally ordered ``(time, node_id)`` timestamp."""
        with self._lock:
            return LamportTimestamp(time=self._time, node_id=self._node_id)

    def tick(self) -> int:
        """Advance the clock for a local internal event (``C := C + 1``).

        Returns:
            The new integer logical timestamp after incrementing.
        """
        with self._lock:
            self._time += 1
            return self._time

    def send_event(self) -> int:
        """Advance the clock for an outgoing message event (``C := C + 1``).

        Returns:
            The timestamp to attach to the outgoing message header.
        """
        with self._lock:
            self._time += 1
            return self._time

    def on_receive(self, remote_ts: int) -> int:
        """Update the clock upon receiving a message with ``remote_ts``.

        Applies Lamport's receive rule: ``C := max(C, remote_ts) + 1``.

        Args:
            remote_ts: Non-negative logical timestamp attached to the incoming
                message.

        Returns:
            The updated integer logical timestamp for the receive event.

        Raises:
            ValueError: If ``remote_ts`` is negative.
        """
        if remote_ts < 0:
            raise ValueError(f"remote_ts must be non-negative, got {remote_ts}")
        with self._lock:
            self._time = max(self._time, remote_ts) + 1
            return self._time

    def stamped_tick(self) -> LamportTimestamp:
        """Advance the clock for a local event and return a :class:`LamportTimestamp`."""
        return LamportTimestamp(time=self.tick(), node_id=self._node_id)

    def stamped_send(self) -> LamportTimestamp:
        """Advance the clock for a send event and return a :class:`LamportTimestamp`."""
        return LamportTimestamp(time=self.send_event(), node_id=self._node_id)

    def stamped_receive(self, remote_ts: int) -> LamportTimestamp:
        """Advance the clock for a receive event and return a :class:`LamportTimestamp`."""
        return LamportTimestamp(time=self.on_receive(remote_ts), node_id=self._node_id)

    def __repr__(self) -> str:
        return f"LamportClock(node_id={self._node_id!r}, time={self.time})"
