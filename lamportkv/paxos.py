"""Single-decree Paxos and Multi-Paxos replicated KV state machine.

Implements the transport-agnostic Paxos consensus engine used by
:mod:`lamportkv.node`:

- :class:`Ballot`: Totally ordered ``(round_num, proposer_id)`` ballot.
- :class:`KVCommand`: Deterministic KV operation (``put`` or ``get``).
- :class:`LogEntry`: Snapshot of a replicated log slot.
- :class:`PaxosMessage`: Serializable wire message for ``prepare``, ``promise``,
  ``accept``, ``accepted``, ``decide``, and ``nack``.
- :class:`MultiPaxosEngine`: Manages single-decree Paxos per log slot
  (``1, 2, 3, ...``), enforces Lamport's Phase 1b/2a/2b safety invariants,
  commits slots on a majority quorum of ``accepted`` votes, applies committed
  entries strictly in slot order to the local KV store, and records Lamport-
  clocked events to :class:`~lamportkv.trace.TraceLogger`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Literal

from lamportkv.clock import LamportClock
from lamportkv.trace import EventType, TraceLogger

PaxosMsgType = Literal["prepare", "promise", "accept", "accepted", "decide", "nack"]
KVOp = Literal["put", "get"]


@dataclass(frozen=True, order=True, slots=True)
class Ballot:
    """Totally ordered Paxos ballot number ``(round_num, proposer_id)``.

    Ordering compares ``round_num`` first and breaks ties deterministically
    using ``proposer_id`` so distinct proposers never share a ballot.
    """

    round_num: int
    proposer_id: str

    def __post_init__(self) -> None:
        if self.round_num < 1:
            raise ValueError(f"Ballot round_num must be >= 1, got {self.round_num}")
        if not self.proposer_id:
            raise ValueError("Ballot proposer_id must be a non-empty string")

    def to_dict(self) -> dict[str, Any]:
        """Serialize ballot to a JSON-compatible dictionary."""
        return {"round_num": self.round_num, "proposer_id": self.proposer_id}

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> Ballot | None:
        """Deserialize a ballot dictionary (or ``None``)."""
        if data is None:
            return None
        return cls(round_num=int(data["round_num"]), proposer_id=str(data["proposer_id"]))

    def __str__(self) -> str:
        return f"({self.round_num}, {self.proposer_id})"


@dataclass(frozen=True, slots=True)
class KVCommand:
    """Deterministic key-value state machine command."""

    op: KVOp
    key: str
    value: str | None = None
    client_id: str = ""
    req_id: str = ""

    def __post_init__(self) -> None:
        if self.op not in ("put", "get"):
            raise ValueError(f"Unsupported KV op {self.op!r}; expected 'put' or 'get'")
        if not self.key:
            raise ValueError("KVCommand key must be a non-empty string")
        if self.op == "put" and self.value is None:
            raise ValueError("KVCommand 'put' requires a non-None value")

    def to_dict(self) -> dict[str, Any]:
        """Serialize command to a JSON-compatible dictionary."""
        return {
            "op": self.op,
            "key": self.key,
            "value": self.value,
            "client_id": self.client_id,
            "req_id": self.req_id,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> KVCommand | None:
        """Deserialize a command dictionary (or ``None``)."""
        if data is None:
            return None
        req_id = data.get("req_id", data.get("request_id", ""))
        return cls(
            op=data["op"],
            key=str(data["key"]),
            value=None if data.get("value") is None else str(data["value"]),
            client_id=str(data.get("client_id", "")),
            req_id=str(req_id),
        )


@dataclass(frozen=True, slots=True)
class LogEntry:
    """Immutable view of a committed or applied replicated log slot."""

    slot_num: int
    command: KVCommand
    ballot: Ballot | None
    committed: bool
    applied: bool
    result: str | None = None


@dataclass(frozen=True, slots=True)
class PaxosMessage:
    """Wire-serializable Paxos protocol message with Lamport clock metadata."""

    msg_type: PaxosMsgType
    slot_num: int
    ballot: Ballot
    from_node: str
    to_node: str | None = None
    command: KVCommand | None = None
    accepted_bal: Ballot | None = None
    accepted_cmd: KVCommand | None = None
    highest_bal: Ballot | None = None
    lamport_ts: int = 0
    sender_event_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize message to a JSON-compatible dictionary."""
        return {
            "kind": "paxos",
            "msg_type": self.msg_type,
            "slot_num": self.slot_num,
            "ballot": self.ballot.to_dict(),
            "from_node": self.from_node,
            "to_node": self.to_node,
            "command": self.command.to_dict() if self.command is not None else None,
            "accepted_bal": (
                self.accepted_bal.to_dict() if self.accepted_bal is not None else None
            ),
            "accepted_cmd": (
                self.accepted_cmd.to_dict() if self.accepted_cmd is not None else None
            ),
            "highest_bal": (
                self.highest_bal.to_dict() if self.highest_bal is not None else None
            ),
            "lamport_ts": self.lamport_ts,
            "sender_event_id": self.sender_event_id,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PaxosMessage:
        """Deserialize a :class:`PaxosMessage` from a JSON dictionary."""
        ballot = Ballot.from_dict(data["ballot"])
        if ballot is None:
            raise ValueError("PaxosMessage requires a non-null ballot")
        return cls(
            msg_type=data["msg_type"],
            slot_num=int(data["slot_num"]),
            ballot=ballot,
            from_node=str(data["from_node"]),
            to_node=None if data.get("to_node") is None else str(data["to_node"]),
            command=KVCommand.from_dict(data.get("command")),
            accepted_bal=Ballot.from_dict(data.get("accepted_bal")),
            accepted_cmd=KVCommand.from_dict(data.get("accepted_cmd")),
            highest_bal=Ballot.from_dict(data.get("highest_bal")),
            lamport_ts=int(data.get("lamport_ts", 0)),
            sender_event_id=(
                None
                if data.get("sender_event_id") is None
                else str(data["sender_event_id"])
            ),
        )


@dataclass(slots=True)
class SlotState:
    """Mutable single-decree Paxos state for one Multi-Paxos log slot."""

    slot_num: int
    # Acceptor state (mirrors SingleDecreePaxos.tla: maxBal, maxVBal, maxVal)
    max_bal: Ballot | None = None
    accepted_bal: Ballot | None = None
    accepted_cmd: KVCommand | None = None
    # Proposer state
    proposing_bal: Ballot | None = None
    proposed_cmd: KVCommand | None = None
    chosen_proposal_cmd: KVCommand | None = None
    promises: dict[str, tuple[Ballot | None, KVCommand | None]] = field(
        default_factory=dict
    )
    phase2_sent: bool = False
    rejected_higher_bal: Ballot | None = None
    # Learner / commit & apply state
    accepted_by: dict[Ballot, dict[str, KVCommand]] = field(default_factory=dict)
    committed: bool = False
    committed_bal: Ballot | None = None
    committed_cmd: KVCommand | None = None
    applied: bool = False
    apply_result: str | None = None

    def to_log_entry(self) -> LogEntry | None:
        """Return an immutable :class:`LogEntry` if this slot is committed."""
        if not self.committed or self.committed_cmd is None:
            return None
        return LogEntry(
            slot_num=self.slot_num,
            command=self.committed_cmd,
            ballot=self.committed_bal,
            committed=self.committed,
            applied=self.applied,
            result=self.apply_result,
        )


ApplyCallback = Callable[[int, KVCommand, str | None], None]
NackCallback = Callable[[int, Ballot, Ballot], None]


class MultiPaxosEngine:
    """Single-decree + Multi-Paxos consensus engine and deterministic KV store.

    All network I/O is externalized: each protocol method returns a list of
    outbound :class:`PaxosMessage` objects to be sent to peers by the caller
    (e.g., :class:`~lamportkv.node.LamportKVNode` or a unit test).

    Args:
        node_id: Unique identifier for this node.
        peer_ids: Iterable of peer node IDs (may optionally include ``node_id``;
            duplicates and self are normalized).
        clock: Optional :class:`LamportClock` for this node.
        trace_logger: Optional :class:`TraceLogger` wired to ``clock``.
        on_apply: Optional callback invoked whenever a slot is applied in order:
            ``on_apply(slot_num, command, result)``.
        on_nack: Optional callback invoked when a proposer receives a ``nack``:
            ``on_nack(slot_num, rejected_ballot, higher_ballot)``.
    """

    def __init__(
        self,
        node_id: str,
        peer_ids: Iterable[str],
        *,
        clock: LamportClock | None = None,
        trace_logger: TraceLogger | None = None,
        on_apply: ApplyCallback | None = None,
        on_nack: NackCallback | None = None,
    ) -> None:
        if not node_id:
            raise ValueError("node_id must be a non-empty string")
        self._node_id = node_id
        self._peers: tuple[str, ...] = tuple(
            sorted({pid for pid in peer_ids if pid and pid != node_id})
        )
        self._all_nodes: tuple[str, ...] = tuple(sorted({node_id, *self._peers}))
        self._quorum_size: int = (len(self._all_nodes) // 2) + 1

        if trace_logger is not None:
            self._trace = trace_logger
            self._clock = trace_logger.clock
        else:
            self._clock = clock if clock is not None else LamportClock(node_id)
            self._trace = TraceLogger(node_id, clock=self._clock)

        self._on_apply = on_apply
        self._on_nack = on_nack

        self._slots: dict[int, SlotState] = {}
        self._kv: dict[str, str] = {}
        self._next_apply_slot: int = 1
        self._highest_round: int = 0

    @property
    def node_id(self) -> str:
        """Return this node's identifier."""
        return self._node_id

    @property
    def peer_ids(self) -> tuple[str, ...]:
        """Return sorted tuple of peer node IDs (excluding self)."""
        return self._peers

    @property
    def all_nodes(self) -> tuple[str, ...]:
        """Return sorted tuple of all cluster node IDs (including self)."""
        return self._all_nodes

    @property
    def quorum_size(self) -> int:
        """Return majority quorum size ``floor(N / 2) + 1``."""
        return self._quorum_size

    @property
    def clock(self) -> LamportClock:
        """Return this node's :class:`LamportClock`."""
        return self._clock

    @property
    def trace(self) -> TraceLogger:
        """Return this node's :class:`TraceLogger`."""
        return self._trace

    @property
    def next_apply_slot(self) -> int:
        """Return the next log slot index awaiting deterministic KV application."""
        return self._next_apply_slot

    @property
    def kv_snapshot(self) -> dict[str, str]:
        """Return a shallow copy of the current local KV store state."""
        return dict(self._kv)

    def get_slot(self, slot_num: int) -> SlotState:
        """Return existing :class:`SlotState` or initialize a new one for ``slot_num``."""
        if slot_num < 1:
            raise ValueError(f"slot_num must be >= 1, got {slot_num}")
        slot = self._slots.get(slot_num)
        if slot is None:
            slot = SlotState(slot_num=slot_num)
            self._slots[slot_num] = slot
        return slot

    def committed_log(self) -> list[LogEntry]:
        """Return all committed log entries sorted by ``slot_num``."""
        entries: list[LogEntry] = []
        for slot_num in sorted(self._slots):
            entry = self._slots[slot_num].to_log_entry()
            if entry is not None:
                entries.append(entry)
        return entries

    def next_uncommitted_slot(self) -> int:
        """Return the smallest slot index ``>= next_apply_slot`` not yet committed."""
        candidate = self._next_apply_slot
        while candidate in self._slots and self._slots[candidate].committed:
            candidate += 1
        return candidate

    def next_ballot_for_slot(self, slot_num: int, min_round: int | None = None) -> Ballot:
        """Allocate a ballot strictly higher than any ballot observed on ``slot_num``."""
        slot = self.get_slot(slot_num)
        max_round = self._highest_round
        for bal in (
            slot.max_bal,
            slot.accepted_bal,
            slot.proposing_bal,
            slot.rejected_higher_bal,
        ):
            if bal is not None and bal.round_num > max_round:
                max_round = bal.round_num
        if min_round is not None and min_round > max_round:
            max_round = min_round - 1
        self._highest_round = max_round + 1
        return Ballot(round_num=self._highest_round, proposer_id=self._node_id)

    # ------------------------------------------------------------------
    # Proposer entry point (Phase 1a)
    # ------------------------------------------------------------------

    def start_proposal(
        self,
        slot_num: int,
        command: KVCommand,
        *,
        ballot: Ballot | None = None,
    ) -> list[PaxosMessage]:
        """Initiate single-decree Paxos Phase 1a (``prepare``) for ``slot_num``.

        Returns outbound :class:`PaxosMessage` objects to send to peers.
        Locally processes self's own acceptor vote before returning; if the
        cluster has size 1, Phase 2a/commit may complete immediately.
        """
        slot = self.get_slot(slot_num)
        if slot.committed:
            return []

        chosen_ballot = ballot if ballot is not None else self.next_ballot_for_slot(slot_num)
        if chosen_ballot.round_num > self._highest_round:
            self._highest_round = chosen_ballot.round_num

        slot.proposing_bal = chosen_ballot
        slot.proposed_cmd = command
        slot.chosen_proposal_cmd = None
        slot.promises.clear()
        slot.phase2_sent = False

        prep_ev = self._trace.log_send(
            {
                "slot": slot_num,
                "ballot": chosen_ballot.to_dict(),
                "cmd": command.to_dict(),
                "peers": list(self._peers),
            },
            event_type=EventType.PAXOS_PREPARE,
        )

        outbound: list[PaxosMessage] = [
            PaxosMessage(
                msg_type="prepare",
                slot_num=slot_num,
                ballot=chosen_ballot,
                from_node=self._node_id,
                to_node=peer_id,
                lamport_ts=prep_ev.lamport_ts,
                sender_event_id=prep_ev.event_id,
            )
            for peer_id in self._peers
        ]

        # Self also acts as an acceptor in the cluster.
        outbound.extend(self._accept_prepare_locally(slot, chosen_ballot))
        return outbound

    # ------------------------------------------------------------------
    # Message dispatcher
    # ------------------------------------------------------------------

    def handle_message(self, msg: PaxosMessage) -> list[PaxosMessage]:
        """Process an incoming :class:`PaxosMessage` and return outbound replies."""
        if msg.msg_type == "prepare":
            return self._handle_prepare(msg)
        if msg.msg_type == "promise":
            return self._handle_promise(msg)
        if msg.msg_type == "accept":
            return self._handle_accept(msg)
        if msg.msg_type == "accepted":
            return self._handle_accepted(msg)
        if msg.msg_type == "decide":
            return self._handle_decide(msg)
        if msg.msg_type == "nack":
            return self._handle_nack(msg)
        raise ValueError(f"Unknown PaxosMessage type: {msg.msg_type!r}")

    def build_decide_message(self, slot_num: int, to_node: str) -> PaxosMessage | None:
        """Construct a ``decide`` message for an already-committed slot (for catch-up)."""
        slot = self._slots.get(slot_num)
        if slot is None or not slot.committed or slot.committed_cmd is None:
            return None
        bal = slot.committed_bal or Ballot(1, self._node_id)
        ev = self._trace.log_send(
            {
                "slot": slot_num,
                "ballot": bal.to_dict(),
                "cmd": slot.committed_cmd.to_dict(),
                "to": to_node,
                "sync": True,
            },
            event_type=EventType.PAXOS_DECIDE,
        )
        return PaxosMessage(
            msg_type="decide",
            slot_num=slot_num,
            ballot=bal,
            from_node=self._node_id,
            to_node=to_node,
            command=slot.committed_cmd,
            lamport_ts=ev.lamport_ts,
            sender_event_id=ev.event_id,
        )

    # ------------------------------------------------------------------
    # Phase 1b: Prepare -> Promise / Nack
    # ------------------------------------------------------------------

    def _accept_prepare_locally(
        self, slot: SlotState, ballot: Ballot
    ) -> list[PaxosMessage]:
        """Apply this node's own Phase 1b acceptor step for a self-initiated prepare."""
        if slot.max_bal is None or ballot >= slot.max_bal:
            slot.max_bal = ballot
            self._trace.log_local(
                EventType.PAXOS_PROMISE,
                {
                    "slot": slot.slot_num,
                    "ballot": ballot.to_dict(),
                    "from": self._node_id,
                    "to": self._node_id,
                    "accepted_bal": (
                        slot.accepted_bal.to_dict() if slot.accepted_bal else None
                    ),
                    "accepted_cmd": (
                        slot.accepted_cmd.to_dict() if slot.accepted_cmd else None
                    ),
                },
            )
            return self._record_promise(
                slot,
                from_node=self._node_id,
                ballot=ballot,
                accepted_bal=slot.accepted_bal,
                accepted_cmd=slot.accepted_cmd,
            )
        return []

    def _handle_prepare(self, msg: PaxosMessage) -> list[PaxosMessage]:
        slot = self.get_slot(msg.slot_num)
        if msg.ballot.round_num > self._highest_round:
            self._highest_round = msg.ballot.round_num

        # Handle duplicate Prepare for the same ballot idempotently (>= does not
        # weaken max_bal because distinct proposers never share a ballot).
        if slot.max_bal is None or msg.ballot >= slot.max_bal:
            slot.max_bal = msg.ballot
            ev = self._trace.log_receive(
                remote_ts=msg.lamport_ts,
                payload={
                    "slot": msg.slot_num,
                    "ballot": msg.ballot.to_dict(),
                    "from": msg.from_node,
                    "accepted_bal": (
                        slot.accepted_bal.to_dict() if slot.accepted_bal else None
                    ),
                    "accepted_cmd": (
                        slot.accepted_cmd.to_dict() if slot.accepted_cmd else None
                    ),
                },
                event_type=EventType.PAXOS_PROMISE,
                sender_event_id=msg.sender_event_id,
            )
            return [
                PaxosMessage(
                    msg_type="promise",
                    slot_num=msg.slot_num,
                    ballot=msg.ballot,
                    from_node=self._node_id,
                    to_node=msg.from_node,
                    accepted_bal=slot.accepted_bal,
                    accepted_cmd=slot.accepted_cmd,
                    lamport_ts=ev.lamport_ts,
                    sender_event_id=ev.event_id,
                )
            ]

        # Reject stale Prepare (ballot < max_bal) with a Nack carrying max_bal.
        ev = self._trace.log_receive(
            remote_ts=msg.lamport_ts,
            payload={
                "slot": msg.slot_num,
                "paxos_msg": "prepare_nack",
                "ballot": msg.ballot.to_dict(),
                "highest_bal": slot.max_bal.to_dict(),
                "from": msg.from_node,
            },
            event_type=EventType.MSG_RECV,
            sender_event_id=msg.sender_event_id,
        )
        return [
            PaxosMessage(
                msg_type="nack",
                slot_num=msg.slot_num,
                ballot=msg.ballot,
                from_node=self._node_id,
                to_node=msg.from_node,
                highest_bal=slot.max_bal,
                lamport_ts=ev.lamport_ts,
                sender_event_id=ev.event_id,
            )
        ]

    # ------------------------------------------------------------------
    # Phase 2a: Promise Quorum -> Accept
    # ------------------------------------------------------------------

    def _handle_promise(self, msg: PaxosMessage) -> list[PaxosMessage]:
        slot = self.get_slot(msg.slot_num)
        self._trace.log_receive(
            remote_ts=msg.lamport_ts,
            payload={
                "slot": msg.slot_num,
                "paxos_msg": "promise_recv",
                "ballot": msg.ballot.to_dict(),
                "from": msg.from_node,
                "accepted_bal": (
                    msg.accepted_bal.to_dict() if msg.accepted_bal else None
                ),
            },
            event_type=EventType.MSG_RECV,
            sender_event_id=msg.sender_event_id,
        )
        return self._record_promise(
            slot,
            from_node=msg.from_node,
            ballot=msg.ballot,
            accepted_bal=msg.accepted_bal,
            accepted_cmd=msg.accepted_cmd,
        )

    def _record_promise(
        self,
        slot: SlotState,
        *,
        from_node: str,
        ballot: Ballot,
        accepted_bal: Ballot | None,
        accepted_cmd: KVCommand | None,
    ) -> list[PaxosMessage]:
        """Tally a promise and launch Phase 2a once a majority quorum promises."""
        if (
            slot.committed
            or slot.phase2_sent
            or slot.proposing_bal != ballot
            or slot.proposed_cmd is None
        ):
            return []

        slot.promises[from_node] = (accepted_bal, accepted_cmd)
        if len(slot.promises) < self._quorum_size:
            return []

        # Lamport P2c safe-value selection:
        # Must propose the value accepted in the highest ballot reported by any
        # acceptor in the quorum, or own proposed command if none were accepted.
        highest_prior_bal: Ballot | None = None
        safe_cmd: KVCommand | None = None
        for prior_bal, prior_cmd in slot.promises.values():
            if prior_bal is not None and prior_cmd is not None:
                if highest_prior_bal is None or prior_bal > highest_prior_bal:
                    highest_prior_bal = prior_bal
                    safe_cmd = prior_cmd

        chosen_cmd = safe_cmd if safe_cmd is not None else slot.proposed_cmd
        slot.chosen_proposal_cmd = chosen_cmd
        slot.phase2_sent = True

        acc_ev = self._trace.log_send(
            {
                "slot": slot.slot_num,
                "ballot": ballot.to_dict(),
                "cmd": chosen_cmd.to_dict(),
                "adopted_prior": safe_cmd is not None,
            },
            event_type=EventType.PAXOS_ACCEPT,
        )

        outbound: list[PaxosMessage] = [
            PaxosMessage(
                msg_type="accept",
                slot_num=slot.slot_num,
                ballot=ballot,
                from_node=self._node_id,
                to_node=peer_id,
                command=chosen_cmd,
                lamport_ts=acc_ev.lamport_ts,
                sender_event_id=acc_ev.event_id,
            )
            for peer_id in self._peers
        ]

        # Self also acts as an acceptor for Phase 2b.
        outbound.extend(self._accept_value_locally(slot, ballot, chosen_cmd))
        return outbound

    # ------------------------------------------------------------------
    # Phase 2b: Accept -> Accepted / Nack
    # ------------------------------------------------------------------

    def _accept_value_locally(
        self, slot: SlotState, ballot: Ballot, command: KVCommand
    ) -> list[PaxosMessage]:
        """Apply this node's own Phase 2b acceptor step for a self-initiated accept."""
        if slot.max_bal is None or ballot >= slot.max_bal:
            slot.max_bal = ballot
            slot.accepted_bal = ballot
            slot.accepted_cmd = command
            self._trace.log_local(
                EventType.PAXOS_ACCEPTED,
                {
                    "slot": slot.slot_num,
                    "ballot": ballot.to_dict(),
                    "cmd": command.to_dict(),
                    "from": self._node_id,
                    "to": self._node_id,
                },
            )
            return self._record_accepted(
                slot, from_node=self._node_id, ballot=ballot, command=command
            )
        return []

    def _handle_accept(self, msg: PaxosMessage) -> list[PaxosMessage]:
        if msg.command is None:
            raise ValueError("Paxos 'accept' message must include a command")
        slot = self.get_slot(msg.slot_num)
        if msg.ballot.round_num > self._highest_round:
            self._highest_round = msg.ballot.round_num

        # Core Paxos safety guard (SingleDecreePaxos.tla: `m.bal >= maxBal[a]`):
        if slot.max_bal is None or msg.ballot >= slot.max_bal:
            slot.max_bal = msg.ballot
            slot.accepted_bal = msg.ballot
            slot.accepted_cmd = msg.command
            ev = self._trace.log_receive(
                remote_ts=msg.lamport_ts,
                payload={
                    "slot": msg.slot_num,
                    "ballot": msg.ballot.to_dict(),
                    "cmd": msg.command.to_dict(),
                    "from": msg.from_node,
                },
                event_type=EventType.PAXOS_ACCEPTED,
                sender_event_id=msg.sender_event_id,
            )
            return [
                PaxosMessage(
                    msg_type="accepted",
                    slot_num=msg.slot_num,
                    ballot=msg.ballot,
                    from_node=self._node_id,
                    to_node=msg.from_node,
                    command=msg.command,
                    lamport_ts=ev.lamport_ts,
                    sender_event_id=ev.event_id,
                )
            ]

        # Reject Accept for ballot < max_bal.
        ev = self._trace.log_receive(
            remote_ts=msg.lamport_ts,
            payload={
                "slot": msg.slot_num,
                "paxos_msg": "accept_nack",
                "ballot": msg.ballot.to_dict(),
                "highest_bal": slot.max_bal.to_dict(),
                "from": msg.from_node,
            },
            event_type=EventType.MSG_RECV,
            sender_event_id=msg.sender_event_id,
        )
        return [
            PaxosMessage(
                msg_type="nack",
                slot_num=msg.slot_num,
                ballot=msg.ballot,
                from_node=self._node_id,
                to_node=msg.from_node,
                highest_bal=slot.max_bal,
                lamport_ts=ev.lamport_ts,
                sender_event_id=ev.event_id,
            )
        ]

    # ------------------------------------------------------------------
    # Learner / Commit & Deterministic Application
    # ------------------------------------------------------------------

    def _handle_accepted(self, msg: PaxosMessage) -> list[PaxosMessage]:
        if msg.command is None:
            raise ValueError("Paxos 'accepted' message must include a command")
        slot = self.get_slot(msg.slot_num)
        self._trace.log_receive(
            remote_ts=msg.lamport_ts,
            payload={
                "slot": msg.slot_num,
                "paxos_msg": "accepted_recv",
                "ballot": msg.ballot.to_dict(),
                "from": msg.from_node,
            },
            event_type=EventType.MSG_RECV,
            sender_event_id=msg.sender_event_id,
        )
        return self._record_accepted(
            slot, from_node=msg.from_node, ballot=msg.ballot, command=msg.command
        )

    def _record_accepted(
        self,
        slot: SlotState,
        *,
        from_node: str,
        ballot: Ballot,
        command: KVCommand,
    ) -> list[PaxosMessage]:
        """Tally an Accepted vote and commit/broadcast Decide on quorum."""
        voters = slot.accepted_by.setdefault(ballot, {})
        voters[from_node] = command

        matching_voters = [node for node, cmd in voters.items() if cmd == command]
        if len(matching_voters) < self._quorum_size:
            return []

        if slot.committed:
            if slot.committed_cmd != command:
                raise RuntimeError(
                    f"Paxos Agreement violation on slot {slot.slot_num}: "
                    f"committed {slot.committed_cmd} vs quorum-accepted {command}"
                )
            return []

        slot.committed = True
        slot.committed_bal = ballot
        slot.committed_cmd = command

        decide_ev = self._trace.log_send(
            {
                "slot": slot.slot_num,
                "ballot": ballot.to_dict(),
                "cmd": command.to_dict(),
                "quorum": sorted(matching_voters),
            },
            event_type=EventType.PAXOS_DECIDE,
        )

        outbound = [
            PaxosMessage(
                msg_type="decide",
                slot_num=slot.slot_num,
                ballot=ballot,
                from_node=self._node_id,
                to_node=peer_id,
                command=command,
                lamport_ts=decide_ev.lamport_ts,
                sender_event_id=decide_ev.event_id,
            )
            for peer_id in self._peers
        ]

        self._apply_ready_slots()
        return outbound

    def _handle_decide(self, msg: PaxosMessage) -> list[PaxosMessage]:
        if msg.command is None:
            raise ValueError("Paxos 'decide' message must include a command")
        slot = self.get_slot(msg.slot_num)
        if msg.ballot.round_num > self._highest_round:
            self._highest_round = msg.ballot.round_num

        if not slot.committed:
            slot.committed = True
            slot.committed_bal = msg.ballot
            slot.committed_cmd = msg.command
            if slot.max_bal is None or msg.ballot >= slot.max_bal:
                slot.max_bal = msg.ballot
                slot.accepted_bal = msg.ballot
                slot.accepted_cmd = msg.command

            self._trace.log_receive(
                remote_ts=msg.lamport_ts,
                payload={
                    "slot": msg.slot_num,
                    "ballot": msg.ballot.to_dict(),
                    "cmd": msg.command.to_dict(),
                    "from": msg.from_node,
                },
                event_type=EventType.PAXOS_DECIDE,
                sender_event_id=msg.sender_event_id,
            )
            self._apply_ready_slots()
        else:
            if slot.committed_cmd != msg.command:
                raise RuntimeError(
                    f"Paxos Agreement violation on slot {msg.slot_num}: "
                    f"existing {slot.committed_cmd} vs decide {msg.command}"
                )
            self._trace.log_receive(
                remote_ts=msg.lamport_ts,
                payload={
                    "slot": msg.slot_num,
                    "paxos_msg": "duplicate_decide",
                    "from": msg.from_node,
                },
                event_type=EventType.MSG_RECV,
                sender_event_id=msg.sender_event_id,
            )
        return []

    def _handle_nack(self, msg: PaxosMessage) -> list[PaxosMessage]:
        slot = self.get_slot(msg.slot_num)
        if msg.highest_bal is not None:
            if msg.highest_bal.round_num > self._highest_round:
                self._highest_round = msg.highest_bal.round_num
            if (
                slot.rejected_higher_bal is None
                or msg.highest_bal > slot.rejected_higher_bal
            ):
                slot.rejected_higher_bal = msg.highest_bal

        self._trace.log_receive(
            remote_ts=msg.lamport_ts,
            payload={
                "slot": msg.slot_num,
                "paxos_msg": "nack_recv",
                "ballot": msg.ballot.to_dict(),
                "highest_bal": (
                    msg.highest_bal.to_dict() if msg.highest_bal else None
                ),
                "from": msg.from_node,
            },
            event_type=EventType.MSG_RECV,
            sender_event_id=msg.sender_event_id,
        )

        # Only trigger proposer retry when a strictly higher ballot rejected us
        # (ignore stale or same-ballot nacks).
        if (
            self._on_nack is not None
            and msg.highest_bal is not None
            and slot.proposing_bal == msg.ballot
            and msg.highest_bal > msg.ballot
        ):
            self._on_nack(msg.slot_num, msg.ballot, msg.highest_bal)
        return []

    def _apply_ready_slots(self) -> None:
        """Apply all contiguous committed slots starting from ``next_apply_slot``."""
        while True:
            slot = self._slots.get(self._next_apply_slot)
            if slot is None or not slot.committed or slot.committed_cmd is None:
                break
            if slot.applied:
                self._next_apply_slot += 1
                continue

            cmd = slot.committed_cmd
            if cmd.op == "put":
                assert cmd.value is not None
                self._kv[cmd.key] = cmd.value
                result: str | None = cmd.value
            else:
                result = self._kv.get(cmd.key)

            slot.applied = True
            slot.apply_result = result

            self._trace.log_local(
                EventType.KV_APPLY,
                {
                    "slot": slot.slot_num,
                    "op": cmd.op,
                    "key": cmd.key,
                    "value": cmd.value,
                    "result": result,
                    "client_id": cmd.client_id,
                    "req_id": cmd.req_id,
                },
            )

            if self._on_apply is not None:
                self._on_apply(slot.slot_num, cmd, result)

            self._next_apply_slot += 1
