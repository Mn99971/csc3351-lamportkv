"""Runnable asyncio TCP Multi-Paxos replica node for LamportKV.

Supports starting 3-to-5 nodes in any order over local TCP sockets using
newline-delimited JSON framing, with exponential-backoff peer retries and
optional fault-proxy routing.

Example CLI invocation::

    python3 -m lamportkv.node \\
        --id n1 \\
        --port 9001 \\
        --peers n1=127.0.0.1:9001,n2=127.0.0.1:9002,n3=127.0.0.1:9003 \\
        --trace-out results/n1.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import signal
import time
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lamportkv.clock import LamportClock
from lamportkv.paxos import Ballot, KVCommand, MultiPaxosEngine, PaxosMessage
from lamportkv.trace import EventType, TraceLogger


def parse_host_port(addr: str) -> tuple[str, int]:
    """Parse ``'host:port'`` into ``(host, port)``."""
    host, sep, port_str = addr.rpartition(":")
    if not sep or not host:
        raise ValueError(f"Expected 'host:port', got {addr!r}")
    port = int(port_str)
    if not (0 <= port <= 65535):
        raise ValueError(f"Port out of range: {port}")
    return host, port


def parse_peers(
    peers_str: str,
    *,
    exclude_id: str | None = None,
) -> dict[str, tuple[str, int]]:
    """Parse ``'n1=127.0.0.1:9001,n2=127.0.0.1:9002'`` into a peer address map.

    If ``exclude_id`` matches an entry in ``peers_str``, it is omitted so the
    same ``--peers`` argument can be passed identically to every node.
    """
    peers: dict[str, tuple[str, int]] = {}
    if not peers_str.strip():
        return peers
    for raw_item in peers_str.split(","):
        item = raw_item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"Expected 'node_id=host:port', got {item!r}")
        node_id, addr = item.split("=", 1)
        node_id = node_id.strip()
        if not node_id:
            raise ValueError(f"Empty node_id in peer spec {item!r}")
        if exclude_id is not None and node_id == exclude_id:
            continue
        peers[node_id] = parse_host_port(addr.strip())
    return peers


class LamportKVNode:
    """Asynchronous TCP Multi-Paxos replica node.

    Args:
        node_id: Unique replica identifier (e.g., ``"n1"``).
        host: Bind address for the TCP server (default ``"127.0.0.1"``).
        port: Listening TCP port (``0`` selects an ephemeral OS port).
        peers: Mapping of ``peer_id -> (host, port)``. May optionally include
            ``node_id`` itself (automatically excluded).
        peer_ids: Optional explicit list of peer IDs when addresses will be
            populated after binding ephemeral ports via
            :meth:`set_peer_addresses`.
        trace_out: Optional path to write this node's JSONL trace.
        proxy_addr: Optional ``(host, port)`` of a fault-injection proxy.
        leader_id: Optional initial preferred leader ID (defaults to the
            lexicographically smallest node ID in the cluster).
        connect_retries: Number of retry attempts with backoff when dialing a
            peer that is starting up or temporarily unavailable.
    """

    def __init__(
        self,
        node_id: str,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        peers: Mapping[str, tuple[str, int]] | None = None,
        peer_ids: Iterable[str] | None = None,
        trace_out: str | Path | None = None,
        proxy_addr: tuple[str, int] | None = None,
        leader_id: str | None = None,
        connect_retries: int = 4,
        initial_clock_time: int = 0,
    ) -> None:
        self._node_id = node_id
        self._host = host
        self._port = port
        self._proxy_addr = proxy_addr
        self._connect_retries = connect_retries

        self._peer_addrs: dict[str, tuple[str, int]] = {}
        if peers is not None:
            for pid, addr in peers.items():
                if pid != node_id:
                    self._peer_addrs[pid] = addr

        known_peer_ids = set(self._peer_addrs.keys())
        if peer_ids is not None:
            known_peer_ids.update(pid for pid in peer_ids if pid and pid != node_id)

        self._clock = LamportClock(node_id, initial_time=initial_clock_time)
        self._trace = TraceLogger(node_id, clock=self._clock, output_path=trace_out)
        self._engine = MultiPaxosEngine(
            node_id,
            peer_ids=known_peer_ids,
            trace_logger=self._trace,
            on_apply=self._on_slot_applied,
            on_nack=self._on_slot_nack,
        )

        self._leader_id: str = leader_id or self._engine.all_nodes[0]

        self._server: asyncio.Server | None = None
        self._bound_port: int = port
        self._running: bool = False

        self._propose_lock = asyncio.Lock()
        self._peer_locks: dict[str, asyncio.Lock] = {}
        self._peer_writers: dict[str, asyncio.StreamWriter] = {}
        self._inbound_writers: set[asyncio.StreamWriter] = set()
        self._conn_tasks: set[asyncio.Task[Any]] = set()
        self._bg_tasks: set[asyncio.Task[Any]] = set()

        # Waiters notified when a specific slot is applied or nacked.
        self._slot_waiters: dict[int, list[asyncio.Future[tuple[KVCommand, str | None]]]] = {}
        self._nack_events: dict[int, asyncio.Event] = {}
        # Cache of applied (client_id, req_id) -> (slot_num, result)
        self._applied_requests: dict[tuple[str, str], tuple[int, str | None]] = {}

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def host(self) -> str:
        return self._host

    @property
    def bound_port(self) -> int:
        """Return the actual TCP port bound by this node."""
        return self._bound_port

    @property
    def address(self) -> tuple[str, int]:
        return (self._host, self._bound_port)

    @property
    def leader_id(self) -> str:
        return self._leader_id

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def clock(self) -> LamportClock:
        return self._clock

    @property
    def engine(self) -> MultiPaxosEngine:
        return self._engine

    @property
    def trace(self) -> TraceLogger:
        return self._trace

    def set_peer_addresses(self, peers: Mapping[str, tuple[str, int]]) -> None:
        """Update peer TCP addresses (useful after binding ephemeral ports)."""
        for pid, addr in peers.items():
            if pid != self._node_id:
                self._peer_addrs[pid] = addr

    async def start(self, *, is_recovery: bool = False) -> None:
        """Start the asyncio TCP server and record ``NODE_START`` or ``NODE_RECOVER``."""
        if self._running:
            return
        self._server = await asyncio.start_server(
            self._handle_connection,
            host=self._host,
            port=self._port,
        )
        sockets = self._server.sockets
        if sockets:
            self._bound_port = int(sockets[0].getsockname()[1])
        self._running = True
        self._trace.log_local(
            EventType.NODE_RECOVER if is_recovery else EventType.NODE_START,
            {
                "host": self._host,
                "port": self._bound_port,
                "peers": sorted(self._engine.peer_ids),
                "leader_id": self._leader_id,
            },
        )

    async def sync_from_peers(self) -> None:
        """Request committed log slots from all peers to catch up after restart/partition."""
        if not self._running:
            return
        ev = self._trace.log_send(
            {
                "sync_from_slot": self._engine.next_apply_slot,
                "peers": sorted(self._engine.peer_ids),
            },
            event_type=EventType.MSG_SEND,
        )
        payload = {
            "kind": "sync_request",
            "from_node": self._node_id,
            "from_slot": self._engine.next_apply_slot,
            "lamport_ts": ev.lamport_ts,
            "sender_event_id": ev.event_id,
        }
        for peer_id in self._engine.peer_ids:
            self._spawn(self._send_to_peer(peer_id, payload))

    async def stop(self, *, crash: bool = False) -> None:
        """Shut down the TCP server, connections, and trace logger.

        Args:
            crash: If ``True``, records a ``NODE_CRASH`` event before closing.
        """
        if not self._running and self._server is None:
            self._trace.close()
            return
        if crash:
            self._trace.log_local(
                EventType.NODE_CRASH,
                {
                    "host": self._host,
                    "port": self._bound_port,
                    "applied_slots": self._engine.next_apply_slot - 1,
                },
            )
        self._running = False

        # Cancel pending proposal waiters.
        for waiters in self._slot_waiters.values():
            for fut in waiters:
                if not fut.done():
                    fut.cancel()
        self._slot_waiters.clear()

        # Cancel background send tasks.
        for task in list(self._bg_tasks):
            task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()

        # Stop accepting new connections and close all active inbound streams
        # so Python 3.12+ server.wait_closed() cannot block on idle peer sockets.
        if self._server is not None:
            self._server.close()

        for writer in list(self._inbound_writers):
            try:
                writer.close()
            except OSError:
                pass
        for task in list(self._conn_tasks):
            task.cancel()
        if self._conn_tasks:
            await asyncio.gather(*self._conn_tasks, return_exceptions=True)
        self._conn_tasks.clear()
        self._inbound_writers.clear()

        # Close outbound peer connections.
        for writer in list(self._peer_writers.values()):
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass
        self._peer_writers.clear()

        # Wait for listening TCP server shutdown.
        if self._server is not None:
            await self._server.wait_closed()
            self._server = None

        self._trace.close()

    async def serve_forever(self) -> None:
        """Start the node (if needed) and serve until cancelled."""
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    # ------------------------------------------------------------------
    # Multi-Paxos proposal orchestration
    # ------------------------------------------------------------------

    async def propose_command(
        self,
        command: KVCommand,
        *,
        timeout: float = 5.0,
        round_timeout: float = 0.35,
    ) -> tuple[int, str | None]:
        """Replicate ``command`` through Multi-Paxos and return ``(slot, result)``."""
        req_key = (command.client_id, command.req_id)
        if command.req_id and req_key in self._applied_requests:
            return self._applied_requests[req_key]

        deadline = time.monotonic() + timeout
        async with self._propose_lock:
            if command.req_id and req_key in self._applied_requests:
                return self._applied_requests[req_key]

            while time.monotonic() < deadline:
                if command.req_id and req_key in self._applied_requests:
                    return self._applied_requests[req_key]
                if not self._running:
                    raise RuntimeError(f"Node {self._node_id} stopped during proposal")

                slot_num = self._engine.next_uncommitted_slot()
                waiter: asyncio.Future[tuple[KVCommand, str | None]] = (
                    asyncio.get_running_loop().create_future()
                )
                self._slot_waiters.setdefault(slot_num, []).append(waiter)
                nack_event = asyncio.Event()
                self._nack_events[slot_num] = nack_event

                outbound = self._engine.start_proposal(slot_num, command)
                self._dispatch_messages(outbound)

                # Slot might have already committed & applied locally (e.g. N=1).
                slot_state = self._engine.get_slot(slot_num)
                if slot_state.applied and slot_state.committed_cmd is not None:
                    self._remove_waiter(slot_num, waiter)
                    if slot_state.committed_cmd == command:
                        return slot_num, slot_state.apply_result
                    continue

                remaining = max(0.01, deadline - time.monotonic())
                wait_slice = min(round_timeout, remaining)

                waiter_task = asyncio.ensure_future(waiter)
                nack_task = asyncio.ensure_future(nack_event.wait())
                try:
                    done, pending = await asyncio.wait(
                        {waiter_task, nack_task},
                        timeout=wait_slice,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for p in pending:
                        p.cancel()
                    if waiter_task in done and not waiter_task.cancelled():
                        applied_cmd, result = waiter_task.result()
                        if applied_cmd == command:
                            return slot_num, result
                        # Another command won this slot; retry on the next free slot.
                        continue
                finally:
                    self._remove_waiter(slot_num, waiter)
                    self._nack_events.pop(slot_num, None)

                if command.req_id and req_key in self._applied_requests:
                    return self._applied_requests[req_key]

                # Back off slightly with jitter on Nack or timeout before retrying.
                backoff = min(0.05, max(0.01, deadline - time.monotonic()))
                await asyncio.sleep(random.uniform(0.005, backoff))

            if command.req_id and req_key in self._applied_requests:
                return self._applied_requests[req_key]

        raise TimeoutError(
            f"Node {self._node_id} timed out proposing {command.op}({command.key!r}) "
            f"after {timeout:.2f}s"
        )

    def _remove_waiter(
        self,
        slot_num: int,
        waiter: asyncio.Future[tuple[KVCommand, str | None]],
    ) -> None:
        waiters = self._slot_waiters.get(slot_num)
        if waiters and waiter in waiters:
            waiters.remove(waiter)
            if not waiters:
                self._slot_waiters.pop(slot_num, None)

    def _on_slot_applied(
        self, slot_num: int, command: KVCommand, result: str | None
    ) -> None:
        if command.req_id:
            self._applied_requests[(command.client_id, command.req_id)] = (
                slot_num,
                result,
            )
        waiters = self._slot_waiters.pop(slot_num, [])
        for fut in waiters:
            if not fut.done():
                fut.set_result((command, result))

    def _on_slot_nack(
        self, slot_num: int, _rejected: Ballot, _higher: Ballot
    ) -> None:
        ev = self._nack_events.get(slot_num)
        if ev is not None:
            ev.set()

    # ------------------------------------------------------------------
    # TCP connection & RPC handling
    # ------------------------------------------------------------------

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._conn_tasks.add(task)
        self._inbound_writers.add(writer)
        try:
            while self._running:
                raw_line = await reader.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8").strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError as exc:
                    await self._write_json(
                        writer, {"ok": False, "error": f"invalid_json: {exc}"}
                    )
                    continue

                if not isinstance(msg, dict):
                    await self._write_json(
                        writer, {"ok": False, "error": "message must be a JSON object"}
                    )
                    continue

                kind = msg.get("kind")
                if kind == "paxos":
                    paxos_msg = PaxosMessage.from_dict(msg)
                    if paxos_msg.msg_type == "decide":
                        self._leader_id = paxos_msg.from_node
                    replies = self._engine.handle_message(paxos_msg)
                    if replies:
                        self._dispatch_messages(replies)
                elif kind == "client_req" or "op" in msg:
                    response = await self._handle_client_request(msg)
                    await self._write_json(writer, response)
                elif kind == "status":
                    await self._write_json(writer, self._build_status())
                elif kind == "sync_request":
                    from_node = str(msg.get("from_node", ""))
                    from_slot = int(msg.get("from_slot", 1))
                    remote_ts = msg.get("lamport_ts")
                    sender_event_id = msg.get("sender_event_id")
                    if isinstance(remote_ts, int) and remote_ts >= 0:
                        self._trace.log_receive(
                            remote_ts=remote_ts,
                            payload={
                                "sync_request_from": from_node,
                                "from_slot": from_slot,
                            },
                            event_type=EventType.MSG_RECV,
                            sender_event_id=(
                                str(sender_event_id)
                                if isinstance(sender_event_id, str)
                                else None
                            ),
                        )
                    if from_node and from_node in self._peer_addrs:
                        replies = []
                        for entry in self._engine.committed_log():
                            if entry.slot_num >= from_slot:
                                decide_msg = self._engine.build_decide_message(
                                    entry.slot_num, from_node
                                )
                                if decide_msg is not None:
                                    replies.append(decide_msg)
                        if replies:
                            self._dispatch_messages(replies)
                else:
                    await self._write_json(
                        writer, {"ok": False, "error": f"unknown_kind: {kind!r}"}
                    )
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        except asyncio.CancelledError:
            pass
        finally:
            self._inbound_writers.discard(writer)
            if task is not None:
                self._conn_tasks.discard(task)
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass

    async def _handle_client_request(self, msg: dict[str, Any]) -> dict[str, Any]:
        remote_ts = msg.get("lamport_ts")
        if (
            isinstance(remote_ts, int)
            and not isinstance(remote_ts, bool)
            and remote_ts >= 0
        ):
            self._trace.log_receive(
                remote_ts=remote_ts,
                payload={
                    "op": msg.get("op"),
                    "key": msg.get("key"),
                    "client_id": msg.get("client_id", ""),
                    "req_id": msg.get("req_id", ""),
                },
                event_type=EventType.CLIENT_INVOKE,
            )
        else:
            self._trace.log_local(
                EventType.CLIENT_INVOKE,
                {
                    "op": msg.get("op"),
                    "key": msg.get("key"),
                    "client_id": msg.get("client_id", ""),
                    "req_id": msg.get("req_id", ""),
                },
            )

        def _client_error_ts(err: str) -> int:
            if self._running:
                ev = self._trace.log_send(
                    {
                        "ok": False,
                        "error": err,
                        "op": msg.get("op"),
                        "key": msg.get("key"),
                        "client_id": msg.get("client_id", ""),
                        "req_id": msg.get("req_id", ""),
                    },
                    event_type=EventType.CLIENT_RESPONSE,
                )
                return ev.lamport_ts
            return self._clock.send_event()

        allow_non_leader = bool(msg.get("allow_non_leader", False))
        if self._leader_id != self._node_id and not allow_non_leader:
            leader_addr = self._peer_addrs.get(self._leader_id)
            resp_ts = _client_error_ts("not_leader")
            return {
                "ok": False,
                "value": None,
                "slot": None,
                "node_id": self._node_id,
                "leader_id": self._leader_id,
                "leader_addr": (
                    f"{leader_addr[0]}:{leader_addr[1]}" if leader_addr else None
                ),
                "lamport_ts": resp_ts,
                "error": "not_leader",
            }

        if allow_non_leader and self._leader_id != self._node_id:
            self._leader_id = self._node_id

        try:
            cmd = KVCommand(
                op=msg["op"],
                key=str(msg["key"]),
                value=None if msg.get("value") is None else str(msg["value"]),
                client_id=str(msg.get("client_id", "")),
                req_id=str(msg.get("req_id", "")),
            )
        except (KeyError, ValueError) as exc:
            err_msg = f"invalid_command: {exc}"
            resp_ts = _client_error_ts(err_msg)
            return {
                "ok": False,
                "value": None,
                "slot": None,
                "node_id": self._node_id,
                "leader_id": self._leader_id,
                "lamport_ts": resp_ts,
                "error": err_msg,
            }

        timeout = float(msg.get("timeout", 5.0))
        try:
            slot_num, result = await self.propose_command(cmd, timeout=timeout)
        except Exception as exc:
            err_msg = str(exc)
            resp_ts = _client_error_ts(err_msg)
            return {
                "ok": False,
                "value": None,
                "slot": None,
                "node_id": self._node_id,
                "leader_id": self._leader_id,
                "lamport_ts": resp_ts,
                "error": err_msg,
            }

        resp_ev = self._trace.log_send(
            {
                "slot": slot_num,
                "op": cmd.op,
                "key": cmd.key,
                "result": result,
                "client_id": cmd.client_id,
                "req_id": cmd.req_id,
            },
            event_type=EventType.CLIENT_RESPONSE,
        )
        return {
            "ok": True,
            "value": result,
            "slot": slot_num,
            "node_id": self._node_id,
            "leader_id": self._leader_id,
            "lamport_ts": resp_ev.lamport_ts,
            "error": None,
        }

    def _build_status(self) -> dict[str, Any]:
        return {
            "ok": True,
            "node_id": self._node_id,
            "leader_id": self._leader_id,
            "host": self._host,
            "port": self._bound_port,
            "next_apply_slot": self._engine.next_apply_slot,
            "committed_slots": len(self._engine.committed_log()),
            "kv": self._engine.kv_snapshot,
            "lamport_ts": self._clock.time,
        }

    # ------------------------------------------------------------------
    # Outbound peer transport with retry/backoff
    # ------------------------------------------------------------------

    def _dispatch_messages(self, messages: Sequence[PaxosMessage]) -> None:
        for msg in messages:
            if msg.to_node is None:
                for peer_id in self._engine.peer_ids:
                    self._spawn(self._send_to_peer(peer_id, msg.to_dict()))
            elif msg.to_node != self._node_id:
                self._spawn(self._send_to_peer(msg.to_node, msg.to_dict()))

    def _spawn(self, coro: Any) -> None:
        if not self._running:
            coro.close()
            return
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _send_to_peer(self, peer_id: str, payload: dict[str, Any]) -> None:
        target = self._peer_addrs.get(peer_id)
        if target is None:
            return

        if self._proxy_addr is not None:
            dial_host, dial_port = self._proxy_addr
            wire_payload = dict(payload)
            wire_payload["target_host"] = target[0]
            wire_payload["target_port"] = target[1]
            wire_payload["to_node"] = peer_id
        else:
            dial_host, dial_port = target
            wire_payload = payload

        encoded = (json.dumps(wire_payload, separators=(",", ":")) + "\n").encode("utf-8")
        lock = self._peer_locks.setdefault(peer_id, asyncio.Lock())

        backoff = 0.02
        async with lock:
            for attempt in range(self._connect_retries):
                if not self._running:
                    return
                writer = self._peer_writers.get(peer_id)
                try:
                    if writer is None or writer.is_closing():
                        _, writer = await asyncio.wait_for(
                            asyncio.open_connection(dial_host, dial_port),
                            timeout=1.0,
                        )
                        self._peer_writers[peer_id] = writer
                    writer.write(encoded)
                    await asyncio.wait_for(writer.drain(), timeout=1.0)
                    return
                except (OSError, asyncio.TimeoutError):
                    if writer is not None:
                        try:
                            writer.close()
                        except OSError:
                            pass
                        self._peer_writers.pop(peer_id, None)
                    if attempt + 1 < self._connect_retries and self._running:
                        await asyncio.sleep(backoff)
                        backoff = min(backoff * 2.0, 0.25)

    @staticmethod
    async def _write_json(writer: asyncio.StreamWriter, data: dict[str, Any]) -> None:
        encoded = (json.dumps(data, separators=(",", ":")) + "\n").encode("utf-8")
        writer.write(encoded)
        await writer.drain()


def build_arg_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for a LamportKV node."""
    parser = argparse.ArgumentParser(
        prog="lamportkv.node",
        description="Run a LamportKV Multi-Paxos replica node over asyncio TCP.",
    )
    parser.add_argument("--id", required=True, dest="node_id", help="Unique node ID (e.g. n1)")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", required=True, type=int, help="Listening TCP port")
    parser.add_argument(
        "--peers",
        default="",
        help="Comma-separated peer map: n1=127.0.0.1:9001,n2=127.0.0.1:9002,...",
    )
    parser.add_argument(
        "--trace-out",
        default=None,
        help="Output path for this node's JSONL Lamport trace",
    )
    parser.add_argument(
        "--proxy",
        default=None,
        help="Optional fault-injection proxy host:port to route peer RPCs through",
    )
    parser.add_argument(
        "--leader",
        default=None,
        help="Optional initial preferred leader ID (defaults to lowest node ID)",
    )
    return parser


async def _run_node_cli(args: argparse.Namespace) -> None:
    peers = parse_peers(args.peers, exclude_id=args.node_id)
    proxy_addr = parse_host_port(args.proxy) if args.proxy else None
    node = LamportKVNode(
        node_id=args.node_id,
        host=args.host,
        port=args.port,
        peers=peers,
        trace_out=args.trace_out,
        proxy_addr=proxy_addr,
        leader_id=args.leader,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await node.start()
    print(
        f"[{node.node_id}] listening on {node.host}:{node.bound_port} "
        f"(peers={sorted(peers.keys())}, leader={node.leader_id})",
        flush=True,
    )
    try:
        await stop_event.wait()
    finally:
        await node.stop()


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for running a LamportKV node process."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        asyncio.run(_run_node_cli(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
