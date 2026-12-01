"""Configurable asyncio TCP fault-injection proxy and node lifecycle controller.

Routes peer-to-peer messages between :class:`~lamportkv.node.LamportKVNode`
instances and injects reproducible distributed-systems faults while recording
all fault/recovery events to a Lamport-clocked :class:`~lamportkv.trace.TraceLogger`:

- Node crash / kill and restart recovery (preserving port binding and strictly
  monotonic Lamport timestamps across restarts).
- Probabilistic and rule-based message drops.
- Fixed or jittered artificial message delivery delay.
- Message duplication.
- Message reordering (bounded hold-back so later messages overtake).
- Symmetric and asymmetric network partitions (and partition healing).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import signal
from collections.abc import Iterable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lamportkv.clock import LamportClock
from lamportkv.node import LamportKVNode
from lamportkv.trace import EventType, TraceLogger


@dataclass(frozen=True, slots=True)
class DropRule:
    """Deterministic drop rule matching ``(from_node, to_node, msg_type)``.

    Any field set to ``None`` acts as a wildcard.
    """

    from_node: str | None = None
    to_node: str | None = None
    msg_type: str | None = None

    def matches(self, from_node: str, to_node: str, msg_type: str | None) -> bool:
        if self.from_node is not None and self.from_node != from_node:
            return False
        if self.to_node is not None and self.to_node != to_node:
            return False
        if self.msg_type is not None and self.msg_type != msg_type:
            return False
        return True


@dataclass(slots=True)
class FaultConfig:
    """Configuration for network fault injection on :class:`FaultProxy`."""

    drop_rate: float = 0.0
    drop_rules: list[DropRule] = field(default_factory=list)
    duplicate_rate: float = 0.0
    duplicate_delay_ms: float = 10.0
    reorder_rate: float = 0.0
    reorder_delay_ms: float = 25.0
    min_delay_ms: float = 0.0
    max_delay_ms: float = 0.0
    blocked_links: set[tuple[str, str]] = field(default_factory=set)
    seed: int | None = None

    def __post_init__(self) -> None:
        for name, val in (
            ("drop_rate", self.drop_rate),
            ("duplicate_rate", self.duplicate_rate),
            ("reorder_rate", self.reorder_rate),
        ):
            if not (0.0 <= val <= 1.0):
                raise ValueError(f"{name} must be in [0.0, 1.0], got {val}")
        if self.min_delay_ms < 0 or self.max_delay_ms < 0:
            raise ValueError("Delay bounds must be non-negative")
        if self.max_delay_ms < self.min_delay_ms:
            self.max_delay_ms = self.min_delay_ms


@dataclass(slots=True)
class FaultStats:
    """Counters summarizing all intercepted messages and injected faults."""

    intercepted: int = 0
    forwarded: int = 0
    dropped_partition: int = 0
    dropped_rule: int = 0
    dropped_probabilistic: int = 0
    delayed: int = 0
    duplicated: int = 0
    reordered: int = 0
    crashes: int = 0
    restarts: int = 0

    @property
    def total_dropped(self) -> int:
        return (
            self.dropped_partition
            + self.dropped_rule
            + self.dropped_probabilistic
        )

    def to_dict(self) -> dict[str, int]:
        return {
            "intercepted": self.intercepted,
            "forwarded": self.forwarded,
            "dropped_partition": self.dropped_partition,
            "dropped_rule": self.dropped_rule,
            "dropped_probabilistic": self.dropped_probabilistic,
            "total_dropped": self.total_dropped,
            "delayed": self.delayed,
            "duplicated": self.duplicated,
            "reordered": self.reordered,
            "crashes": self.crashes,
            "restarts": self.restarts,
        }


@dataclass(slots=True)
class _ManagedNodeMeta:
    host: str
    port: int
    peer_addrs: dict[str, tuple[str, int]]
    all_node_ids: tuple[str, ...]
    trace_out: Path | None
    last_clock_time: int = 0


class FaultProxy:
    """Asyncio TCP fault-injection proxy and cluster fault controller.

    Peer RPCs sent by nodes configured with ``proxy_addr=proxy.address`` carry
    ``from_node``, ``to_node``, ``target_host``, and ``target_port`` in their
    JSON envelope. The proxy applies :class:`FaultConfig` rules, logs fault
    events with Lamport timestamps, and forwards surviving messages to their
    target replica.
    """

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        config: FaultConfig | None = None,
        trace_out: str | Path | None = None,
        proxy_id: str = "fault-proxy",
    ) -> None:
        self._host = host
        self._port = port
        self._bound_port = port
        self._config = config if config is not None else FaultConfig()
        self._rng = random.Random(self._config.seed)
        self._stats = FaultStats()

        self._clock = LamportClock(proxy_id)
        self._trace = TraceLogger(proxy_id, clock=self._clock, output_path=trace_out)

        self._server: asyncio.Server | None = None
        self._running = False
        self._inbound_writers: set[asyncio.StreamWriter] = set()
        self._conn_tasks: set[asyncio.Task[Any]] = set()
        self._delivery_tasks: set[asyncio.Task[Any]] = set()

        # Optional managed node registry for crash/restart orchestration.
        self._nodes: MutableMapping[str, LamportKVNode] = {}
        self._node_meta: dict[str, _ManagedNodeMeta] = {}

    @property
    def address(self) -> tuple[str, int]:
        return (self._host, self._bound_port)

    @property
    def bound_port(self) -> int:
        return self._bound_port

    @property
    def config(self) -> FaultConfig:
        return self._config

    @property
    def stats(self) -> FaultStats:
        return self._stats

    @property
    def clock(self) -> LamportClock:
        return self._clock

    @property
    def trace(self) -> TraceLogger:
        return self._trace

    # ------------------------------------------------------------------
    # Server lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start listening for proxied peer RPC connections."""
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
            EventType.NODE_START,
            {"role": "fault_proxy", "host": self._host, "port": self._bound_port},
        )

    async def stop(self) -> None:
        """Stop the proxy cleanly without hanging on open peer streams."""
        if not self._running and self._server is None:
            self._trace.close()
            return
        self._running = False

        if self._server is not None:
            self._server.close()

        for writer in list(self._inbound_writers):
            try:
                writer.close()
            except OSError:
                pass

        for task in list(self._delivery_tasks):
            task.cancel()
        if self._delivery_tasks:
            await asyncio.gather(*self._delivery_tasks, return_exceptions=True)
        self._delivery_tasks.clear()

        for task in list(self._conn_tasks):
            task.cancel()
        if self._conn_tasks:
            await asyncio.gather(*self._conn_tasks, return_exceptions=True)
        self._conn_tasks.clear()
        self._inbound_writers.clear()

        if self._server is not None:
            await self._server.wait_closed()
            self._server = None

        self._trace.close()

    # ------------------------------------------------------------------
    # Dynamic fault control API
    # ------------------------------------------------------------------

    def update_config(self, config: FaultConfig) -> None:
        """Replace the active :class:`FaultConfig` and record a fault event."""
        self._config = config
        if config.seed is not None:
            self._rng = random.Random(config.seed)
        self._trace.log_local(
            EventType.FAULT_INJECT,
            {
                "action": "update_config",
                "drop_rate": config.drop_rate,
                "duplicate_rate": config.duplicate_rate,
                "reorder_rate": config.reorder_rate,
                "min_delay_ms": config.min_delay_ms,
                "max_delay_ms": config.max_delay_ms,
                "blocked_links": sorted(list(config.blocked_links)),
            },
        )

    def block_link(self, src: str, dst: str) -> None:
        """Create a one-way (asymmetric) block from ``src`` to ``dst``."""
        self._config.blocked_links.add((src, dst))
        self._trace.log_local(
            EventType.FAULT_INJECT,
            {"action": "block_link", "from": src, "to": dst},
        )

    def unblock_link(self, src: str, dst: str) -> None:
        """Remove a one-way block from ``src`` to ``dst``."""
        self._config.blocked_links.discard((src, dst))
        self._trace.log_local(
            EventType.FAULT_INJECT,
            {"action": "unblock_link", "from": src, "to": dst},
        )

    def partition(self, group_a: Iterable[str], group_b: Iterable[str]) -> None:
        """Create a symmetric network partition blocking traffic between two node sets."""
        set_a = sorted(set(group_a))
        set_b = sorted(set(group_b))
        for a in set_a:
            for b in set_b:
                if a != b:
                    self._config.blocked_links.add((a, b))
                    self._config.blocked_links.add((b, a))
        self._trace.log_local(
            EventType.FAULT_INJECT,
            {"action": "partition_start", "group_a": set_a, "group_b": set_b},
        )

    def isolate_node(self, node_id: str, all_nodes: Iterable[str]) -> None:
        """Symmetrically isolate ``node_id`` from all other nodes."""
        others = [n for n in all_nodes if n != node_id]
        self.partition([node_id], others)

    def heal_partitions(self) -> None:
        """Remove all active network partitions / blocked links."""
        cleared = len(self._config.blocked_links)
        self._config.blocked_links.clear()
        self._trace.log_local(
            EventType.FAULT_INJECT,
            {"action": "partition_heal", "cleared_links": cleared},
        )

    # ------------------------------------------------------------------
    # Managed node crash & restart orchestration
    # ------------------------------------------------------------------

    def register_nodes(
        self,
        nodes: MutableMapping[str, LamportKVNode],
        *,
        trace_paths: Mapping[str, Path] | None = None,
    ) -> None:
        """Register running :class:`LamportKVNode` instances for crash/restart control."""
        self._nodes = nodes
        addr_map = {nid: node.address for nid, node in nodes.items()}
        all_ids = tuple(sorted(nodes.keys()))
        for nid, node in nodes.items():
            trace_path = trace_paths.get(nid) if trace_paths is not None else None
            self._node_meta[nid] = _ManagedNodeMeta(
                host=node.host,
                port=node.bound_port,
                peer_addrs={k: v for k, v in addr_map.items() if k != nid},
                all_node_ids=all_ids,
                trace_out=trace_path,
                last_clock_time=node.clock.time,
            )

    async def crash_node(self, node_id: str) -> None:
        """Simulate crashing/killing ``node_id`` and record the fault window."""
        node = self._nodes.get(node_id)
        if node is None:
            raise KeyError(f"Node {node_id!r} is not registered with FaultProxy")
        meta = self._node_meta[node_id]
        meta.port = node.bound_port

        await node.stop(crash=True)
        meta.last_clock_time = node.clock.time
        self._stats.crashes += 1
        self._trace.log_receive(
            remote_ts=meta.last_clock_time,
            payload={"action": "node_crash", "node_id": node_id, "port": meta.port},
            event_type=EventType.FAULT_INJECT,
        )

    async def restart_node(
        self, node_id: str, *, sync: bool = True
    ) -> LamportKVNode:
        """Restart a previously crashed node on its original port and sync committed log."""
        meta = self._node_meta.get(node_id)
        if meta is None:
            raise KeyError(f"Node {node_id!r} is not registered with FaultProxy")

        existing = self._nodes.get(node_id)
        if existing is not None and existing.is_running:
            return existing

        restart_ev = self._trace.log_local(
            EventType.FAULT_INJECT,
            {"action": "node_restart", "node_id": node_id, "port": meta.port},
        )
        initial_time = max(meta.last_clock_time, restart_ev.lamport_ts)

        recovered = LamportKVNode(
            node_id,
            host=meta.host,
            port=meta.port,
            peers=meta.peer_addrs,
            peer_ids=meta.all_node_ids,
            trace_out=meta.trace_out,
            proxy_addr=self.address,
            initial_clock_time=initial_time,
        )
        await recovered.start(is_recovery=True)
        self._nodes[node_id] = recovered
        self._stats.restarts += 1

        if sync:
            await recovered.sync_from_peers()
        return recovered

    # ------------------------------------------------------------------
    # TCP interception and fault application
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
                except json.JSONDecodeError:
                    continue
                if not isinstance(msg, dict):
                    continue
                self._intercept_message(msg)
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

    def _intercept_message(self, msg: dict[str, Any]) -> None:
        self._stats.intercepted += 1
        from_node = str(msg.get("from_node", ""))
        to_node = str(msg.get("to_node", ""))
        msg_type = msg.get("msg_type") or msg.get("kind")
        msg_type_str = None if msg_type is None else str(msg_type)
        target_host = msg.get("target_host")
        target_port = msg.get("target_port")
        if not target_host or target_port is None:
            return
        target = (str(target_host), int(target_port))

        remote_ts = msg.get("lamport_ts")
        sender_event_id = msg.get("sender_event_id")
        sender_ev_str = str(sender_event_id) if isinstance(sender_event_id, str) else None

        # 1. Partition / blocked-link check
        if (from_node, to_node) in self._config.blocked_links:
            self._stats.dropped_partition += 1
            self._log_intercept(
                EventType.MSG_DROP,
                remote_ts=remote_ts,
                sender_event_id=sender_ev_str,
                payload={
                    "reason": "partition",
                    "from": from_node,
                    "to": to_node,
                    "msg_type": msg_type_str,
                    "slot": msg.get("slot_num"),
                },
            )
            return

        # 2. Deterministic rule-based drop check
        for rule in self._config.drop_rules:
            if rule.matches(from_node, to_node, msg_type_str):
                self._stats.dropped_rule += 1
                self._log_intercept(
                    EventType.MSG_DROP,
                    remote_ts=remote_ts,
                    sender_event_id=sender_ev_str,
                    payload={
                        "reason": "drop_rule",
                        "from": from_node,
                        "to": to_node,
                        "msg_type": msg_type_str,
                        "slot": msg.get("slot_num"),
                    },
                )
                return

        # 3. Probabilistic drop check
        if self._config.drop_rate > 0.0 and self._rng.random() < self._config.drop_rate:
            self._stats.dropped_probabilistic += 1
            self._log_intercept(
                EventType.MSG_DROP,
                remote_ts=remote_ts,
                sender_event_id=sender_ev_str,
                payload={
                    "reason": "probabilistic_drop",
                    "from": from_node,
                    "to": to_node,
                    "msg_type": msg_type_str,
                    "slot": msg.get("slot_num"),
                },
            )
            return

        # Strip proxy routing headers before forwarding.
        clean_msg = {
            k: v for k, v in msg.items() if k not in ("target_host", "target_port")
        }

        # 4. Compute artificial delay (fixed or jittered)
        delay_ms = 0.0
        if self._config.max_delay_ms > 0.0:
            delay_ms = self._rng.uniform(
                self._config.min_delay_ms, self._config.max_delay_ms
            )
            self._stats.delayed += 1
            self._log_intercept(
                EventType.FAULT_INJECT,
                remote_ts=remote_ts,
                sender_event_id=sender_ev_str,
                payload={
                    "action": "delay",
                    "delay_ms": round(delay_ms, 2),
                    "from": from_node,
                    "to": to_node,
                    "msg_type": msg_type_str,
                },
            )

        # 5. Reordering: hold selected message back so later messages overtake it
        if self._config.reorder_rate > 0.0 and self._rng.random() < self._config.reorder_rate:
            extra_ms = self._rng.uniform(
                self._config.reorder_delay_ms * 0.5,
                self._config.reorder_delay_ms * 1.5,
            )
            delay_ms += extra_ms
            self._stats.reordered += 1
            self._log_intercept(
                EventType.FAULT_INJECT,
                remote_ts=remote_ts,
                sender_event_id=sender_ev_str,
                payload={
                    "action": "reorder",
                    "hold_ms": round(extra_ms, 2),
                    "from": from_node,
                    "to": to_node,
                    "msg_type": msg_type_str,
                },
            )

        self._schedule_delivery(target, clean_msg, delay_ms=delay_ms)

        # 6. Duplication: send a second delayed copy of the message
        if self._config.duplicate_rate > 0.0 and self._rng.random() < self._config.duplicate_rate:
            self._stats.duplicated += 1
            dup_delay = delay_ms + self._config.duplicate_delay_ms
            self._log_intercept(
                EventType.FAULT_INJECT,
                remote_ts=remote_ts,
                sender_event_id=sender_ev_str,
                payload={
                    "action": "duplicate",
                    "dup_delay_ms": round(dup_delay, 2),
                    "from": from_node,
                    "to": to_node,
                    "msg_type": msg_type_str,
                },
            )
            self._schedule_delivery(target, clean_msg, delay_ms=dup_delay)

    def _log_intercept(
        self,
        event_type: EventType,
        *,
        remote_ts: Any,
        sender_event_id: str | None,
        payload: dict[str, Any],
    ) -> None:
        if isinstance(remote_ts, int) and remote_ts >= 0:
            self._trace.log_receive(
                remote_ts=remote_ts,
                payload=payload,
                event_type=event_type,
                sender_event_id=sender_event_id,
            )
        else:
            self._trace.log_local(event_type, payload)

    def _schedule_delivery(
        self,
        target: tuple[str, int],
        payload: dict[str, Any],
        *,
        delay_ms: float,
    ) -> None:
        if not self._running:
            return
        task = asyncio.create_task(self._deliver(target, payload, delay_ms=delay_ms))
        self._delivery_tasks.add(task)
        task.add_done_callback(self._delivery_tasks.discard)

    async def _deliver(
        self,
        target: tuple[str, int],
        payload: dict[str, Any],
        *,
        delay_ms: float,
    ) -> None:
        try:
            if delay_ms > 0.0:
                await asyncio.sleep(delay_ms / 1000.0)
            if not self._running:
                return
            encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(target[0], target[1]),
                timeout=1.0,
            )
            try:
                writer.write(encoded)
                await asyncio.wait_for(writer.drain(), timeout=1.0)
                self._stats.forwarded += 1
            finally:
                writer.close()
                await writer.wait_closed()
        except (OSError, asyncio.TimeoutError, asyncio.CancelledError):
            pass


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="experiments.fault_proxy",
        description="Run a standalone LamportKV TCP fault-injection proxy.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind host")
    parser.add_argument("--port", type=int, default=6000, help="Listening TCP port")
    parser.add_argument("--drop-rate", type=float, default=0.0)
    parser.add_argument("--duplicate-rate", type=float, default=0.0)
    parser.add_argument("--reorder-rate", type=float, default=0.0)
    parser.add_argument("--min-delay-ms", type=float, default=0.0)
    parser.add_argument("--max-delay-ms", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--trace-out", default=None)
    return parser


async def _run_proxy_cli(args: argparse.Namespace) -> None:
    cfg = FaultConfig(
        drop_rate=args.drop_rate,
        duplicate_rate=args.duplicate_rate,
        reorder_rate=args.reorder_rate,
        min_delay_ms=args.min_delay_ms,
        max_delay_ms=args.max_delay_ms,
        seed=args.seed,
    )
    proxy = FaultProxy(
        host=args.host,
        port=args.port,
        config=cfg,
        trace_out=args.trace_out,
    )
    stop_ev = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_ev.set)
        except NotImplementedError:
            pass
    await proxy.start()
    print(f"[fault-proxy] listening on {proxy.address[0]}:{proxy.address[1]}", flush=True)
    try:
        await stop_ev.wait()
    finally:
        await proxy.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        asyncio.run(_run_proxy_cli(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
