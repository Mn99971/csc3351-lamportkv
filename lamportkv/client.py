"""Client driver, operation-history recorder, and runnable smoke test for LamportKV.

Supports issuing linearizable ``put(key, val)`` and ``get(key)`` operations
against a 3-to-5 node cluster over asyncio TCP, with automatic leader redirect
and peer failover retry.

Run the built-in 3-node local cluster smoke test::

    python3 -m lamportkv.client

Or talk to an already-running cluster::

    python3 -m lamportkv.client \\
        --nodes 127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003 \\
        --put alpha=1 --put beta=2 --get alpha --get beta
"""

from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from lamportkv.clock import LamportClock
from lamportkv.node import LamportKVNode, parse_host_port
from lamportkv.trace import merge_traces, verify_clock_condition


@dataclass(frozen=True, slots=True)
class OperationRecord:
    """Client-side invocation/response record for history & latency analysis."""

    client_id: str
    req_id: str
    op: Literal["put", "get"]
    key: str
    value: str | None
    result: str | None
    ok: bool
    invoke_time_ns: int
    response_time_ns: int
    invoke_lamport_ts: int
    response_lamport_ts: int
    slot: int | None = None
    target_node: str | None = None
    error: str | None = None

    @property
    def latency_ms(self) -> float:
        """Return end-to-end operation latency in milliseconds."""
        return (self.response_time_ns - self.invoke_time_ns) / 1_000_000.0

    def to_dict(self) -> dict[str, Any]:
        """Serialize record to a JSON-compatible dictionary."""
        return {
            "client_id": self.client_id,
            "req_id": self.req_id,
            "op": self.op,
            "key": self.key,
            "value": self.value,
            "result": self.result,
            "ok": self.ok,
            "slot": self.slot,
            "target_node": self.target_node,
            "error": self.error,
            "invoke_time_ns": self.invoke_time_ns,
            "response_time_ns": self.response_time_ns,
            "invoke_lamport_ts": self.invoke_lamport_ts,
            "response_lamport_ts": self.response_lamport_ts,
            "latency_ms": round(self.latency_ms, 3),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OperationRecord:
        """Deserialize an :class:`OperationRecord` from a dictionary."""
        return cls(
            client_id=str(data["client_id"]),
            req_id=str(data["req_id"]),
            op=data["op"],
            key=str(data["key"]),
            value=None if data.get("value") is None else str(data["value"]),
            result=None if data.get("result") is None else str(data["result"]),
            ok=bool(data["ok"]),
            invoke_time_ns=int(data["invoke_time_ns"]),
            response_time_ns=int(data["response_time_ns"]),
            invoke_lamport_ts=int(data["invoke_lamport_ts"]),
            response_lamport_ts=int(data["response_lamport_ts"]),
            slot=None if data.get("slot") is None else int(data["slot"]),
            target_node=(
                None if data.get("target_node") is None else str(data["target_node"])
            ),
            error=None if data.get("error") is None else str(data["error"]),
        )


def _normalize_addresses(
    nodes: Sequence[str | tuple[str, int]] | Mapping[str, tuple[str, int]],
) -> list[tuple[str, int]]:
    if isinstance(nodes, Mapping):
        addrs = list(nodes.values())
    else:
        addrs = [
            parse_host_port(item) if isinstance(item, str) else (item[0], int(item[1]))
            for item in nodes
        ]
    if not addrs:
        raise ValueError("LamportKVClient requires at least one node address")
    return addrs


class LamportKVClient:
    """Async client driver for LamportKV with leader redirect and peer failover.

    Args:
        nodes: One or more replica TCP addresses (``"host:port"`` strings,
            ``(host, port)`` tuples, or a ``node_id -> (host, port)`` mapping).
        client_id: Unique identifier for this client.
        timeout: Per-RPC socket timeout in seconds.
        max_rounds: Maximum full passes over candidate nodes before failing.
    """

    def __init__(
        self,
        nodes: Sequence[str | tuple[str, int]] | Mapping[str, tuple[str, int]],
        *,
        client_id: str = "client-1",
        timeout: float = 5.0,
        max_rounds: int = 2,
    ) -> None:
        self._addrs: list[tuple[str, int]] = _normalize_addresses(nodes)
        self._client_id = client_id
        self._timeout = timeout
        self._max_rounds = max(1, max_rounds)

        self._clock = LamportClock(client_id)
        self._preferred_addr: tuple[str, int] | None = self._addrs[0]
        self._seq: int = 0
        self._history: list[OperationRecord] = []

    @property
    def client_id(self) -> str:
        return self._client_id

    @property
    def clock(self) -> LamportClock:
        return self._clock

    @property
    def history(self) -> tuple[OperationRecord, ...]:
        """Return an immutable snapshot of recorded client operations."""
        return tuple(self._history)

    async def put(self, key: str, value: str) -> OperationRecord:
        """Execute a replicated ``put(key, value)`` operation."""
        return await self._execute("put", key, value)

    async def get(self, key: str) -> OperationRecord:
        """Execute a linearizable ``get(key)`` operation."""
        return await self._execute("get", key, None)

    async def get_status(self, addr: str | tuple[str, int]) -> dict[str, Any]:
        """Fetch diagnostic status JSON from a specific replica node."""
        target = parse_host_port(addr) if isinstance(addr, str) else addr
        return await self._rpc(target, {"kind": "status"})

    def export_history_jsonl(self, path: str | Path) -> Path:
        """Write recorded client :class:`OperationRecord` entries to JSONL."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("w", encoding="utf-8") as fh:
            for record in self._history:
                fh.write(
                    json.dumps(record.to_dict(), sort_keys=True, separators=(",", ":"))
                    + "\n"
                )
        return target

    async def _execute(
        self, op: Literal["put", "get"], key: str, value: str | None
    ) -> OperationRecord:
        self._seq += 1
        req_id = f"{self._client_id}-{self._seq}"
        invoke_ts: int | None = None
        invoke_ns = time.time_ns()

        last_error: str | None = None
        allow_non_leader = False

        for round_idx in range(self._max_rounds):
            candidates = self._candidate_order()
            idx = 0
            visited_hints: set[tuple[str, int]] = set()

            while idx < len(candidates):
                addr = candidates[idx]
                idx += 1
                send_ts = self._clock.send_event()
                if invoke_ts is None:
                    invoke_ts = send_ts
                payload = {
                    "kind": "client_req",
                    "op": op,
                    "key": key,
                    "value": value,
                    "client_id": self._client_id,
                    "req_id": req_id,
                    "lamport_ts": send_ts,
                    "allow_non_leader": allow_non_leader,
                    "timeout": self._timeout,
                }
                try:
                    resp = await self._rpc(addr, payload)
                except (OSError, asyncio.TimeoutError, ValueError) as exc:
                    last_error = f"{addr[0]}:{addr[1]}: {exc}"
                    if self._preferred_addr == addr:
                        self._preferred_addr = None
                    # If a node (especially the leader) is unreachable, permit a
                    # surviving peer to take over as proposer.
                    allow_non_leader = True
                    continue

                resp_remote_ts = resp.get("lamport_ts")
                resp_ts = (
                    self._clock.on_receive(int(resp_remote_ts))
                    if isinstance(resp_remote_ts, int)
                    and not isinstance(resp_remote_ts, bool)
                    and resp_remote_ts >= 0
                    else self._clock.tick()
                )
                if resp.get("ok"):
                    self._preferred_addr = addr
                    record = OperationRecord(
                        client_id=self._client_id,
                        req_id=req_id,
                        op=op,
                        key=key,
                        value=value,
                        result=resp.get("value"),
                        ok=True,
                        slot=resp.get("slot"),
                        target_node=resp.get("node_id"),
                        error=None,
                        invoke_time_ns=invoke_ns,
                        response_time_ns=time.time_ns(),
                        invoke_lamport_ts=invoke_ts,
                        response_lamport_ts=resp_ts,
                    )
                    self._history.append(record)
                    return record

                err = str(resp.get("error", "unknown_error"))
                last_error = err

                if err == "not_leader":
                    leader_addr_str = resp.get("leader_addr")
                    if isinstance(leader_addr_str, str) and leader_addr_str:
                        try:
                            hint = parse_host_port(leader_addr_str)
                        except ValueError:
                            hint = None
                        if hint is not None and hint not in visited_hints:
                            visited_hints.add(hint)
                            self._preferred_addr = hint
                            # Try the hinted leader next; if it fails, allow failover.
                            candidates.insert(idx, hint)
                            continue
                    # Hinted leader already failed/missing; allow next peer to propose.
                    allow_non_leader = True
                else:
                    allow_non_leader = True

            if round_idx + 1 < self._max_rounds:
                allow_non_leader = True
                await asyncio.sleep(0.05)

        fail_ts = self._clock.tick()
        record = OperationRecord(
            client_id=self._client_id,
            req_id=req_id,
            op=op,
            key=key,
            value=value,
            result=None,
            ok=False,
            slot=None,
            target_node=None,
            error=last_error or "all_nodes_failed",
            invoke_time_ns=invoke_ns,
            response_time_ns=time.time_ns(),
            invoke_lamport_ts=invoke_ts if invoke_ts is not None else fail_ts,
            response_lamport_ts=fail_ts,
        )
        self._history.append(record)
        return record

    def _candidate_order(self) -> list[tuple[str, int]]:
        ordered: list[tuple[str, int]] = []
        if self._preferred_addr is not None:
            ordered.append(self._preferred_addr)
        for addr in self._addrs:
            if addr not in ordered:
                ordered.append(addr)
        return ordered

    async def _rpc(
        self, addr: tuple[str, int], payload: dict[str, Any]
    ) -> dict[str, Any]:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(addr[0], addr[1]),
            timeout=self._timeout,
        )
        try:
            encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
            writer.write(encoded)
            await asyncio.wait_for(writer.drain(), timeout=self._timeout)
            raw_line = await asyncio.wait_for(reader.readline(), timeout=self._timeout)
            if not raw_line:
                raise ConnectionResetError("connection closed before response")
            data = json.loads(raw_line.decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("expected JSON object response")
            return data
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass


# ----------------------------------------------------------------------
# Runnable CLI & Built-in 3-Node Local Cluster Smoke Test
# ----------------------------------------------------------------------


async def run_local_smoke_test(trace_dir: Path | None = None) -> int:
    """Spin up a 3-node TCP cluster on ephemeral ports, run sample ops, and verify traces."""
    node_ids = ("n1", "n2", "n3")
    temp_ctx = tempfile.TemporaryDirectory() if trace_dir is None else None
    base_dir = Path(temp_ctx.name) if temp_ctx is not None else trace_dir
    assert base_dir is not None
    base_dir.mkdir(parents=True, exist_ok=True)

    trace_paths = [base_dir / f"{nid}.jsonl" for nid in node_ids]
    for path in trace_paths:
        if path.exists():
            path.unlink()

    nodes = [
        LamportKVNode(
            nid,
            host="127.0.0.1",
            port=0,
            peer_ids=node_ids,
            trace_out=trace_paths[i],
        )
        for i, nid in enumerate(node_ids)
    ]

    try:
        for node in nodes:
            await node.start()
        addr_map = {node.node_id: node.address for node in nodes}
        for node in nodes:
            node.set_peer_addresses(addr_map)

        print("Started local 3-node LamportKV cluster:")
        for node in nodes:
            print(f"  {node.node_id} -> {node.host}:{node.bound_port}")

        # Start client pointing at follower n2 first to verify leader redirect.
        client = LamportKVClient(
            [addr_map["n2"], addr_map["n3"], addr_map["n1"]],
            client_id="smoke-client",
        )

        ops = [
            await client.put("course", "CSC3351"),
            await client.put("protocol", "Multi-Paxos"),
            await client.get("course"),
            await client.put("course", "CSC3351-Honors"),
            await client.get("course"),
            await client.get("missing-key"),
        ]

        print("\nClient operations:")
        for rec in ops:
            print(
                f"  [{rec.req_id}] {rec.op}({rec.key!r}"
                + (f", {rec.value!r}" if rec.op == "put" else "")
                + f") -> ok={rec.ok} value={rec.result!r} slot={rec.slot} "
                + f"node={rec.target_node} latency={rec.latency_ms:.2f}ms"
            )

        # Allow final Decide broadcasts to reach all followers before inspection.
        await asyncio.sleep(0.1)

        print("\nNode KV snapshots:")
        snapshots = [node.engine.kv_snapshot for node in nodes]
        for node, snap in zip(nodes, snapshots):
            print(
                f"  {node.node_id}: applied_slots={node.engine.next_apply_slot - 1}, "
                f"kv={snap}"
            )
    finally:
        for node in nodes:
            await node.stop()

    merged = merge_traces(trace_paths)
    violations = verify_clock_condition(merged, strict_deps=True)
    print(
        f"\nMerged traces: {len(merged)} events across {len(trace_paths)} nodes; "
        f"clock condition violations={len(violations)}"
    )

    converged = all(snap == snapshots[0] for snap in snapshots)
    all_ok = all(rec.ok for rec in ops)

    if temp_ctx is not None:
        temp_ctx.cleanup()

    if not (converged and all_ok and not violations):
        print("SMOKE TEST FAILED")
        return 1
    print("SMOKE TEST PASSED")
    return 0


async def run_remote_cli(
    nodes_arg: str,
    puts: Sequence[str],
    gets: Sequence[str],
    client_id: str,
) -> int:
    """Issue put/get operations against an existing cluster."""
    addrs = [item.strip() for item in nodes_arg.split(",") if item.strip()]
    client = LamportKVClient(addrs, client_id=client_id)

    if not puts and not gets:
        puts = ["k1=v1", "k2=v2"]
        gets = ["k1", "k2"]

    records: list[OperationRecord] = []
    for spec in puts:
        if "=" not in spec:
            raise ValueError(f"--put expects key=value, got {spec!r}")
        k, v = spec.split("=", 1)
        records.append(await client.put(k, v))
    for k in gets:
        records.append(await client.get(k))

    for rec in records:
        print(json.dumps(rec.to_dict(), sort_keys=True))

    return 0 if all(r.ok for r in records) else 1


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lamportkv.client",
        description="LamportKV client driver and local 3-node cluster smoke test.",
    )
    parser.add_argument(
        "--nodes",
        default=None,
        help="Comma-separated node addresses (e.g. 127.0.0.1:9001,127.0.0.1:9002). "
        "If omitted, runs the built-in 3-node local smoke test.",
    )
    parser.add_argument(
        "--client-id",
        default="client-1",
        help="Client identifier (default: client-1)",
    )
    parser.add_argument(
        "--put",
        action="append",
        default=[],
        metavar="KEY=VAL",
        help="Issue a put(KEY, VAL) operation (repeatable)",
    )
    parser.add_argument(
        "--get",
        action="append",
        default=[],
        metavar="KEY",
        help="Issue a get(KEY) operation (repeatable)",
    )
    parser.add_argument(
        "--trace-dir",
        default=None,
        help="Optional directory to persist smoke-test JSONL node traces",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if args.nodes is None:
        trace_dir = Path(args.trace_dir) if args.trace_dir else None
        return asyncio.run(run_local_smoke_test(trace_dir=trace_dir))
    return asyncio.run(
        run_remote_cli(args.nodes, args.put, args.get, client_id=args.client_id)
    )


if __name__ == "__main__":
    raise SystemExit(main())
