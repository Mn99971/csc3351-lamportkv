"""Baseline vs. fault-injection experiment suite for LamportKV.

Runs reproducible workloads against a multi-node asyncio TCP LamportKV cluster
routed through :class:`~experiments.fault_proxy.FaultProxy`, verifies:
  1. Replicated KV state convergence across all surviving/recovered nodes,
  2. Client operation history linearizability & sequential consistency, and
  3. Lamport Clock Condition invariants across merged node + proxy traces
     (:func:`~lamportkv.trace.verify_clock_condition`).

Writes outputs under ``results/``:
  - ``results/experiment_summary.csv``
  - ``results/operations_raw.csv``
  - ``results/traces/<scenario>_merged.jsonl``
  - ``results/latency_throughput_comparison.png``
  - ``results/latency_timeline.png``

Example usage::

    python3 -m experiments.run_experiments
    python3 -m experiments.run_experiments --ops 24 --nodes 3 --out-dir results
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import statistics
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from experiments.fault_proxy import FaultConfig, FaultProxy
from lamportkv.client import LamportKVClient, OperationRecord
from lamportkv.node import LamportKVNode
from lamportkv.trace import merge_traces, verify_clock_condition


@dataclass(slots=True)
class ScenarioResult:
    """Aggregated metrics and verification outcomes for one experiment scenario."""

    scenario: str
    num_nodes: int
    total_ops: int
    succeeded_ops: int
    failed_ops: int
    duration_s: float
    throughput_ops_s: float
    mean_latency_ms: float
    p50_latency_ms: float
    p95_latency_ms: float
    max_latency_ms: float
    converged: bool
    history_violations: int
    clock_violations: int
    trace_events: int
    faults_dropped: int
    faults_delayed: int
    faults_duplicated: int
    faults_reordered: int
    node_crashes: int
    node_restarts: int
    records: list[OperationRecord]

    @property
    def success_rate(self) -> float:
        return (self.succeeded_ops / self.total_ops) if self.total_ops else 0.0

    def to_csv_row(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "num_nodes": self.num_nodes,
            "total_ops": self.total_ops,
            "succeeded_ops": self.succeeded_ops,
            "failed_ops": self.failed_ops,
            "success_rate": f"{self.success_rate:.4f}",
            "duration_s": f"{self.duration_s:.4f}",
            "throughput_ops_s": f"{self.throughput_ops_s:.2f}",
            "mean_latency_ms": f"{self.mean_latency_ms:.3f}",
            "p50_latency_ms": f"{self.p50_latency_ms:.3f}",
            "p95_latency_ms": f"{self.p95_latency_ms:.3f}",
            "max_latency_ms": f"{self.max_latency_ms:.3f}",
            "converged": self.converged,
            "history_violations": self.history_violations,
            "clock_violations": self.clock_violations,
            "trace_events": self.trace_events,
            "faults_dropped": self.faults_dropped,
            "faults_delayed": self.faults_delayed,
            "faults_duplicated": self.faults_duplicated,
            "faults_reordered": self.faults_reordered,
            "node_crashes": self.node_crashes,
            "node_restarts": self.node_restarts,
        }


def percentile(values: Sequence[float], pct: float) -> float:
    """Compute linear-interpolated percentile ``pct`` in ``[0, 100]``."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    frac = rank - lo
    return ordered[lo] + (ordered[hi] - ordered[lo]) * frac


def check_history_consistency(history: Sequence[OperationRecord]) -> list[str]:
    """Check linearizability and sequential KV consistency on client history.

    Verifies:
    1. Every successful operation has a unique positive Paxos ``slot``.
    2. Real-time ordering holds: if operation ``A`` completed strictly before
       ``B`` was invoked (``A.response_time_ns < B.invoke_time_ns``), then
       ``A.slot < B.slot``.
    3. Replaying successful operations in ascending ``slot`` order reproduces
       every observed ``put``/``get`` return value against a reference KV map.
    """
    violations: list[str] = []
    ok_ops = [rec for rec in history if rec.ok]

    seen_slots: dict[int, OperationRecord] = {}
    for rec in ok_ops:
        if rec.slot is None or rec.slot < 1:
            violations.append(f"{rec.req_id}: missing/invalid slot {rec.slot!r}")
            continue
        if rec.slot in seen_slots:
            prev = seen_slots[rec.slot]
            violations.append(
                f"Duplicate slot {rec.slot} assigned to both {prev.req_id} and {rec.req_id}"
            )
        else:
            seen_slots[rec.slot] = rec

    # Check real-time precedence against Paxos slot ordering.
    for i, op_a in enumerate(ok_ops):
        if op_a.slot is None:
            continue
        for op_b in ok_ops[i + 1 :]:
            if op_b.slot is None:
                continue
            if op_a.response_time_ns < op_b.invoke_time_ns and not (op_a.slot < op_b.slot):
                violations.append(
                    f"Real-time linearizability violation: {op_a.req_id} (slot={op_a.slot}) "
                    f"finished before {op_b.req_id} (slot={op_b.slot}) started"
                )

    # Replay operations in Paxos slot order against a reference KV state machine.
    ref_kv: dict[str, str] = {}
    for slot_num in sorted(seen_slots):
        rec = seen_slots[slot_num]
        if rec.op == "put":
            if rec.result != rec.value:
                violations.append(
                    f"{rec.req_id} (slot {slot_num}): put({rec.key!r}, {rec.value!r}) "
                    f"returned {rec.result!r}"
                )
            if rec.value is not None:
                ref_kv[rec.key] = rec.value
        elif rec.op == "get":
            expected = ref_kv.get(rec.key)
            if rec.result != expected:
                violations.append(
                    f"{rec.req_id} (slot {slot_num}): get({rec.key!r}) returned "
                    f"{rec.result!r}, expected {expected!r}"
                )

    return violations


async def _wait_for_convergence(
    nodes: Sequence[LamportKVNode],
    expected_slots: int,
    *,
    timeout: float = 3.0,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        running = [n for n in nodes if n.is_running]
        if running and all(n.engine.next_apply_slot > expected_slots for n in running):
            snapshots = [n.engine.kv_snapshot for n in running]
            if all(snap == snapshots[0] for snap in snapshots):
                return True
        await asyncio.sleep(0.025)
    running = [n for n in nodes if n.is_running]
    if not running:
        return False
    snapshots = [n.engine.kv_snapshot for n in running]
    return (
        all(n.engine.next_apply_slot > expected_slots for n in running)
        and all(snap == snapshots[0] for snap in snapshots)
    )


async def run_scenario(
    scenario_name: str,
    *,
    num_nodes: int = 3,
    num_ops: int = 18,
    fault_config: FaultConfig | None = None,
    traces_out_dir: Path,
    seed: int = 3351,
) -> ScenarioResult:
    """Execute one complete scenario against an isolated TCP cluster + FaultProxy."""
    node_ids = tuple(f"n{i + 1}" for i in range(num_nodes))
    traces_out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        proxy_trace = tmp_dir / "fault-proxy.jsonl"
        node_trace_paths = {nid: tmp_dir / f"{nid}.jsonl" for nid in node_ids}

        cfg = fault_config if fault_config is not None else FaultConfig(seed=seed)
        proxy = FaultProxy(
            host="127.0.0.1",
            port=0,
            config=cfg,
            trace_out=proxy_trace,
        )
        await proxy.start()

        nodes: dict[str, LamportKVNode] = {
            nid: LamportKVNode(
                nid,
                host="127.0.0.1",
                port=0,
                peer_ids=node_ids,
                trace_out=node_trace_paths[nid],
                proxy_addr=proxy.address,
                connect_retries=3,
            )
            for nid in node_ids
        }

        try:
            for node in nodes.values():
                await node.start()
            addr_map = {nid: node.address for nid, node in nodes.items()}
            for node in nodes.values():
                node.set_peer_addresses(addr_map)
            proxy.register_nodes(nodes, trace_paths=node_trace_paths)

            # Use tighter client timeout on partition/crash scenarios for snappy failover.
            op_timeout = 1.2 if scenario_name in ("crash_restart", "partition_heal") else 3.0
            client = LamportKVClient(
                addr_map,
                client_id=f"bench-{scenario_name}",
                timeout=op_timeout,
                max_rounds=3,
            )

            keys = [f"k{i}" for i in range(4)]
            t_start = time.perf_counter()

            crash_at = max(2, num_ops // 3)
            recover_at = max(crash_at + 2, (2 * num_ops) // 3)
            fault_active = False

            for idx in range(num_ops):
                # Trigger mid-run dynamic fault transitions
                if scenario_name == "crash_restart":
                    if idx == crash_at and not fault_active:
                        await proxy.crash_node("n1")
                        fault_active = True
                    elif idx == recover_at and fault_active:
                        await proxy.restart_node("n1", sync=True)
                        fault_active = False
                        await asyncio.sleep(0.08)
                elif scenario_name == "partition_heal":
                    if idx == crash_at and not fault_active:
                        proxy.isolate_node("n1", node_ids)
                        fault_active = True
                    elif idx == recover_at and fault_active:
                        proxy.heal_partitions()
                        fault_active = False
                        await nodes["n1"].sync_from_peers()
                        await asyncio.sleep(0.08)

                key = keys[idx % len(keys)]
                if idx % 3 == 2:
                    await client.get(key)
                else:
                    await client.put(key, f"{scenario_name}-v{idx}")

            duration_s = max(time.perf_counter() - t_start, 1e-6)

            # Ensure all nodes are healed/recovered and synced before convergence check.
            if scenario_name == "partition_heal" and fault_active:
                proxy.heal_partitions()
                await nodes["n1"].sync_from_peers()
            elif scenario_name == "crash_restart" and fault_active:
                await proxy.restart_node("n1", sync=True)
            elif scenario_name == "drop_dup_reorder":
                # Disable drops during final catch-up sync so any dropped Decide is recovered.
                proxy.update_config(FaultConfig(seed=seed))
                for node in nodes.values():
                    await node.sync_from_peers()

            succeeded_ops = sum(1 for r in client.history if r.ok)
            converged = await _wait_for_convergence(
                list(nodes.values()), expected_slots=succeeded_ops, timeout=3.0
            )
            if not converged:
                for node in nodes.values():
                    await node.sync_from_peers()
                converged = await _wait_for_convergence(
                    list(nodes.values()), expected_slots=succeeded_ops, timeout=2.0
                )
        finally:
            for node in list(nodes.values()):
                await node.stop()
            await proxy.stop()

        all_trace_files = [*node_trace_paths.values(), proxy_trace]
        merged_events = merge_traces(all_trace_files)
        clock_violations = verify_clock_condition(merged_events, strict_deps=True)
        history_violations = check_history_consistency(client.history)

        merged_out = traces_out_dir / f"{scenario_name}_merged.jsonl"
        with merged_out.open("w", encoding="utf-8") as fh:
            for ev in merged_events:
                fh.write(ev.to_json() + "\n")

        latencies = [r.latency_ms for r in client.history if r.ok]
        total_ops = len(client.history)
        failed_ops = total_ops - succeeded_ops

        return ScenarioResult(
            scenario=scenario_name,
            num_nodes=num_nodes,
            total_ops=total_ops,
            succeeded_ops=succeeded_ops,
            failed_ops=failed_ops,
            duration_s=duration_s,
            throughput_ops_s=succeeded_ops / duration_s,
            mean_latency_ms=statistics.fmean(latencies) if latencies else 0.0,
            p50_latency_ms=percentile(latencies, 50.0),
            p95_latency_ms=percentile(latencies, 95.0),
            max_latency_ms=max(latencies) if latencies else 0.0,
            converged=converged,
            history_violations=len(history_violations),
            clock_violations=len(clock_violations),
            trace_events=len(merged_events),
            faults_dropped=proxy.stats.total_dropped,
            faults_delayed=proxy.stats.delayed,
            faults_duplicated=proxy.stats.duplicated,
            faults_reordered=proxy.stats.reordered,
            node_crashes=proxy.stats.crashes,
            node_restarts=proxy.stats.restarts,
            records=list(client.history),
        )


def write_csv_outputs(
    results: Sequence[ScenarioResult], out_dir: Path
) -> tuple[Path, Path]:
    """Write ``experiment_summary.csv`` and ``operations_raw.csv``."""
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path = out_dir / "experiment_summary.csv"
    raw_path = out_dir / "operations_raw.csv"

    summary_rows = [r.to_csv_row() for r in results]
    with summary_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(summary_rows[0].keys()))
        writer.writeheader()
        writer.writerows(summary_rows)

    raw_fields = [
        "scenario",
        "req_id",
        "op",
        "key",
        "value",
        "result",
        "ok",
        "slot",
        "target_node",
        "latency_ms",
        "invoke_lamport_ts",
        "response_lamport_ts",
        "error",
    ]
    with raw_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=raw_fields)
        writer.writeheader()
        for res in results:
            for rec in res.records:
                writer.writerow(
                    {
                        "scenario": res.scenario,
                        "req_id": rec.req_id,
                        "op": rec.op,
                        "key": rec.key,
                        "value": rec.value,
                        "result": rec.result,
                        "ok": rec.ok,
                        "slot": rec.slot,
                        "target_node": rec.target_node,
                        "latency_ms": f"{rec.latency_ms:.3f}",
                        "invoke_lamport_ts": rec.invoke_lamport_ts,
                        "response_lamport_ts": rec.response_lamport_ts,
                        "error": rec.error or "",
                    }
                )

    return summary_path, raw_path


def generate_charts(results: Sequence[ScenarioResult], out_dir: Path) -> list[Path]:
    """Generate latency & throughput comparison charts using matplotlib."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    out_dir.mkdir(parents=True, exist_ok=True)
    labels = [r.scenario.replace("_", "\n") for r in results]
    x = list(range(len(results)))

    # 1. Two-panel Latency (p50/p95) & Throughput comparison chart
    fig, (ax_lat, ax_tput) = plt.subplots(1, 2, figsize=(12.5, 4.8), dpi=150)

    width = 0.36
    p50_vals = [r.p50_latency_ms for r in results]
    p95_vals = [r.p95_latency_ms for r in results]

    bars_p50 = ax_lat.bar(
        [i - width / 2 for i in x],
        p50_vals,
        width=width,
        label="p50 Latency",
        color="#2563eb",
    )
    bars_p95 = ax_lat.bar(
        [i + width / 2 for i in x],
        p95_vals,
        width=width,
        label="p95 Latency",
        color="#f97316",
    )
    ax_lat.set_title("Operation Latency by Scenario")
    ax_lat.set_ylabel("Latency (ms)")
    ax_lat.set_xticks(x)
    ax_lat.set_xticklabels(labels, fontsize=9)
    ax_lat.set_ylim(0, max(p95_vals, default=1.0) * 1.18)
    ax_lat.grid(axis="y", linestyle="--", alpha=0.35)
    ax_lat.legend()

    for bar in (*bars_p50, *bars_p95):
        h = bar.get_height()
        ax_lat.annotate(
            f"{h:.1f}",
            xy=(bar.get_x() + bar.get_width() / 2, h),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=8,
        )

    tput_vals = [r.throughput_ops_s for r in results]
    bars_tput = ax_tput.bar(x, tput_vals, width=0.52, color="#16a34a")
    ax_tput.set_title("Effective Throughput by Scenario")
    ax_tput.set_ylabel("Throughput (ops/sec)")
    ax_tput.set_xticks(x)
    ax_tput.set_xticklabels(labels, fontsize=9)
    ax_tput.set_ylim(0, max(tput_vals, default=1.0) * 1.22)
    ax_tput.grid(axis="y", linestyle="--", alpha=0.35)

    for bar, res in zip(bars_tput, results):
        h = bar.get_height()
        ax_tput.annotate(
            f"{h:.1f}\n({res.succeeded_ops}/{res.total_ops})",
            xy=(bar.get_x() + bar.get_width() / 2, h),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=8,
        )

    fig.suptitle(
        f"LamportKV ({results[0].num_nodes}-Node Multi-Paxos) — Baseline vs. Fault Injection",
        fontsize=12,
        fontweight="bold",
    )
    fig.tight_layout()
    comparison_path = out_dir / "latency_throughput_comparison.png"
    fig.savefig(comparison_path)
    plt.close(fig)

    # 2. Per-operation latency timeline showing fault spikes & recovery (log scale)
    fig2, ax = plt.subplots(figsize=(10.5, 4.6), dpi=150)
    palette = ["#2563eb", "#0891b2", "#d97706", "#dc2626", "#7c3aed"]
    max_ops = 0
    for idx, res in enumerate(results):
        ys = [max(rec.latency_ms, 0.1) for rec in res.records if rec.ok]
        xs = list(range(1, len(ys) + 1))
        max_ops = max(max_ops, len(xs))
        ax.plot(
            xs,
            ys,
            marker="o",
            markersize=4,
            linewidth=1.6,
            label=res.scenario,
            color=palette[idx % len(palette)],
        )

    ax.set_yscale("log")
    if max_ops > 0:
        step = max(1, max_ops // 18)
        ax.set_xticks(list(range(1, max_ops + 1, step)))
    ax.set_title("Per-Operation Latency Timeline Across Scenarios (Log Scale)")
    ax.set_xlabel("Operation Sequence Number")
    ax.set_ylabel("End-to-End Latency (ms, log scale)")
    ax.grid(True, which="both", linestyle="--", alpha=0.30)
    ax.legend(loc="upper right", fontsize=9)
    fig2.tight_layout()
    timeline_path = out_dir / "latency_timeline.png"
    fig2.savefig(timeline_path)
    plt.close(fig2)

    return [comparison_path, timeline_path]


async def run_all_experiments(
    *,
    num_nodes: int = 3,
    num_ops: int = 18,
    out_dir: Path = Path("results"),
    seed: int = 3351,
) -> list[ScenarioResult]:
    """Run baseline + fault scenarios, export CSVs/traces, and generate PNG charts."""
    traces_dir = out_dir / "traces"
    scenario_specs: list[tuple[str, FaultConfig]] = [
        ("baseline", FaultConfig(seed=seed)),
        (
            "delay_jitter",
            FaultConfig(min_delay_ms=10.0, max_delay_ms=25.0, seed=seed),
        ),
        (
            "drop_dup_reorder",
            FaultConfig(
                drop_rate=0.10,
                duplicate_rate=0.15,
                duplicate_delay_ms=8.0,
                reorder_rate=0.15,
                reorder_delay_ms=15.0,
                seed=seed,
            ),
        ),
        ("crash_restart", FaultConfig(seed=seed)),
        ("partition_heal", FaultConfig(seed=seed)),
    ]

    results: list[ScenarioResult] = []
    for name, cfg in scenario_specs:
        print(f"Running scenario '{name}' ({num_nodes} nodes, {num_ops} ops)...", flush=True)
        res = await run_scenario(
            name,
            num_nodes=num_nodes,
            num_ops=num_ops,
            fault_config=cfg,
            traces_out_dir=traces_dir,
            seed=seed,
        )
        results.append(res)
        print(
            f"  -> ok={res.succeeded_ops}/{res.total_ops}, "
            f"tput={res.throughput_ops_s:.1f} ops/s, "
            f"p50={res.p50_latency_ms:.1f}ms, p95={res.p95_latency_ms:.1f}ms, "
            f"converged={res.converged}, "
            f"history_violations={res.history_violations}, "
            f"clock_violations={res.clock_violations}",
            flush=True,
        )

    summary_csv, raw_csv = write_csv_outputs(results, out_dir)
    charts = generate_charts(results, out_dir)

    print("\nGenerated artifacts:")
    print(f"  - {summary_csv}")
    print(f"  - {raw_csv}")
    for chart in charts:
        print(f"  - {chart}")
    print(f"  - {traces_dir}/*.jsonl")

    return results


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="experiments.run_experiments",
        description="Run LamportKV baseline vs. fault-injection experiments and generate charts.",
    )
    parser.add_argument(
        "--nodes", type=int, default=3, choices=[3, 4, 5], help="Cluster size (default: 3)"
    )
    parser.add_argument(
        "--ops", type=int, default=18, help="Operations per scenario (default: 18)"
    )
    parser.add_argument(
        "--out-dir", default="results", help="Output directory for CSVs, PNGs, and traces"
    )
    parser.add_argument(
        "--seed", type=int, default=3351, help="Random seed for reproducible faults"
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    results = asyncio.run(
        run_all_experiments(
            num_nodes=args.nodes,
            num_ops=args.ops,
            out_dir=Path(args.out_dir),
            seed=args.seed,
        )
    )
    all_valid = all(
        r.converged and r.history_violations == 0 and r.clock_violations == 0
        for r in results
    )
    return 0 if all_valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
