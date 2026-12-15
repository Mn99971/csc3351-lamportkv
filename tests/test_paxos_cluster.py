"""Unit and real-TCP integration tests for Single-Decree & Multi-Paxos LamportKV."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from experiments.fault_proxy import FaultConfig, FaultProxy
from experiments.run_experiments import check_history_consistency
from lamportkv.client import LamportKVClient
from lamportkv.node import LamportKVNode, parse_peers
from lamportkv.paxos import Ballot, KVCommand, MultiPaxosEngine, PaxosMessage
from lamportkv.trace import EventType, merge_traces, verify_clock_condition


class TestSingleDecreeAndMultiPaxosEngine(unittest.TestCase):
    """Pure protocol safety tests for MultiPaxosEngine (no sockets)."""

    def test_p2c_proposer_adopts_highest_accepted_value_from_promise_quorum(self) -> None:
        # 3-node cluster: n1, n2, n3 (quorum = 2)
        n2 = MultiPaxosEngine("n2", ["n1", "n3"])

        cmd_old = KVCommand(op="put", key="x", value="old", client_id="c1", req_id="r1")
        cmd_new = KVCommand(op="put", key="x", value="new", client_id="c2", req_id="r2")

        # n2 starts proposing cmd_new in ballot (2, n2) for slot 1.
        out = n2.start_proposal(1, cmd_new, ballot=Ballot(2, "n2"))
        self.assertEqual([m.msg_type for m in out], ["prepare", "prepare"])

        # Peer n1 responds with a Promise reporting it previously accepted cmd_old at (1, n1).
        promise_from_n1 = PaxosMessage(
            msg_type="promise",
            slot_num=1,
            ballot=Ballot(2, "n2"),
            from_node="n1",
            to_node="n2",
            accepted_bal=Ballot(1, "n1"),
            accepted_cmd=cmd_old,
            lamport_ts=5,
        )
        phase2_msgs = n2.handle_message(promise_from_n1)

        # Quorum of 2 promises (self n2 + n1) reached -> MUST propose cmd_old (P2c), not cmd_new!
        accept_msgs = [m for m in phase2_msgs if m.msg_type == "accept"]
        self.assertEqual(len(accept_msgs), 2)
        for msg in accept_msgs:
            self.assertEqual(msg.command, cmd_old)
            self.assertEqual(msg.ballot, Ballot(2, "n2"))

    def test_acceptor_rejects_stale_accept_below_promised_ballot(self) -> None:
        """Directly verifies the safety guard omitted in SingleDecreePaxos_Buggy.tla."""
        acceptor = MultiPaxosEngine("n2", ["n1", "n3"])
        cmd_b1 = KVCommand(op="put", key="k", value="v1", client_id="c1", req_id="r1")
        cmd_b2 = KVCommand(op="put", key="k", value="v2", client_id="c2", req_id="r2")

        # Acceptor promises ballot (2, n3) and accepts (2, n3, cmd_b2).
        prep2 = PaxosMessage(
            msg_type="prepare",
            slot_num=1,
            ballot=Ballot(2, "n3"),
            from_node="n3",
            to_node="n2",
            lamport_ts=1,
        )
        replies = acceptor.handle_message(prep2)
        self.assertEqual(replies[0].msg_type, "promise")

        acc2 = PaxosMessage(
            msg_type="accept",
            slot_num=1,
            ballot=Ballot(2, "n3"),
            from_node="n3",
            to_node="n2",
            command=cmd_b2,
            lamport_ts=2,
        )
        replies = acceptor.handle_message(acc2)
        self.assertEqual(replies[0].msg_type, "accepted")

        # Now a delayed ballot (1, n1) Accept arrives -> MUST be rejected with nack!
        stale_acc1 = PaxosMessage(
            msg_type="accept",
            slot_num=1,
            ballot=Ballot(1, "n1"),
            from_node="n1",
            to_node="n2",
            command=cmd_b1,
            lamport_ts=3,
        )
        replies = acceptor.handle_message(stale_acc1)
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies[0].msg_type, "nack")
        self.assertEqual(replies[0].highest_bal, Ballot(2, "n3"))
        # Accepted state must remain untouched.
        slot1 = acceptor.get_slot(1)
        self.assertEqual(slot1.accepted_bal, Ballot(2, "n3"))
        self.assertEqual(slot1.accepted_cmd, cmd_b2)

    def test_slots_apply_strictly_in_order(self) -> None:
        node = MultiPaxosEngine("n1", ["n2", "n3"])
        cmd1 = KVCommand(op="put", key="k", value="first", client_id="c1", req_id="r1")
        cmd2 = KVCommand(op="put", key="k", value="second", client_id="c1", req_id="r2")

        # Slot 2 Decide arrives before Slot 1 Decide.
        node.handle_message(
            PaxosMessage(
                msg_type="decide",
                slot_num=2,
                ballot=Ballot(1, "n2"),
                from_node="n2",
                to_node="n1",
                command=cmd2,
                lamport_ts=10,
            )
        )
        self.assertEqual(node.next_apply_slot, 1)
        self.assertEqual(node.kv_snapshot, {})

        # Slot 1 Decide arrives -> both slot 1 and slot 2 apply in order (1 then 2).
        node.handle_message(
            PaxosMessage(
                msg_type="decide",
                slot_num=1,
                ballot=Ballot(1, "n2"),
                from_node="n2",
                to_node="n1",
                command=cmd1,
                lamport_ts=11,
            )
        )
        self.assertEqual(node.next_apply_slot, 3)
        self.assertEqual(node.kv_snapshot, {"k": "second"})

    def test_parse_peers_excludes_self(self) -> None:
        parsed = parse_peers(
            "n1=127.0.0.1:9001,n2=127.0.0.1:9002,n3=127.0.0.1:9003",
            exclude_id="n2",
        )
        self.assertEqual(
            parsed,
            {"n1": ("127.0.0.1", 9001), "n3": ("127.0.0.1", 9003)},
        )

    def test_delayed_minority_accepted_on_committed_slot_does_not_crash(self) -> None:
        node = MultiPaxosEngine("n1", ["n2", "n3"])
        cmd_old = KVCommand(op="put", key="k", value="v1", client_id="c1", req_id="r1")
        cmd_win = KVCommand(op="put", key="k", value="v2", client_id="c2", req_id="r2")

        # Slot 1 commits cmd_win at higher ballot (2, n2).
        node.handle_message(
            PaxosMessage(
                msg_type="decide",
                slot_num=1,
                ballot=Ballot(2, "n2"),
                from_node="n2",
                to_node="n1",
                command=cmd_win,
                lamport_ts=5,
            )
        )
        self.assertEqual(node.kv_snapshot, {"k": "v2"})

        # A single delayed minority Accepted from older ballot (1, n1) must be
        # safely ignored rather than raising a false Agreement violation.
        replies = node.handle_message(
            PaxosMessage(
                msg_type="accepted",
                slot_num=1,
                ballot=Ballot(1, "n1"),
                from_node="n3",
                to_node="n1",
                command=cmd_old,
                lamport_ts=6,
            )
        )
        self.assertEqual(replies, [])
        self.assertEqual(node.get_slot(1).committed_cmd, cmd_win)
        self.assertEqual(node.kv_snapshot, {"k": "v2"})

        # Only an actual conflicting quorum of Accepted votes should raise.
        with self.assertRaises(RuntimeError):
            node.handle_message(
                PaxosMessage(
                    msg_type="accepted",
                    slot_num=1,
                    ballot=Ballot(1, "n1"),
                    from_node="n2",
                    to_node="n1",
                    command=cmd_old,
                    lamport_ts=7,
                )
            )

    def test_phase1b_nack_duplicate_prepare_and_ballot_advancement(self) -> None:
        acceptor = MultiPaxosEngine("n2", ["n1", "n3"])
        b_high = Ballot(2, "n3")
        b_low = Ballot(1, "n1")

        # First Prepare(2, n3) -> Promise.
        r1 = acceptor.handle_message(
            PaxosMessage(
                msg_type="prepare",
                slot_num=1,
                ballot=b_high,
                from_node="n3",
                to_node="n2",
                lamport_ts=1,
            )
        )
        self.assertEqual(len(r1), 1)
        self.assertEqual(r1[0].msg_type, "promise")

        # Duplicate Prepare(2, n3) == max_bal -> idempotent Promise (not Nack).
        r_dup = acceptor.handle_message(
            PaxosMessage(
                msg_type="prepare",
                slot_num=1,
                ballot=b_high,
                from_node="n3",
                to_node="n2",
                lamport_ts=2,
            )
        )
        self.assertEqual(len(r_dup), 1)
        self.assertEqual(r_dup[0].msg_type, "promise")

        # Strictly lower Prepare(1, n1) < max_bal -> Nack carrying highest_bal=(2, n3).
        r_nack = acceptor.handle_message(
            PaxosMessage(
                msg_type="prepare",
                slot_num=1,
                ballot=b_low,
                from_node="n1",
                to_node="n2",
                lamport_ts=3,
            )
        )
        self.assertEqual(len(r_nack), 1)
        self.assertEqual(r_nack[0].msg_type, "nack")
        self.assertEqual(r_nack[0].highest_bal, b_high)

        # Proposer ignores same-ballot nacks, reacts to higher-ballot nacks,
        # and advances next_ballot_for_slot strictly past highest_bal.
        nacks_seen: list[tuple[int, Ballot, Ballot]] = []
        proposer = MultiPaxosEngine(
            "n1",
            ["n2", "n3"],
            on_nack=lambda s, rej, hi: nacks_seen.append((s, rej, hi)),
        )
        cmd = KVCommand(op="put", key="x", value="1", client_id="c1", req_id="r1")
        proposer.start_proposal(1, cmd, ballot=b_low)

        proposer.handle_message(
            PaxosMessage(
                msg_type="nack",
                slot_num=1,
                ballot=b_low,
                from_node="n2",
                to_node="n1",
                highest_bal=b_low,
                lamport_ts=4,
            )
        )
        self.assertEqual(nacks_seen, [])

        proposer.handle_message(r_nack[0])
        self.assertEqual(nacks_seen, [(1, b_low, b_high)])
        self.assertEqual(proposer.get_slot(1).rejected_higher_bal, b_high)
        self.assertEqual(proposer.next_ballot_for_slot(1), Ballot(3, "n1"))


class TestPaxosClusterIntegration(unittest.IsolatedAsyncioTestCase):
    """Real asyncio TCP cluster integration tests on ephemeral ports."""

    async def _start_cluster(
        self, node_ids: tuple[str, ...], trace_dir: Path
    ) -> tuple[list[LamportKVNode], dict[str, tuple[str, int]], list[Path]]:
        trace_paths = [trace_dir / f"{nid}.jsonl" for nid in node_ids]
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
        # Start nodes in reverse order to also exercise startup-order independence.
        for node in reversed(nodes):
            await node.start()
        addr_map = {node.node_id: node.address for node in nodes}
        for node in nodes:
            node.set_peer_addresses(addr_map)
        return nodes, addr_map, trace_paths

    async def _wait_for_convergence(
        self,
        nodes: list[LamportKVNode],
        expected_slots: int,
        timeout: float = 2.0,
    ) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            if all(n.engine.next_apply_slot > expected_slots for n in nodes):
                return
            await asyncio.sleep(0.02)
        actual = {n.node_id: n.engine.next_apply_slot - 1 for n in nodes}
        self.fail(f"Nodes did not apply {expected_slots} slots in time: {actual}")

    async def test_three_node_cluster_put_get_convergence_and_traces(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            nodes, addr_map, trace_paths = await self._start_cluster(
                ("n1", "n2", "n3"), Path(tmp)
            )
            try:
                # Point client at follower n2 first to verify leader redirect.
                client = LamportKVClient(
                    [addr_map["n2"], addr_map["n3"], addr_map["n1"]],
                    client_id="test-client",
                )

                r1 = await client.put("alpha", "100")
                r2 = await client.put("beta", "200")
                r3 = await client.get("alpha")
                r4 = await client.put("alpha", "101")
                r5 = await client.get("alpha")
                r6 = await client.get("missing")

                for rec in (r1, r2, r3, r4, r5, r6):
                    self.assertTrue(rec.ok, f"Operation failed: {rec}")
                    self.assertGreaterEqual(rec.latency_ms, 0.0)
                    self.assertLess(rec.invoke_lamport_ts, rec.response_lamport_ts)

                self.assertEqual(r3.result, "100")
                self.assertEqual(r5.result, "101")
                self.assertIsNone(r6.result)
                self.assertEqual(len(client.history), 6)

                await self._wait_for_convergence(nodes, expected_slots=6)

                expected_kv = {"alpha": "101", "beta": "200"}
                for node in nodes:
                    self.assertEqual(node.engine.kv_snapshot, expected_kv)
                    self.assertEqual(len(node.engine.committed_log()), 6)
            finally:
                for node in nodes:
                    await node.stop()

            merged = merge_traces(trace_paths)
            self.assertGreater(len(merged), 0)
            violations = verify_clock_condition(merged, strict_deps=True)
            self.assertEqual(violations, [], f"Clock violations: {violations}")

            event_types = {ev.event_type for ev in merged}
            for required in (
                EventType.PAXOS_PREPARE,
                EventType.PAXOS_PROMISE,
                EventType.PAXOS_ACCEPT,
                EventType.PAXOS_ACCEPTED,
                EventType.PAXOS_DECIDE,
                EventType.KV_APPLY,
            ):
                self.assertIn(str(required), event_types)

    async def test_leader_crash_failover_preserves_state_and_traces(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            nodes, addr_map, trace_paths = await self._start_cluster(
                ("n1", "n2", "n3"), Path(tmp)
            )
            n1, n2, n3 = nodes
            try:
                client = LamportKVClient(
                    [addr_map["n1"], addr_map["n2"], addr_map["n3"]],
                    client_id="failover-client",
                    timeout=3.0,
                )

                r1 = await client.put("k1", "before-crash")
                self.assertTrue(r1.ok)
                await self._wait_for_convergence(nodes, expected_slots=1)

                # Crash leader n1.
                await n1.stop()

                # Client retries against surviving quorum {n2, n3}.
                r2 = await client.put("k2", "after-crash")
                r3 = await client.get("k1")
                r4 = await client.get("k2")

                self.assertTrue(r2.ok, f"Failover put failed: {r2}")
                self.assertTrue(r3.ok, f"Failover get k1 failed: {r3}")
                self.assertTrue(r4.ok, f"Failover get k2 failed: {r4}")
                self.assertEqual(r3.result, "before-crash")
                self.assertEqual(r4.result, "after-crash")

                await self._wait_for_convergence([n2, n3], expected_slots=4)
                expected_kv = {"k1": "before-crash", "k2": "after-crash"}
                self.assertEqual(n2.engine.kv_snapshot, expected_kv)
                self.assertEqual(n3.engine.kv_snapshot, expected_kv)
            finally:
                for node in (n2, n3):
                    await node.stop()

            merged = merge_traces(trace_paths)
            violations = verify_clock_condition(merged, strict_deps=True)
            self.assertEqual(violations, [], f"Clock violations: {violations}")

    async def test_five_node_cluster_convergence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            nodes, addr_map, trace_paths = await self._start_cluster(
                ("n1", "n2", "n3", "n4", "n5"), Path(tmp)
            )
            try:
                client = LamportKVClient(addr_map, client_id="five-node-client")
                r1 = await client.put("cluster", "5-nodes")
                r2 = await client.get("cluster")
                self.assertTrue(r1.ok)
                self.assertTrue(r2.ok)
                self.assertEqual(r2.result, "5-nodes")

                await self._wait_for_convergence(nodes, expected_slots=2)
                for node in nodes:
                    self.assertEqual(node.engine.quorum_size, 3)
                    self.assertEqual(node.engine.kv_snapshot, {"cluster": "5-nodes"})
            finally:
                for node in nodes:
                    await node.stop()

            merged = merge_traces(trace_paths)
            self.assertEqual(verify_clock_condition(merged, strict_deps=True), [])

    async def test_propose_command_retry_deduplicates_already_applied_request(self) -> None:
        node = LamportKVNode("n1", host="127.0.0.1", port=0, peer_ids=("n1", "n2", "n3"))
        await node.start()
        try:
            cmd = KVCommand(op="put", key="dedup", value="v1", client_id="c1", req_id="req-1")
            propose_task = asyncio.create_task(
                node.propose_command(cmd, timeout=2.0, round_timeout=0.05)
            )
            # Let round 1 start on slot 1 with ballot (1, n1).
            await asyncio.sleep(0.01)
            self.assertEqual(node.engine.get_slot(1).proposing_bal, Ballot(1, "n1"))

            # Trigger a higher-ballot Nack to force propose_command into retry backoff.
            node.engine.handle_message(
                PaxosMessage(
                    msg_type="nack",
                    slot_num=1,
                    ballot=Ballot(1, "n1"),
                    from_node="n2",
                    to_node="n1",
                    highest_bal=Ballot(2, "n2"),
                    lamport_ts=10,
                )
            )
            # Yield once so nack_event wakes propose_command and enters backoff sleep.
            await asyncio.sleep(0.002)

            # Now slot 1 commits & applies the same command while propose_command is retrying.
            node.engine.handle_message(
                PaxosMessage(
                    msg_type="decide",
                    slot_num=1,
                    ballot=Ballot(2, "n2"),
                    from_node="n2",
                    to_node="n1",
                    command=cmd,
                    lamport_ts=11,
                )
            )

            slot_num, result = await propose_task
            self.assertEqual(slot_num, 1)
            self.assertEqual(result, "v1")
            self.assertEqual(node.engine.next_apply_slot, 2)
            # Must NOT have re-proposed cmd into slot 2!
            self.assertEqual([e.slot_num for e in node.engine.committed_log()], [1])
            self.assertNotIn(2, node.engine._slots)
        finally:
            await node.stop()

    async def test_redirect_and_error_responses_advance_lamport_clocks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            nodes, addr_map, trace_paths = await self._start_cluster(
                ("n1", "n2", "n3"), Path(tmp)
            )
            n1, n2, _ = nodes
            try:
                # Advance n2's clock so a redirect response forces client IR2 catch-up.
                for _ in range(10):
                    n2.trace.log_local(EventType.LOCAL, {"step": "advance"})
                n2_before = n2.clock.time

                # Point client at follower n2 first to force a not_leader redirect to n1.
                client = LamportKVClient(
                    [addr_map["n2"], addr_map["n3"], addr_map["n1"]],
                    client_id="clock-client",
                )
                rec = await client.put("k", "v")
                self.assertTrue(rec.ok)
                self.assertEqual(rec.target_node, "n1")
                self.assertEqual(rec.invoke_lamport_ts, 1)

                # Follower n2 must have recorded CLIENT_INVOKE and CLIENT_RESPONSE (not_leader)
                # with strictly increasing timestamps (IR1 on error reply).
                n2_client_events = [
                    ev
                    for ev in n2.trace.events
                    if ev.event_type
                    in (str(EventType.CLIENT_INVOKE), str(EventType.CLIENT_RESPONSE))
                ]
                self.assertEqual(len(n2_client_events), 2)
                self.assertEqual(n2_client_events[0].event_type, str(EventType.CLIENT_INVOKE))
                self.assertEqual(n2_client_events[1].event_type, str(EventType.CLIENT_RESPONSE))
                self.assertEqual(n2_client_events[1].payload.get("error"), "not_leader")
                self.assertGreater(n2_client_events[0].lamport_ts, n2_before)
                self.assertGreater(
                    n2_client_events[1].lamport_ts, n2_client_events[0].lamport_ts
                )

                # Client must have applied IR2 on n2's redirect and IR1 on retry to n1,
                # so n1's CLIENT_INVOKE strictly exceeds n2's redirect CLIENT_RESPONSE.
                n1_invoke = next(
                    ev
                    for ev in n1.trace.events
                    if ev.event_type == str(EventType.CLIENT_INVOKE)
                )
                self.assertGreater(n1_invoke.lamport_ts, n2_client_events[1].lamport_ts)
                self.assertGreater(rec.response_lamport_ts, n1_invoke.lamport_ts)
            finally:
                for node in nodes:
                    await node.stop()

            merged = merge_traces(trace_paths)
            self.assertEqual(verify_clock_condition(merged, strict_deps=True), [])


class TestFaultInjectionIntegration(unittest.IsolatedAsyncioTestCase):
    """Integration tests exercising FaultProxy faults against a real 3-node TCP cluster."""

    async def _wait_all_converged(
        self, nodes: dict[str, LamportKVNode], expected_slots: int, timeout: float = 3.0
    ) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            if all(
                n.is_running and n.engine.next_apply_slot > expected_slots
                for n in nodes.values()
            ):
                snaps = [n.engine.kv_snapshot for n in nodes.values()]
                if all(s == snaps[0] for s in snaps):
                    return
            await asyncio.sleep(0.025)
        state = {
            nid: (n.engine.next_apply_slot - 1, n.engine.kv_snapshot)
            for nid, n in nodes.items()
        }
        self.fail(f"Cluster did not converge on {expected_slots} slots: {state}")

    async def test_fault_proxy_drop_delay_duplicate_reorder_and_traces(self) -> None:
        node_ids = ("n1", "n2", "n3")
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            proxy_trace = tmp_dir / "fault-proxy.jsonl"
            node_traces = {nid: tmp_dir / f"{nid}.jsonl" for nid in node_ids}

            cfg = FaultConfig(
                drop_rate=0.10,
                duplicate_rate=0.20,
                duplicate_delay_ms=5.0,
                reorder_rate=0.20,
                reorder_delay_ms=12.0,
                min_delay_ms=3.0,
                max_delay_ms=10.0,
                seed=77,
            )
            proxy = FaultProxy(config=cfg, trace_out=proxy_trace)
            await proxy.start()

            nodes = {
                nid: LamportKVNode(
                    nid,
                    host="127.0.0.1",
                    port=0,
                    peer_ids=node_ids,
                    trace_out=node_traces[nid],
                    proxy_addr=proxy.address,
                )
                for nid in node_ids
            }
            try:
                for node in nodes.values():
                    await node.start()
                addr_map = {nid: n.address for nid, n in nodes.items()}
                for node in nodes.values():
                    node.set_peer_addresses(addr_map)
                proxy.register_nodes(nodes, trace_paths=node_traces)

                client = LamportKVClient(addr_map, client_id="fault-client", timeout=3.0)
                ops = [
                    await client.put("a", "1"),
                    await client.put("b", "2"),
                    await client.get("a"),
                    await client.put("a", "3"),
                    await client.get("a"),
                    await client.get("b"),
                ]
                for rec in ops:
                    self.assertTrue(rec.ok, f"Op failed under network faults: {rec}")
                self.assertEqual(ops[2].result, "1")
                self.assertEqual(ops[4].result, "3")
                self.assertEqual(ops[5].result, "2")

                # Clear drops and trigger final catch-up sync so any dropped Decide converges.
                proxy.update_config(FaultConfig(seed=77))
                for node in nodes.values():
                    await node.sync_from_peers()
                await self._wait_all_converged(nodes, expected_slots=6)

                self.assertEqual(check_history_consistency(client.history), [])
                self.assertGreater(proxy.stats.intercepted, 0)
                self.assertGreater(proxy.stats.delayed, 0)
            finally:
                for node in nodes.values():
                    await node.stop()
                await proxy.stop()

            merged = merge_traces([*node_traces.values(), proxy_trace])
            violations = verify_clock_condition(merged, strict_deps=True)
            self.assertEqual(violations, [], f"Clock violations: {violations}")
            event_types = {ev.event_type for ev in merged}
            self.assertIn(str(EventType.FAULT_INJECT), event_types)

    async def test_fault_proxy_partition_heal_and_crash_restart_recovery(self) -> None:
        node_ids = ("n1", "n2", "n3")
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            proxy_trace = tmp_dir / "fault-proxy.jsonl"
            node_traces = {nid: tmp_dir / f"{nid}.jsonl" for nid in node_ids}

            proxy = FaultProxy(config=FaultConfig(seed=99), trace_out=proxy_trace)
            await proxy.start()

            nodes = {
                nid: LamportKVNode(
                    nid,
                    host="127.0.0.1",
                    port=0,
                    peer_ids=node_ids,
                    trace_out=node_traces[nid],
                    proxy_addr=proxy.address,
                )
                for nid in node_ids
            }
            try:
                for node in nodes.values():
                    await node.start()
                addr_map = {nid: n.address for nid, n in nodes.items()}
                for node in nodes.values():
                    node.set_peer_addresses(addr_map)
                proxy.register_nodes(nodes, trace_paths=node_traces)

                client = LamportKVClient(
                    addr_map, client_id="recovery-client", timeout=1.2, max_rounds=3
                )

                # Phase 1: healthy baseline write
                r1 = await client.put("phase", "healthy")
                self.assertTrue(r1.ok)
                await self._wait_all_converged(nodes, expected_slots=1)

                # Phase 2: symmetric partition isolating n1 from {n2, n3}
                proxy.isolate_node("n1", node_ids)
                r2 = await client.put("phase", "partitioned")
                r3 = await client.get("phase")
                self.assertTrue(r2.ok, f"Majority write failed during partition: {r2}")
                self.assertTrue(r3.ok)
                self.assertEqual(r3.result, "partitioned")
                self.assertGreater(proxy.stats.dropped_partition, 0)

                # Heal partition and sync isolated node n1
                proxy.heal_partitions()
                await nodes["n1"].sync_from_peers()
                await self._wait_all_converged(nodes, expected_slots=3)

                # Phase 3: crash n3, commit new writes, then restart & recover n3
                await proxy.crash_node("n3")
                r4 = await client.put("after_crash", "yes")
                r5 = await client.get("after_crash")
                self.assertTrue(r4.ok)
                self.assertTrue(r5.ok)
                self.assertEqual(r5.result, "yes")

                await proxy.restart_node("n3", sync=True)
                await self._wait_all_converged(nodes, expected_slots=5)

                expected_kv = {"phase": "partitioned", "after_crash": "yes"}
                for node in nodes.values():
                    self.assertEqual(node.engine.kv_snapshot, expected_kv)
                self.assertEqual(check_history_consistency(client.history), [])
            finally:
                for node in list(nodes.values()):
                    await node.stop()
                await proxy.stop()

            merged = merge_traces([*node_traces.values(), proxy_trace])
            violations = verify_clock_condition(merged, strict_deps=True)
            self.assertEqual(violations, [], f"Clock violations: {violations}")
            event_types = {ev.event_type for ev in merged}
            for expected_ev in (
                EventType.FAULT_INJECT,
                EventType.MSG_DROP,
                EventType.NODE_CRASH,
                EventType.NODE_RECOVER,
            ):
                self.assertIn(str(expected_ev), event_types)


if __name__ == "__main__":
    unittest.main()
