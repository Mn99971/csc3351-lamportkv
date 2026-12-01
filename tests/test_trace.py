"""Unit tests for lamportkv.trace."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from lamportkv.clock import LamportClock
from lamportkv.trace import (
    EventType,
    TraceEvent,
    TraceLogger,
    load_trace_jsonl,
    merge_traces,
    verify_clock_condition,
)


class TestTraceLoggerAndVerification(unittest.TestCase):
    def test_single_node_stream_export_and_reload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            trace_path = Path(tmp) / "n1.jsonl"
            with TraceLogger("n1", output_path=trace_path) as logger:
                e1 = logger.log_local(EventType.NODE_START, {"port": 5001})
                e2 = logger.log_send({"to": "n2", "msg": "Prepare", "bal": 1})

            self.assertEqual(e1.event_id, "n1:1")
            self.assertEqual(e1.causal_deps, ())
            self.assertEqual(e2.event_id, "n1:2")
            self.assertEqual(e2.causal_deps, ("n1:1",))

            loaded = load_trace_jsonl(trace_path)
            self.assertEqual(len(loaded), 2)
            self.assertEqual(loaded[0].event_id, "n1:1")
            self.assertEqual(loaded[1].payload["msg"], "Prepare")
            self.assertEqual(verify_clock_condition(loaded, strict_deps=True), [])

    def test_multi_node_causal_trace_merge_and_verify(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p1 = Path(tmp) / "n1.jsonl"
            p2 = Path(tmp) / "n2.jsonl"

            n1 = TraceLogger("n1", clock=LamportClock("n1"), output_path=p1)
            n2 = TraceLogger("n2", clock=LamportClock("n2"), output_path=p2)
            try:
                # n1 executes local work, then sends Prepare to n2
                n1.log_local(EventType.NODE_START)
                n1.log_local(EventType.LOCAL, {"step": "init"})
                send_ev = n1.log_send(
                    {"to": "n2", "type": "1a", "bal": 1},
                    event_type=EventType.PAXOS_PREPARE,
                )

                # n2 starts independently, then receives n1's message
                n2.log_local(EventType.NODE_START)
                recv_ev = n2.log_receive(
                    remote_ts=send_ev.lamport_ts,
                    payload={"from": "n1", "type": "1a", "bal": 1},
                    event_type=EventType.PAXOS_PROMISE,
                    sender_event_id=send_ev.event_id,
                )
            finally:
                n1.close()
                n2.close()

            self.assertEqual(send_ev.lamport_ts, 3)
            self.assertEqual(recv_ev.lamport_ts, 4)
            self.assertIn(send_ev.event_id, recv_ev.causal_deps)

            merged = merge_traces([p2, p1])
            self.assertEqual(len(merged), 5)
            # Check total Lamport ordering
            keys = [ev.sort_key for ev in merged]
            self.assertEqual(keys, sorted(keys))
            # Check zero causal violations
            violations = verify_clock_condition(merged, strict_deps=True)
            self.assertEqual(violations, [])

    def test_verify_clock_condition_detects_violation(self) -> None:
        e_send = TraceEvent(
            lamport_ts=5,
            node_id="n1",
            event_type=EventType.MSG_SEND,
            payload={"to": "n2"},
        )
        # Buggy receiver failed to advance clock past sender's timestamp (4 <= 5)
        e_bad_recv = TraceEvent(
            lamport_ts=4,
            node_id="n2",
            event_type=EventType.MSG_RECV,
            payload={"from": "n1"},
            causal_deps=(e_send.event_id,),
        )
        violations = verify_clock_condition([e_send, e_bad_recv], strict_deps=True)
        self.assertEqual(len(violations), 1)
        self.assertEqual(violations[0].event_id, "n2:4")
        self.assertEqual(violations[0].related_event_id, "n1:5")

    def test_verify_clock_condition_detects_missing_dep_when_strict(self) -> None:
        orphan = TraceEvent(
            lamport_ts=3,
            node_id="n2",
            event_type=EventType.MSG_RECV,
            causal_deps=("n1:2",),
        )
        self.assertEqual(verify_clock_condition([orphan], strict_deps=False), [])
        strict_violations = verify_clock_condition([orphan], strict_deps=True)
        self.assertEqual(len(strict_violations), 1)
        self.assertEqual(strict_violations[0].related_event_id, "n1:2")

    def test_export_jsonl_method(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            export_path = Path(tmp) / "exported.jsonl"
            logger = TraceLogger("n3", include_wall_time=False)
            logger.log_local(EventType.LOCAL, {"k": "v"})
            logger.export_jsonl(export_path)

            loaded = load_trace_jsonl(export_path)
            self.assertEqual(len(loaded), 1)
            self.assertIsNone(loaded[0].wall_time_ns)
            self.assertEqual(loaded[0].payload, {"k": "v"})


if __name__ == "__main__":
    unittest.main()
