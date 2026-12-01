"""Unit tests for lamportkv.clock."""

from __future__ import annotations

import unittest

from lamportkv.clock import LamportClock, LamportTimestamp


class TestLamportTimestamp(unittest.TestCase):
    def test_total_order_comparison(self) -> None:
        t1 = LamportTimestamp(1, "n1")
        t2 = LamportTimestamp(1, "n2")
        t3 = LamportTimestamp(2, "n1")
        self.assertLess(t1, t2)
        self.assertLess(t2, t3)
        self.assertEqual(sorted([t3, t2, t1]), [t1, t2, t3])

    def test_roundtrip_dict(self) -> None:
        ts = LamportTimestamp(42, "node-a")
        self.assertEqual(LamportTimestamp.from_dict(ts.to_dict()), ts)

    def test_invalid_values_raise(self) -> None:
        with self.assertRaises(ValueError):
            LamportTimestamp(-1, "n1")
        with self.assertRaises(ValueError):
            LamportTimestamp(0, "")


class TestLamportClock(unittest.TestCase):
    def test_initial_state_and_validation(self) -> None:
        clock = LamportClock("n1")
        self.assertEqual(clock.node_id, "n1")
        self.assertEqual(clock.time, 0)
        self.assertEqual(clock.timestamp, LamportTimestamp(0, "n1"))

        with self.assertRaises(ValueError):
            LamportClock("")
        with self.assertRaises(ValueError):
            LamportClock("n1", initial_time=-5)

    def test_tick_and_send_event_advance_monotonically(self) -> None:
        clock = LamportClock("n1")
        self.assertEqual(clock.tick(), 1)
        self.assertEqual(clock.send_event(), 2)
        self.assertEqual(clock.tick(), 3)
        self.assertEqual(clock.time, 3)

    def test_on_receive_max_plus_one_rule(self) -> None:
        clock = LamportClock("n2")
        self.assertEqual(clock.tick(), 1)

        # Remote timestamp is ahead: max(1, 10) + 1 = 11
        self.assertEqual(clock.on_receive(10), 11)
        # Remote timestamp is behind: max(11, 4) + 1 = 12
        self.assertEqual(clock.on_receive(4), 12)
        # Remote timestamp equals local: max(12, 12) + 1 = 13
        self.assertEqual(clock.on_receive(12), 13)

        with self.assertRaises(ValueError):
            clock.on_receive(-1)

    def test_stamped_helpers_preserve_clock_condition(self) -> None:
        c1 = LamportClock("n1")
        c2 = LamportClock("n2")

        send_ts = c1.stamped_send()
        recv_ts = c2.stamped_receive(send_ts.time)

        self.assertLess(send_ts.time, recv_ts.time)
        self.assertEqual(send_ts, LamportTimestamp(1, "n1"))
        self.assertEqual(recv_ts, LamportTimestamp(2, "n2"))


if __name__ == "__main__":
    unittest.main()
