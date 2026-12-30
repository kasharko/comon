import unittest
from dataclasses import replace
from unittest.mock import Mock

from comon.interface_counters import CounterDelta, CounterSnapshot, InterfaceCounters
from comon.timing import FakeClock


class InterfaceCounterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.start = CounterSnapshot("lan", self.clock.read(), 100, 200, 3, 4)
        self.clock.advance(1250)
        self.clock.jump(-5000)
        self.end = CounterSnapshot("lan", self.clock.read(), 125, 270, 4, 6)

    def test_baseline_then_increments_then_zero_despite_wall_clock_jump(self) -> None:
        self.clock.advance(500)
        idle = replace(self.end, reading=self.clock.read())
        counters = InterfaceCounters(iter([self.start, self.end, idle]).__next__)
        self.assertEqual(counters.sample(), CounterDelta())
        self.assertEqual(counters.sample(), CounterDelta(1250, 25, 70, 1, 2))
        self.assertEqual(counters.sample(), CounterDelta(500, 0, 0, 0, 0))

    def test_missing_snapshot_requires_new_baseline(self) -> None:
        self.clock.advance(100)
        fresh = replace(self.end, reading=self.clock.read(), sent_bytes=280)
        source = iter([self.start, None, self.end, fresh])
        counters = InterfaceCounters(source.__next__)
        for _ in range(3):
            self.assertEqual(counters.sample(), CounterDelta())
        self.assertEqual(counters.sample(), CounterDelta(100, 0, 10, 0, 0))

    def test_source_error_propagates_and_breaks_continuity(self) -> None:
        source = Mock(side_effect=[self.start, OSError("read failed"), self.end])
        counters = InterfaceCounters(source)
        counters.sample()
        with self.assertRaises(OSError):
            counters.sample()
        self.assertEqual(counters.sample(), CounterDelta())

    def test_missing_field_only_interrupts_that_counter(self) -> None:
        self.clock.advance(100)
        partial = replace(self.end, received_errors=None)
        restored = replace(self.end, reading=self.clock.read())
        self.clock.advance(200)
        fresh = replace(restored, reading=self.clock.read(), received_errors=5)
        source = iter([self.start, partial, restored, fresh])
        counters = InterfaceCounters(source.__next__)
        counters.sample()
        self.assertEqual(counters.sample(), CounterDelta(1250, 25, 70, None, 2))
        self.assertEqual(counters.sample(), CounterDelta(100, 0, 0, None, 0))
        self.assertEqual(counters.sample(), CounterDelta(200, 0, 0, 1, 0))

    def test_discontinuities_restart_the_entire_baseline(self) -> None:
        self.clock.suspend(60000)
        cases = {
            "reset": (self.start, replace(self.end, sent_errors=0)),
            "rollover": (
                replace(self.start, received_bytes=2**32 - 1),
                self.end,
            ),
            "switch": (self.start, replace(self.end, interface="vpn")),
            "resume": (self.start, replace(self.end, reading=self.clock.read())),
            "same tick": (self.start, replace(self.end, reading=self.start.reading)),
            "backwards": (self.end, replace(self.end, reading=self.start.reading)),
        }
        for reason, (before, after) in cases.items():
            with self.subTest(reason=reason):
                later = replace(
                    after.reading, monotonic_ms=after.reading.monotonic_ms + 10
                )
                fresh = replace(after, reading=later, sent_bytes=271)
                counters = InterfaceCounters(iter([before, after, fresh]).__next__)
                counters.sample()
                self.assertEqual(counters.sample(), CounterDelta())
                self.assertEqual(counters.sample(), CounterDelta(10, 0, 1, 0, 0))
