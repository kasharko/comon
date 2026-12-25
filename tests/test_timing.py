import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from uuid import UUID

from comon.observations import Arm, Connection, Outcome, Session, Stage
from comon.probes import REGISTRY, FakeClock
from comon.timing import Quality, Timing

DEMO = REGISTRY["demo"]
DEVICE = UUID("00000000-0000-4000-8000-000000000001")


class TimingTests(unittest.TestCase):
    def test_wall_jump_does_not_change_intervals(self) -> None:
        clock = FakeClock(now_ms=500)
        scheduled = clock.read()
        clock.advance(12)
        start = clock.read()
        clock.jump(-5000)
        clock.advance(7)
        timing = Timing.capture(scheduled, start, clock.read())
        self.assertEqual(timing.scheduled_utc, scheduled.utc)
        self.assertEqual(timing.start_utc, start.utc)
        self.assertLess(timing.finish_utc, start.utc)
        self.assertEqual(timing.duration_ms, 7)
        self.assertEqual(timing.lateness_ms, 12)
        self.assertEqual(timing.flags, {Quality.CLOCK_JUMP, Quality.SYNC_UNKNOWN})

    def test_suspend_before_start_and_jump_during_measurement(self) -> None:
        clock = FakeClock(sync_known=True)
        scheduled = clock.read()
        clock.suspend(60000)
        clock.advance(5)
        start = clock.read()
        clock.advance(20)
        timing = Timing.capture(scheduled, start, clock.read())
        self.assertEqual(timing.flags, {Quality.SUSPEND})
        self.assertEqual(timing.lateness_ms, 5)
        self.assertEqual(
            timing.start_utc - scheduled.utc, timedelta(milliseconds=60005)
        )
        clock.jump(2000)
        both = Timing.capture(scheduled, start, clock.read())
        self.assertEqual(both.flags, {Quality.SUSPEND, Quality.CLOCK_JUMP})

    def test_idle_uses_previous_finish_and_breaks_at_suspend(self) -> None:
        clock = FakeClock()
        previous = clock.read()
        self.assertIsNone(previous.idle_since(None))
        self.assertEqual(previous.idle_since(previous), 0)
        clock.advance(500)
        clock.jump(-2000)
        self.assertEqual(clock.read().idle_since(previous), 500)
        clock.suspend(5000)
        self.assertIsNone(clock.read().idle_since(previous))

    def test_clock_tolerance_and_opposite_jumps(self) -> None:
        clock = FakeClock(sync_known=True)
        scheduled = clock.read()
        clock.jump(250)
        self.assertFalse(Timing.capture(scheduled, clock.read()).flags)
        clock.jump(1)
        start = clock.read()
        clock.jump(-251)
        self.assertEqual(
            Timing.capture(scheduled, start, clock.read()).flags, {Quality.CLOCK_JUMP}
        )

    def test_invalid_times_and_missing_finish(self) -> None:
        clock = FakeClock()
        first = clock.read()
        clock.advance(100)
        second = clock.read()
        with self.assertRaises(ValueError):
            Timing.capture(first, second, first)
        with self.assertRaises(ValueError):
            replace(first, utc=datetime(2020, 1, 1))
        partial = Timing.capture(first, second)
        self.assertIsNone(partial.duration_ms)
        self.assertIsNone(partial.finish_utc)
        self.assertIs(first.utc.tzinfo, UTC)


class AttemptTests(unittest.TestCase):
    def setUp(self) -> None:
        self.session = Session(DEVICE, {}, synthetic=True, preset_version="2")
        now = FakeClock().read()
        self.timing = Timing.capture(now, now, now)
        self.connection = Connection(
            "fixture",
            Arm.REUSE,
            selected_ip=ip_address("192.0.2.1"),
            family=4,
            interface="fixture0",
            connection_id="A",
            reused=True,
            idle_ms=1000,
        )

    def test_partial_tls_failure_then_reconnect(self) -> None:
        first = self.session.observe(
            DEMO,
            Outcome.TLS_ERROR,
            Stage.CONNECTED,
            {"demo.connect": 4},
            timing=self.timing,
            connection=replace(self.connection, reused=False),
        )
        second = self.session.observe(
            DEMO,
            Outcome.SUCCESS,
            Stage.COMPLETE,
            {"demo.connect": 6, "demo.total": 10},
            timing=self.timing,
            connection=replace(
                self.connection, connection_id="B", reused=False, idle_ms=0
            ),
            retry_of=first,
        )
        self.assertEqual((first.sequence, second.sequence), (1, 2))
        self.assertEqual((first.attempt, second.attempt), (1, 2))
        self.assertEqual(second.retry_of_sequence, first.sequence)
        self.assertEqual(first.outcome, Outcome.TLS_ERROR)
        self.assertEqual(first.last_stage, Stage.CONNECTED)
        self.assertEqual(first.values, {"demo.connect": 4, "demo.total": None})
        self.assertEqual(first.connection.connection_id, "A")
        self.assertEqual(second.connection.arm, Arm.REUSE)
        self.assertFalse(second.connection.reused)
        self.assertEqual(second.connection.connection_id, "B")
        self.assertEqual(second.connection.idle_ms, 0)
        self.assertEqual(first.session.preset_version, "2")
        self.assertTrue(first.session.os_version)
        self.assertEqual(first.probe_version, DEMO.version)

    def test_actual_reuse_and_first_after_idle(self) -> None:
        actual = self.session.observe(
            DEMO,
            Outcome.SUCCESS,
            Stage.COMPLETE,
            {},
            timing=self.timing,
            connection=self.connection,
        )
        self.assertTrue(actual.connection.reused)
        idle = Connection("idle", Arm.FIRST_AFTER_IDLE, family=6, idle_ms=300000)
        self.assertIsNone(idle.reused)
        self.assertEqual(idle.idle_ms, 300000)
        for changes in (
            {"family": 6},
            {"idle_ms": -1},
            {"connection_id": None},
            {"arm": Arm.FRESH},
        ):
            with self.assertRaises(ValueError):
                replace(self.connection, **changes)

    def test_skip_is_unmeasured_and_cannot_be_retried(self) -> None:
        connection = Connection("fixture", Arm.FRESH)
        skipped = self.session.observe(
            DEMO,
            Outcome.SKIPPED,
            Stage.NONE,
            {},
            timing=Timing.capture(FakeClock().read()),
            connection=connection,
        )
        self.assertIsNone(skipped.timing.duration_ms)
        self.assertIsNone(skipped.timing.lateness_ms)
        self.assertIsNone(skipped.connection.idle_ms)
        self.assertFalse(skipped.attempted)
        with self.assertRaises(ValueError):
            self.session.observe(
                DEMO,
                Outcome.TIMEOUT,
                Stage.NONE,
                {},
                timing=self.timing,
                connection=connection,
                retry_of=skipped,
            )

    def test_reject_retry_with_changed_target_or_without_dispatch(self) -> None:
        first = self.session.observe(
            DEMO,
            Outcome.TIMEOUT,
            Stage.NONE,
            {},
            timing=self.timing,
            connection=self.connection,
        )
        with self.assertRaises(ValueError):
            self.session.observe(
                DEMO,
                Outcome.TIMEOUT,
                Stage.NONE,
                {},
                timing=self.timing,
                connection=replace(self.connection, target_id="other"),
                retry_of=first,
            )
        with self.assertRaises(ValueError):
            self.session.observe(
                DEMO,
                Outcome.SKIPPED,
                Stage.NONE,
                {},
                timing=Timing.capture(FakeClock().read()),
                connection=self.connection,
                retry_of=first,
            )

    def test_reject_foreign_retry(self) -> None:
        first = self.session.observe(
            DEMO,
            Outcome.TIMEOUT,
            Stage.CONNECTED,
            {},
            timing=self.timing,
            connection=self.connection,
        )
        other = Session(DEVICE, {}, synthetic=True)
        with self.assertRaises(ValueError):
            other.observe(
                DEMO,
                Outcome.SUCCESS,
                Stage.COMPLETE,
                {},
                timing=self.timing,
                connection=self.connection,
                retry_of=first,
            )

    def test_unstarted_timing_cannot_have_execution_data(self) -> None:
        scheduled = Timing.capture(FakeClock().read())
        for field in ("duration_ms", "lateness_ms", "finish_utc"):
            value = scheduled.scheduled_utc if field == "finish_utc" else 0
            with self.subTest(field=field), self.assertRaises(ValueError):
                replace(scheduled, **{field: value})

    def test_retry_must_reference_an_earlier_sequence(self) -> None:
        def timeout(previous=None):
            return self.session.observe(
                DEMO,
                Outcome.TIMEOUT,
                Stage.NONE,
                {},
                timing=self.timing,
                connection=self.connection,
                retry_of=previous,
            )

        first = timeout()
        for sequence in (0, first.sequence + 1):
            with self.subTest(sequence=sequence), self.assertRaises(ValueError):
                timeout(replace(first, sequence=sequence))
        second = timeout(first)
        third = timeout(second)
        self.assertEqual(
            (third.sequence, third.attempt, third.retry_of_sequence), (3, 3, 2)
        )
