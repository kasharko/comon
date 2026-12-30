import json
import unittest
from unittest.mock import patch

from comon.budgets import DiskSpace, attempt_cost, estimate_resources
from comon.configuration import parse_configuration
from comon.scheduler import Scheduler
from comon.timing import FakeClock

DISK = DiskSpace(10**10, 8 * 10**9)


def settings(
    n=1, *, names=False, local=False, interval=5, attempts=1, duration=60, **kw
):
    targets = [
        {
            "id": f"t{i}",
            "host": f"a{i}.example.com" if names else f"1.1.1.{i + 1}",
            "families": [4],
        }
        for i in range(n)
    ]
    probes = (
        [
            {
                "id": "tcp",
                "targets": [t["id"] for t in targets],
                "interval_s": interval,
                "max_attempts": attempts,
            }
        ]
        if n
        else []
    )
    if local:
        probes.append({"id": "demo", "interval_s": 1})
    return parse_configuration(
        json.dumps(
            {
                "schema_version": "1.0",
                "duration_s": duration,
                "targets": targets,
                "probes": probes,
                **kw,
            }
        )
    )


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()

    def make(self, config, **kwargs):
        return Scheduler(config, self.clock.read, disk=DISK, **kwargs)

    def test_controls_require_an_enabled_target(self):
        config = settings()
        with self.assertRaisesRegex(ValueError, "Unknown control target"):
            self.make(config, control_targets=["t0", "typo"])
        with self.assertRaisesRegex(ValueError, "Unknown control target"):
            self.make(config.model_copy(update={"targets": ()}), control_targets=["t0"])
        disabled = config.probes[0].model_copy(update={"enabled": False})
        with self.assertRaisesRegex(ValueError, "Unknown control target"):
            self.make(
                config.model_copy(update={"probes": (disabled,)}),
                control_targets=["t0"],
            )

    def test_stagger_token_bucket_and_global_concurrency(self):
        scheduler = self.make(settings(5))
        starts = []
        for t in (0, 100, 200, 300, 400, 1000, 2000, 3000):
            self.clock.advance(t - self.clock.now_ms)
            step = scheduler.advance()
            starts.extend(step.starts)
        self.assertEqual([x.start_ms for x in starts], [0, 100, 1000, 2000])
        self.assertEqual(scheduler.in_flight, 4)
        scheduler.finish(starts[0].id)
        self.assertEqual(scheduler.advance().starts[0].start_ms, 3000)

    def test_aliases_share_concurrency_and_start_spacing(self):
        scheduler = self.make(settings(3, names=True, interval=20))
        starts = []
        with patch("socket.getaddrinfo", side_effect=AssertionError):
            for _ in range(25):
                step = scheduler.advance()
                for work in step.starts:
                    if work.operation.probe_id == "resolve":
                        scheduler.finish(work.id, addresses=("8.8.8.8",))
                    else:
                        starts.append(work)
                if self.clock.now_ms >= 6000:
                    break
                self.clock.advance(
                    min(step.delay_ms, 6000 - self.clock.now_ms)
                    if not step.starts
                    else 0
                )
        self.assertEqual([w.start_ms for w in starts], [2000, 4000])
        self.assertEqual(scheduler.in_flight, 2)
        scheduler.finish(starts[0].id)
        third = scheduler.advance().starts[0]
        self.assertEqual(third.address, "8.8.8.8")
        self.assertEqual(third.start_ms, 6000)

    def test_mixed_and_wrong_family_answers_suppress_tcp(self):
        for answers in [
            ("8.8.8.8", "127.0.0.1"),
            ("::1",),
            ("2606:4700:4700::1111",),
            ("bad",),
            (),
        ]:
            scheduler = self.make(settings(names=True))
            lookup = scheduler.advance().starts[0]
            scheduler.finish(lookup.id, addresses=answers)
            step = scheduler.advance()
            self.assertFalse(step.starts)
            self.assertEqual(step.skipped[0].reason, "invalid_resolution")

    def test_suspend_discards_old_work_and_counts_towards_end(self):
        scheduler = self.make(settings(duration=30))
        first = scheduler.advance().starts[0]
        self.clock.suspend(16000)
        step = scheduler.advance()
        self.assertFalse(step.starts)
        self.assertEqual(step.cancel, (first.id,))
        self.assertEqual([(s.reason, s.count) for s in step.skipped], [("suspend", 3)])
        scheduler.finish(first.id)
        self.assertEqual(scheduler.advance().delay_ms, 4000)
        self.clock.advance(4000)
        self.assertEqual(scheduler.advance().starts[0].scheduled_ms, 20000)
        self.clock.suspend(11000)
        self.assertTrue(scheduler.advance().cancel)
        self.assertFalse(scheduler.advance().starts)

    def test_jump_does_not_move_schedule_and_late_work_is_coalesced(self):
        scheduler = self.make(settings())
        scheduler.finish(scheduler.advance().starts[0].id)
        self.clock.jump(900000)
        self.assertEqual(scheduler.advance().delay_ms, 5000)
        self.clock.advance(16200)
        step = scheduler.advance()
        self.assertEqual(step.skipped[0].count, 3)
        self.assertEqual(step.skipped[0].reason, "missed_deadline")
        self.assertFalse(step.starts)
        self.assertEqual(step.delay_ms, 3800)

    def test_timeout_keeps_capacity_until_acknowledged(self):
        scheduler = self.make(settings())
        work = scheduler.advance().starts[0]
        self.assertEqual(work.deadline_ms, 5000)
        self.clock.advance(5000)
        step = scheduler.advance()
        self.assertEqual(step.cancel, (work.id,))
        self.assertFalse(step.starts)
        self.assertEqual(scheduler.in_flight, 1)
        self.assertEqual(step.skipped[0].reason, "overlap")
        scheduler.finish(work.id)
        self.assertEqual(scheduler.in_flight, 0)

    def test_cleanup_defers_reservations_until_next_decision(self):
        config = settings(local=True, duration=6)
        probes = tuple(
            p.model_copy(update={"interval_s": 4}) if p.id == "demo" else p
            for p in config.probes
        )
        scheduler = self.make(config.model_copy(update={"probes": probes}))
        for work in scheduler.advance().starts:
            scheduler.finish(work.id)
        self.clock.advance(4000)
        (demo,) = scheduler.advance().starts
        reserved = scheduler.reserved_database_bytes
        self.clock.advance(1000)
        step = scheduler.advance()
        self.assertEqual(step.cancel, (demo.id,))
        self.assertFalse(step.starts)
        self.assertEqual(scheduler.in_flight, 1)
        self.assertEqual(scheduler.reserved_database_bytes, reserved)
        self.assertEqual(scheduler.estimated_traffic_bytes, 1024)
        self.clock.advance(1200)
        scheduler.finish(demo.id, success=False)
        (skip,) = scheduler.advance().skipped
        self.assertEqual(skip.reason, "missed_deadline")
        self.assertEqual(scheduler.in_flight, 0)
        self.assertEqual(scheduler.estimated_traffic_bytes, 1024)

    def test_stop_and_duration_bound(self):
        scheduler = self.make(settings(duration=1))
        work = scheduler.advance().starts[0]
        self.assertEqual(work.deadline_ms, 1000)
        self.assertEqual(scheduler.cancel(), (work.id,))
        self.assertEqual(scheduler.cancel(), ())
        scheduler.finish(work.id)
        self.assertIsNone(scheduler.advance().delay_ms)
        with self.assertRaises(KeyError):
            scheduler.finish(work.id)

    def test_traffic_reserved_before_dispatch_and_local_continues(self):
        scheduler = self.make(settings(2, local=True, daily_traffic_bytes=1024))
        first = scheduler.advance()
        for work in first.starts:
            scheduler.finish(work.id, observed_bytes=0)
        self.clock.advance(100)
        step = scheduler.advance()
        self.assertIn("daily_traffic", [s.reason for s in step.skipped])
        self.assertEqual(scheduler.estimated_traffic_bytes, 1024)
        self.clock.advance(900)
        self.assertEqual(scheduler.advance().starts[0].operation.probe_id, "demo")

    def test_disk_and_recording_caps_prevent_start(self):
        scheduler = self.make(settings(recording_limit_bytes=1))
        self.assertEqual(scheduler.advance().skipped[0].reason, "recording_limit")
        scheduler = self.make(settings())
        step = scheduler.advance(disk=DiskSpace(10**10, 1))
        self.assertEqual(step.skipped[0].reason, "disk")
        self.assertEqual(scheduler.estimated_traffic_bytes, 0)

    def test_disk_refresh_does_not_charge_recorded_growth_twice(self):
        config = settings(0, local=True, duration=10000)
        estimate = estimate_resources(config, DISK).conservative
        free = DISK.reserve + estimate.wal_bytes + estimate.log_bytes
        disk = DiskSpace(DISK.total, free + estimate.database_bytes + 1)
        for period in (None, 1, 137):
            with self.subTest(refresh_period=period):
                clock = FakeClock()
                scheduler = Scheduler(config, clock.read, disk=disk)
                for index in range(config.duration_s):
                    reading = None
                    if period and index % period == 0:
                        # Model all previous reservations as physically allocated.
                        reading = DiskSpace(
                            disk.total, disk.free - scheduler.reserved_database_bytes
                        )
                    step = scheduler.advance(disk=reading)
                    self.assertFalse(step.skipped, f"Unexpected skip at {index}")
                    (work,) = step.starts
                    scheduler.finish(work.id)
                    clock.advance(1000)
                self.assertEqual(
                    scheduler.reserved_database_bytes, estimate.database_bytes
                )

    def test_disk_refresh_keeps_active_reservations_under_external_pressure(self):
        config = settings(2)
        estimate = estimate_resources(config, DISK).conservative
        scheduler = self.make(config)
        (first,) = scheduler.advance().starts
        _, cost = attempt_cost(first.operation)
        reserved = scheduler.reserved_database_bytes
        self.clock.advance(100)
        # Two attempts would leave exactly the protected reserve.
        free = DISK.reserve + estimate.wal_bytes + estimate.log_bytes + 2 * cost
        step = scheduler.advance(disk=DiskSpace(DISK.total, free))
        self.assertFalse(step.starts)
        self.assertEqual([skip.reason for skip in step.skipped], ["disk"])
        self.assertEqual(scheduler.reserved_database_bytes, reserved)
        self.assertEqual(scheduler.in_flight, 1)
        self.assertEqual(scheduler.estimated_traffic_bytes, 1024)

    def test_disk_refresh_reserves_new_growth_until_next_reading(self):
        config = settings(0, local=True)
        preview = estimate_resources(config, DISK)
        estimate = preview.conservative
        _, cost = attempt_cost(preview.plan.operations[0])
        scheduler = self.make(config)
        (first,) = scheduler.advance().starts
        scheduler.finish(first.id)
        self.clock.advance(1000)
        # A fresh reading leaves room for just one further attempt.
        free = DISK.reserve + estimate.wal_bytes + estimate.log_bytes + cost + 1
        step = scheduler.advance(disk=DiskSpace(DISK.total, free))
        self.assertFalse(step.skipped)
        (second,) = step.starts
        scheduler.finish(second.id)
        self.clock.advance(1000)
        self.assertEqual([s.reason for s in scheduler.advance().skipped], ["disk"])

    def test_disk_refresh_keeps_lifetime_recording_limit(self):
        limit = estimate_resources(
            settings(duration=5), DISK
        ).conservative.database_bytes
        scheduler = self.make(settings(recording_limit_bytes=limit))
        (first,) = scheduler.advance().starts
        scheduler.finish(first.id)
        self.clock.advance(5000)
        step = scheduler.advance(disk=DISK)
        self.assertEqual([skip.reason for skip in step.skipped], ["recording_limit"])
        self.assertEqual(scheduler.reserved_database_bytes, limit)

    def test_disk_reservation_survives_cleanup_until_commit_and_refresh(self):
        config = settings(interval=10, attempts=2, duration=10)
        preview = estimate_resources(config, DISK)
        high = preview.conservative
        traffic, cost = attempt_cost(preview.plan.operations[0])
        floor = DISK.reserve + high.wal_bytes + high.log_bytes
        for spare, committed in ((0, False), (1, False), (0, True)):
            with self.subTest(spare=spare, committed=committed):
                scheduler = self.make(config)
                (first,) = scheduler.advance().starts
                before_retry = scheduler.reserved_database_bytes
                self.clock.advance(5000)
                # Setup is on disk. The active attempt still needs its space.
                pressure = DiskSpace(DISK.total, floor + 2 * cost + spare)
                self.assertEqual(scheduler.advance(disk=pressure).cancel, (first.id,))
                self.clock.advance(251)
                self.assertTrue(scheduler.finish(first.id, success=False, retry=True))
                # While the failed sample is queued the old reservation must stand.
                # After commit, model actual growth one byte below the estimate.
                fresh = (
                    DiskSpace(DISK.total, pressure.free - cost + 1)
                    if committed
                    else None
                )
                step = scheduler.advance(disk=fresh)
                if committed or spare:
                    (retry,) = step.starts
                    self.assertEqual(retry.attempt, 2)
                    self.assertEqual(
                        scheduler.reserved_database_bytes, high.database_bytes
                    )
                    self.assertEqual(scheduler.estimated_traffic_bytes, 2 * traffic)
                    scheduler.finish(retry.id)
                else:
                    self.assertFalse(step.starts)
                    self.assertEqual([s.reason for s in step.skipped], ["disk"])
                    self.assertEqual(scheduler.reserved_database_bytes, before_retry)
                    self.assertEqual(scheduler.estimated_traffic_bytes, traffic)

    def test_lookup_and_tcp_retries_charge_observed_excess_once(self):
        for excess, headroom in ((0, 0), (1, 0), (1, 1)):
            with self.subTest(excess=excess, headroom=headroom):
                config = settings(
                    names=True,
                    interval=20,
                    duration=10,
                    attempts=2,
                    daily_traffic_bytes=3072 + headroom,
                )
                scheduler = self.make(config)
                (lookup,) = scheduler.advance().starts
                scheduler.finish(lookup.id, retry=True, observed_bytes=512 + excess)
                self.clock.advance(2000)
                (retry,) = scheduler.advance().starts
                self.assertEqual(
                    (retry.operation.probe_id, retry.attempt), ("resolve", 2)
                )
                scheduler.finish(retry.id, addresses=("1.1.1.1",), observed_bytes=512)
                self.clock.advance(2000)
                (tcp,) = scheduler.advance().starts
                scheduler.finish(tcp.id, retry=True, observed_bytes=100)
                self.clock.advance(2000)
                step = scheduler.advance()
                self.assertEqual(scheduler.observed_traffic_bytes, 1124 + excess)
                if excess > headroom:
                    self.assertFalse(step.starts)
                    self.assertEqual(
                        [s.reason for s in step.skipped], ["daily_traffic"]
                    )
                    self.assertEqual(scheduler.estimated_traffic_bytes, 2048)
                else:
                    (last,) = step.starts
                    self.assertEqual(
                        (last.operation.probe_id, last.attempt), ("tcp", 2)
                    )
                    self.assertEqual(scheduler.estimated_traffic_bytes, 3072)
                    scheduler.finish(last.id)

    def test_retry_uses_both_limiters_and_budget(self):
        scheduler = self.make(settings(attempts=2))
        first = scheduler.advance().starts[0]
        scheduler.finish(first.id, retry=True, observed_bytes=1400)
        self.assertEqual(scheduler.advance().delay_ms, 2000)
        self.clock.advance(2000)
        retry = scheduler.advance().starts[0]
        self.assertEqual(retry.attempt, 2)
        self.assertEqual(scheduler.estimated_traffic_bytes, 2048)
        self.assertEqual(scheduler.observed_traffic_bytes, 1400)
        scheduler.finish(retry.id, retry=True)
        self.assertFalse(scheduler.advance().starts)

    def test_fairness_and_control_slot(self):
        scheduler = self.make(settings(5), control_targets={"t4"})
        seen = []
        for _ in range(80):
            step = scheduler.advance()
            seen.extend(step.starts)
            for work_id in step.cancel:
                scheduler.finish(work_id)
            if step.delay_ms is None:
                break
            self.clock.advance(step.delay_ms if not step.cancel else 0)
        self.assertEqual(seen[3].operation.target_id, "t4")
        self.assertEqual(
            {w.operation.target_id for w in seen}, {f"t{i}" for i in range(5)}
        )

    def test_observed_excess_blocks_further_remote_work(self):
        scheduler = self.make(settings(2, daily_traffic_bytes=2048))
        first = scheduler.advance().starts[0]
        scheduler.finish(first.id, observed_bytes=1700)
        self.clock.advance(100)
        step = scheduler.advance()
        self.assertFalse(step.starts)
        self.assertEqual(step.skipped[0].reason, "daily_traffic")
        self.assertEqual(scheduler.estimated_traffic_bytes, 1024)

    def test_timeout_retry_requires_acknowledgement(self):
        scheduler = self.make(settings(interval=20, attempts=2))
        first = scheduler.advance().starts[0]
        self.clock.advance(5000)
        self.assertEqual(scheduler.advance().cancel, (first.id,))
        scheduler.finish(first.id, retry=True)
        self.assertEqual(scheduler.advance().starts[0].attempt, 2)

    def test_slow_cleanup_preserves_retry_but_drops_stale_release(self):
        scheduler = self.make(settings(interval=10, attempts=2, local=True))
        demo, tcp = scheduler.advance().starts
        scheduler.finish(demo.id)
        for _ in range(4):
            self.clock.advance(1000)
            (demo,) = scheduler.advance().starts
            scheduler.finish(demo.id)
        self.clock.advance(1000)
        self.assertEqual(scheduler.advance().cancel, (tcp.id,))
        self.clock.advance(251)
        self.assertTrue(scheduler.finish(tcp.id, retry=True))
        step = scheduler.advance()
        (skip,) = step.skipped
        self.assertEqual(skip.operation.probe_id, "demo")
        self.assertEqual((skip.scheduled_ms, skip.reason), (5000, "missed_deadline"))
        (retry,) = step.starts
        self.assertEqual(retry.operation, tcp.operation)
        self.assertEqual(
            (retry.scheduled_ms, retry.start_ms, retry.attempt), (0, 5251, 2)
        )
        scheduler.finish(retry.id)
        self.assertEqual(scheduler.advance().delay_ms, 749)

    def test_lookup_retry_does_not_lose_its_waiting_consumer_during_cleanup(self):
        scheduler = self.make(settings(names=True, interval=20, attempts=2))
        (lookup,) = scheduler.advance().starts
        self.clock.advance(5000)
        self.assertEqual(scheduler.advance().cancel, (lookup.id,))
        self.clock.advance(251)
        self.assertTrue(scheduler.finish(lookup.id, retry=True))
        step = scheduler.advance()
        self.assertFalse(step.skipped)
        (retry,) = step.starts
        self.assertEqual((retry.operation, retry.attempt), (lookup.operation, 2))

    def test_cleanup_cannot_retry_past_end_or_next_release(self):
        for duration in (8, 20):
            with self.subTest(duration=duration):
                scheduler = self.make(
                    settings(interval=10, attempts=2, duration=duration)
                )
                (first,) = scheduler.advance().starts
                self.clock.advance(5000)
                self.assertEqual(scheduler.advance().cancel, (first.id,))
                self.clock.advance(5100)
                self.assertFalse(scheduler.finish(first.id, retry=True))
                step = scheduler.advance()
                if duration == 8:
                    self.assertFalse(step.starts)
                    self.assertIsNone(step.delay_ms)
                else:
                    (following,) = step.starts
                    self.assertEqual(
                        (following.scheduled_ms, following.attempt), (10000, 1)
                    )

    def test_retry_after_cleanup_still_checks_limits_and_late_wakes(self):
        one = estimate_resources(settings(duration=5), DISK).conservative
        for reason, limits in (
            ("daily_traffic", {"daily_traffic_bytes": one.traffic_bytes}),
            ("recording_limit", {"recording_limit_bytes": one.database_bytes}),
            ("missed_deadline", {}),
        ):
            with self.subTest(reason=reason):
                scheduler = self.make(settings(interval=10, attempts=2, **limits))
                (first,) = scheduler.advance().starts
                self.clock.advance(5000)
                self.assertEqual(scheduler.advance().cancel, (first.id,))
                self.clock.advance(251)
                self.assertTrue(scheduler.finish(first.id, retry=True))
                if reason == "missed_deadline":
                    self.clock.advance(251)
                step = scheduler.advance()
                self.assertFalse(step.starts)
                self.assertEqual([skip.reason for skip in step.skipped], [reason])
                self.assertEqual(scheduler.estimated_traffic_bytes, one.traffic_bytes)
                self.assertEqual(scheduler.reserved_database_bytes, one.database_bytes)

    def test_refuse_excessive_rate_with_alternative(self):
        for config in [settings(6), settings(names=True, attempts=2)]:
            with self.assertRaisesRegex(ValueError, "interval"):
                self.make(config)
        self.make(settings(6, interval=10))
        self.make(settings(interval=10, names=True, attempts=2))

    def test_resolver_changes_between_cycles(self):
        scheduler = self.make(settings(names=True, interval=20))
        for ip in ("1.1.1.1", "8.8.8.8"):
            lookup = scheduler.advance().starts[0]
            scheduler.finish(lookup.id, addresses=(ip,))
            self.clock.advance(2000)
            tcp = scheduler.advance().starts[0]
            self.assertEqual(tcp.address, ip)
            scheduler.finish(tcp.id)
            self.clock.advance(18000)

    def test_dual_family_waits_for_other_family(self):
        config = settings(names=True, interval=20)
        target = config.targets[0].model_copy(update={"families": (4, 6)})
        scheduler = self.make(config.model_copy(update={"targets": (target,)}))
        first = scheduler.advance().starts[0]
        self.clock.advance(100)
        self.assertFalse(scheduler.advance().skipped)
        scheduler.finish(first.id, addresses=("1.1.1.1",))
        self.clock.advance(1900)
        self.assertEqual(len(scheduler.advance().starts), 1)

    def test_rolling_budget_expires_after_one_day(self):
        scheduler = self.make(settings(duration=86410, daily_traffic_bytes=1024))
        scheduler.finish(scheduler.advance().starts[0].id)
        self.clock.suspend(86399000)
        scheduler.advance()
        self.clock.advance(1000)
        self.assertEqual(len(scheduler.advance().starts), 1)

    def test_preview_identifies_rate_conflict_even_for_short_run(self):
        result = estimate_resources(settings(6, duration=1), DISK)
        self.assertFalse(result.fits)
        self.assertEqual(result.violations, ("rate_limit",))
        self.assertEqual(result.plan.preview()["required_interval_factor"], 2)
        self.assertIsNone(result.suggested_duration_s)

    def test_disk_reserves_room_for_wal_and_logs(self):
        disk = DiskSpace(DISK.total, DISK.reserve + 1024**2)
        step = self.make(settings()).advance(disk=disk)
        self.assertFalse(step.starts)
        self.assertEqual(step.skipped[0].reason, "disk")

    def test_no_retry_after_short_suspend(self):
        scheduler = self.make(settings(attempts=2, interval=20))
        first = scheduler.advance().starts[0]
        self.clock.suspend(3000)
        self.assertEqual(scheduler.advance().cancel, (first.id,))
        scheduler.finish(first.id, retry=True)
        self.assertEqual(scheduler.advance().delay_ms, 17000)

    def test_late_wake_does_not_replay_waiting_starts(self):
        scheduler = self.make(settings(4, interval=20))
        for t in (0, 100, 200, 300):
            self.clock.advance(t - self.clock.now_ms)
            for work in scheduler.advance().starts:
                scheduler.finish(work.id)
        self.clock.advance(5000)
        step = scheduler.advance()
        self.assertFalse(step.starts)
        self.assertEqual([s.reason for s in step.skipped], ["missed_deadline"] * 2)

    def test_all_families_accounted_for_in_short_run(self):
        config = settings(8, names=True, interval=60, duration=1)
        targets = tuple(
            t.model_copy(update={"families": (4, 6)}) for t in config.targets
        )
        scheduler = self.make(config.model_copy(update={"targets": targets}))
        self.clock.suspend(1000)
        self.assertEqual(sum(s.count for s in scheduler.advance().skipped), 32)

    def test_stop_during_lookup_cleanup_rejects_answer_and_retry(self):
        scheduler = self.make(settings(names=True, interval=20, attempts=2))
        (lookup,) = scheduler.advance().starts
        self.clock.advance(5000)
        self.assertEqual(scheduler.advance().cancel, (lookup.id,))
        self.clock.advance(251)
        self.assertEqual(scheduler.cancel(), ())
        self.assertFalse(
            scheduler.finish(lookup.id, addresses=("1.1.1.1",), retry=True)
        )
        self.assertEqual(scheduler.in_flight, 0)
        step = scheduler.advance()
        self.assertFalse(step.starts)
        self.assertIsNone(step.delay_ms)

    def test_lookup_result_after_recording_end_cannot_release_tcp(self):
        scheduler = self.make(settings(names=True, interval=20, duration=3))
        (lookup,) = scheduler.advance().starts
        self.clock.advance(3001)
        scheduler.finish(lookup.id, addresses=("1.1.1.1",))
        step = scheduler.advance()
        self.assertFalse(step.starts)
        self.assertIsNone(step.delay_ms)
        (skip,) = step.skipped
        self.assertEqual((skip.operation.probe_id, skip.scheduled_ms), ("tcp", 0))
        self.assertEqual(skip.reason, "dependency_timeout")

    def test_failed_lookup_reason_belongs_only_to_previous_release(self):
        scheduler = self.make(settings(names=True))
        (old,) = scheduler.advance().starts
        self.clock.advance(4999)
        scheduler.finish(old.id, success=False)
        self.clock.advance(1)
        step = scheduler.advance()
        (skip,) = step.skipped
        self.assertEqual((skip.scheduled_ms, skip.reason), (0, "dependency_failed"))
        (current,) = step.starts
        scheduler.finish(current.id, addresses=("1.1.1.1",))
        self.clock.advance(2000)
        (tcp,) = scheduler.advance().starts
        self.assertEqual((tcp.scheduled_ms, tcp.address), (5000, "1.1.1.1"))

    def test_previous_lookup_answer_cannot_authorize_new_release(self):
        scheduler = self.make(settings(names=True))
        self.clock.advance(200)
        (old,) = scheduler.advance().starts
        self.clock.advance(4800)
        self.assertFalse(scheduler.advance().starts)
        self.clock.advance(100)
        scheduler.finish(old.id, addresses=("8.8.8.8",))
        (current,) = scheduler.advance().starts
        self.assertEqual(
            (current.operation.probe_id, current.scheduled_ms), ("resolve", 5000)
        )
        scheduler.finish(current.id, addresses=("1.1.1.1",))
        self.clock.advance(2000)
        (tcp,) = scheduler.advance().starts
        self.assertEqual((tcp.scheduled_ms, tcp.address), (5000, "1.1.1.1"))

    def test_expired_lookup_does_not_poison_next_waiting_occurrence(self):
        scheduler = self.make(settings(names=True))
        self.clock.advance(200)
        first = scheduler.advance().starts[0]
        self.clock.advance(4800)
        step = scheduler.advance()
        self.assertFalse(step.starts)
        self.assertEqual(
            [(s.operation.probe_id, s.scheduled_ms) for s in step.skipped], [("tcp", 0)]
        )
        self.clock.advance(200)
        self.assertEqual(scheduler.advance().cancel, (first.id,))
        scheduler.finish(first.id, success=False)
        step = scheduler.advance()
        self.assertFalse(step.skipped)
        (lookup,) = step.starts
        self.assertEqual(lookup.scheduled_ms, 5000)
        scheduler.finish(lookup.id, addresses=("1.1.1.1",))
        self.clock.advance(2000)
        (tcp,) = scheduler.advance().starts
        self.assertEqual((tcp.scheduled_ms, tcp.address), (5000, "1.1.1.1"))
