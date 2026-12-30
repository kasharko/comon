"""Offline acceptance checks for scheduling, recording and durable storage."""

import asyncio
import json
import sqlite3
import unittest
from collections import Counter
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

from comon.budgets import DiskSpace, estimate_resources
from comon.configuration import parse_configuration
from comon.observations import Outcome
from comon.recording import run_recording
from comon.scheduler import Scheduler
from comon.storage import RecordingStore, open_store
from comon.storage.export import export_session
from comon.storage.importer import import_session
from comon.timing import FakeClock, Quality

DAY = 86400
DISK = DiskSpace(10**10, 8 * 10**9)


def plan(count, interval, *, retry=False, local=False):
    targets = [
        {"id": f"t{i}", "host": f"1.1.1.{i + 1}", "families": [4]} for i in range(count)
    ]
    attempts = 2 if retry else 1
    probes = [
        {
            "id": "tcp",
            "targets": [t["id"] for t in targets],
            "interval_s": interval,
            "max_attempts": attempts,
        }
    ]
    if local:
        probes.append({"id": "demo", "interval_s": interval, "max_attempts": attempts})
    return parse_configuration(
        json.dumps(
            {
                "schema_version": "1.0",
                "duration_s": DAY,
                "targets": targets,
                "probes": probes,
                "daily_traffic_bytes": count * (DAY // interval) * attempts * 1024,
            }
        )
    )


class DayTests(unittest.TestCase):
    def test_saturated_day_with_all_timeouts(self):
        clock = FakeClock()
        settings = plan(8, 8)
        preview = estimate_resources(settings, DISK)
        self.assertTrue(preview.fits)
        scheduler = Scheduler(settings, clock.read, disk=DISK, control_targets={"t7"})
        running = {}
        starts = Counter()
        skipped = Counter()
        last = {}
        credits = 2000
        previous = 0
        peak = 0
        while True:
            decision = scheduler.advance()
            now = clock.now_ms
            for skip in decision.skipped:
                skipped[skip.operation.target_id] += skip.count
            for work in decision.starts:
                target = work.operation.target_id
                self.assertEqual(work.start_ms, now)
                self.assertLessEqual(work.deadline_ms, min(now + 5000, DAY * 1000))
                self.assertNotIn(target, running.values())
                self.assertGreaterEqual(now - last.get(target, -2000), 2000)
                self.assertLessEqual(now - last.get(target, 0), 24000)
                last[target] = now
                credits = min(2000, credits + now - previous) - 1000
                self.assertGreaterEqual(credits, 0)
                previous = now
                running[work.id] = target
                starts[target] += 1
            peak = max(peak, len(running))
            self.assertLessEqual(len(running), 4)
            self.assertLessEqual(sum(t != "t7" for t in running.values()), 3)
            self.assertEqual(len(running), scheduler.in_flight)
            self.assertLessEqual(
                scheduler.estimated_traffic_bytes, settings.daily_traffic_bytes
            )
            self.assertLessEqual(
                scheduler.reserved_database_bytes, preview.conservative.database_bytes
            )
            for key in decision.cancel:
                target = running.pop(key)
                self.assertEqual(now, min(last[target] + 5000, DAY * 1000))
                scheduler.finish(key, success=False, observed_bytes=1024)
            if decision.delay_ms is None:
                break
            self.assertGreater(decision.delay_ms, 0)
            if not decision.cancel:
                clock.advance(decision.delay_ms)
        self.assertEqual(peak, 4)
        self.assertFalse(running)
        self.assertEqual(clock.now_ms, DAY * 1000)
        self.assertEqual(scheduler.observed_traffic_bytes, starts.total() * 1024)
        self.assertEqual(
            starts + skipped, Counter({t.id: DAY // 8 for t in settings.targets})
        )
        self.assertEqual(starts["t7"], DAY // 8)
        self.assertEqual(scheduler.in_flight, 0)
        for target in settings.targets:
            self.assertGreaterEqual(starts[target.id], DAY // 24)
            self.assertLessEqual(DAY * 1000 - last[target.id], 24000)
        self.assertLessEqual(
            max(starts[f"t{i}"] for i in range(7))
            - min(starts[f"t{i}"] for i in range(7)),
            2,
        )

    def test_suspend_discards_all_waiters_then_respects_original_phases(self):
        clock = FakeClock()
        scheduler = Scheduler(plan(8, 8), clock.read, disk=DISK)
        for _ in range(8):
            step = scheduler.advance()
            clock.advance(step.delay_ms)
        clock.suspend(3600000)
        step = scheduler.advance()
        self.assertFalse(step.starts)
        self.assertEqual(len(step.cancel), 2)
        self.assertTrue(all(s.reason == "suspend" for s in step.skipped))
        self.assertEqual(sum(s.count for s in step.skipped), 450 * 8 + 6)
        for key in step.cancel:
            self.assertFalse(scheduler.finish(key, retry=True))
        self.assertFalse(scheduler.advance().starts)
        clock.advance(7000)
        step = scheduler.advance()
        self.assertEqual([w.scheduled_ms for w in step.starts], [3608000])
        self.assertFalse(scheduler.advance().starts)


class RecordingDayTests(unittest.IsolatedAsyncioTestCase):
    def assert_database_integrity(self, directory):
        with closing(sqlite3.connect(directory / "recordings.sqlite3")) as db:
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])

    async def test_interrupted_recording_after_lookup_retry_and_suspend(self):
        settings = parse_configuration(
            json.dumps(
                {
                    "schema_version": "1.0",
                    "duration_s": 70,
                    "targets": [
                        {"id": "site", "host": "a.example.com", "families": [4]}
                    ],
                    "probes": [
                        {
                            "id": "tcp",
                            "targets": ["site"],
                            "interval_s": 20,
                            "max_attempts": 2,
                        }
                    ],
                }
            )
        )
        clock = FakeClock()
        origin = clock.read().utc
        first_measured = asyncio.Event()
        interrupt = asyncio.Event()
        calls = []
        cleanup = []

        async def execute(work, result):
            probe = work.operation.probe_id
            calls.append((probe, work.attempt, work.start_ms, work.address))
            if probe == "resolve":
                if work.scheduled_ms == 0 and work.attempt == 1:
                    # A timed-out answer must never authorize the dependent TCP.
                    result.addresses = ("8.8.8.8",)
                    try:
                        await asyncio.Event().wait()
                    finally:
                        cleanup.append(clock.now_ms)
                        clock.advance(251)
                result.addresses = ("1.1.1.1", "8.8.8.8")
            elif work.scheduled_ms == 40000 and work.attempt == 1:
                result.outcome = Outcome.REFUSAL
                result.retry = True
                return
            elif work.scheduled_ms == 60000:
                interrupt.set()
                await asyncio.Event().wait()
            else:
                result.values["tcp.connect"] = 1
                first_measured.set()
            result.outcome = Outcome.SUCCESS

        async def sleep(ms):
            if interrupt.is_set():
                await asyncio.Event().wait()
            if first_measured.is_set() and not clock.read().suspended_ms:
                clock.suspend(15000)
            else:
                clock.advance(ms)

        with TemporaryDirectory() as temp:
            root = Path(temp)
            source, bundle, copy = root / "source", root / "bundle", root / "copy"
            task = asyncio.create_task(
                run_recording(
                    source,
                    settings,
                    execute=execute,
                    clock=clock.read,
                    sleep_ms=sleep,
                    control_targets={"site"},
                )
            )
            try:
                await asyncio.wait_for(interrupt.wait(), 5)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)

            self.assertEqual(cleanup, [5000])
            self.assertEqual(
                calls,
                [
                    ("resolve", 1, 0, None),
                    ("resolve", 2, 5251, None),
                    ("tcp", 1, 7251, "1.1.1.1"),
                    ("resolve", 1, 40000, None),
                    ("tcp", 1, 42000, "1.1.1.1"),
                    ("tcp", 2, 44000, "8.8.8.8"),
                    ("resolve", 1, 60000, None),
                    ("tcp", 1, 62000, "1.1.1.1"),
                ],
            )
            # Check finalization before opening the store could recover the session.
            with closing(sqlite3.connect(source / "recordings.sqlite3")) as db:
                ((session_id, status),) = db.execute(
                    "SELECT session_id, status FROM sessions"
                )
            self.assertEqual(status, "interrupted")
            key = UUID(session_id)
            with open_store(source) as store:
                rows = list(store.observations(key))
            self.assertEqual(
                [row.outcome for row in rows],
                [
                    Outcome.SUCCESS,
                    Outcome.SKIPPED,
                    Outcome.REFUSAL,
                    Outcome.SUCCESS,
                    Outcome.CANCELLED,
                ],
            )
            first, gap, failure, retry, cancelled = rows
            self.assertEqual(first.timing.lateness_ms, 7251)
            self.assertFalse(gap.attempted)
            self.assertIn(Quality.SUSPEND, gap.timing.flags)
            self.assertEqual(
                [row.timing.scheduled_utc for row in rows],
                [origin + timedelta(seconds=t) for t in (0, 20, 40, 40, 60)],
            )
            retry.validate_retry(failure)
            self.assertEqual(retry.retry_of_sequence, failure.sequence)
            self.assertEqual(first.values, retry.values)
            self.assertEqual(retry.values, {"tcp.connect": 1})
            self.assertTrue(cancelled.attempted)

            export_session(source, key, bundle)
            events = [
                json.loads(line)
                for line in (bundle / "events.jsonl").read_bytes().splitlines()
            ]
            self.assertEqual(
                [e["kind"] for e in events],
                ["execution_metadata", "suppression", "suppression"],
            )
            for event in events[1:]:
                details = event["details"]
                self.assertEqual(details["reason"], "suspend")
                self.assertEqual(details["scheduled_ms"], 20000)
                self.assertEqual(details["count"], 1)
            self.assertEqual(
                {
                    e["details"]["probe_id"]: e["details"]["sequence"]
                    for e in events[1:]
                },
                {"resolve": None, "tcp": gap.sequence},
            )
            self.assertEqual(import_session(bundle, copy), key)
            for directory in (source, copy):
                with open_store(directory) as store:
                    self.assertEqual(store.session_status(key), "interrupted")
                    self.assertEqual(
                        store.execution_metadata(key).control_targets, ("site",)
                    )
                    self.assertEqual(list(store.observations(key)), rows)
                self.assert_database_integrity(directory)
            export_session(copy, key, root / "again")
            self.assertEqual(
                (root / "again/events.jsonl").read_bytes(),
                (bundle / "events.jsonl").read_bytes(),
            )

    async def test_control_policy_survives_contention_and_transfer(self):
        settings = plan(8, 8).model_copy(update={"duration_s": 3})
        with TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / "source"
            for index, (selection, fourth) in enumerate([([], "t3"), (["t7"], "t7")]):
                clock = FakeClock()
                starts = []

                async def execute(work, result, starts=starts):
                    starts.append(work.operation.target_id)
                    await asyncio.Event().wait()

                async def sleep(ms, clock=clock):
                    clock.advance(ms)

                report = await run_recording(
                    directory,
                    settings,
                    execute=execute,
                    clock=clock.read,
                    sleep_ms=sleep,
                    control_targets=selection,
                )
                self.assertEqual(starts, ["t0", "t1", "t2", fourth])
                self.assertEqual(report.session.config_hash, settings.config_hash)
                key = report.session.session_id
                bundle = root / f"bundle-{index}"
                copy = root / f"copy-{index}"
                export_session(directory, key, bundle)
                events = [
                    json.loads(line)
                    for line in (bundle / "events.jsonl").read_bytes().splitlines()
                ]
                self.assertEqual(events[0]["kind"], "execution_metadata")
                self.assertEqual(
                    events[0]["details"],
                    {"schema_version": "1.0", "control_targets": selection},
                )
                self.assertEqual(len(events), report.stats.events + 1)
                self.assertEqual(import_session(bundle, copy), key)
                for source in (directory, copy):
                    with open_store(source) as store:
                        self.assertEqual(
                            store.execution_metadata(key).control_targets,
                            tuple(selection),
                        )
                again = root / f"again-{index}"
                export_session(copy, key, again)
                self.assertEqual(
                    (again / "events.jsonl").read_bytes(),
                    (bundle / "events.jsonl").read_bytes(),
                )

    async def test_timeout_day_round_trip(self):
        clock = FakeClock()
        settings = plan(4, 3600, retry=True, local=True)
        started = set()
        cancelled = set()

        async def execute(work, result):
            started.add(work.id)
            if work.address:
                result.observed_bytes = 1024
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.add(work.id)

        async def sleep(ms):
            clock.advance(ms)

        with TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / "source"
            with patch("socket.getaddrinfo", side_effect=AssertionError):
                report = await run_recording(
                    directory,
                    settings,
                    execute=execute,
                    clock=clock.read,
                    sleep_ms=sleep,
                    control_targets={"t3"},
                )
            self.assertEqual(clock.now_ms, DAY * 1000)
            self.assertEqual(len(started), 240)
            self.assertEqual(cancelled, started)
            self.assertEqual(
                report.observed_traffic_bytes, settings.daily_traffic_bytes
            )
            self.assertEqual(report.stats.committed, 240)
            self.assertEqual(
                (
                    report.stats.pending,
                    report.stats.failed,
                    report.stats.dropped,
                    report.stats.events,
                ),
                (0, 0, 0, 0),
            )
            key = report.session.session_id
            with open_store(directory) as store:
                self.assertEqual(store.session_status(key), "completed")
                self.assertEqual(store.configuration(key), settings.snapshot())
                rows = list(store.observations(key))
            self.assertEqual([r.sequence for r in rows], list(range(1, 241)))
            self.assertEqual(
                Counter(r.connection.target_id for r in rows),
                Counter(dict.fromkeys(["demo", "t0", "t1", "t2", "t3"], 48)),
            )
            for row in rows:
                self.assertEqual(row.outcome, Outcome.TIMEOUT)
                self.assertTrue(row.synthetic)
                self.assertTrue(all(m.value is None for m in row.metrics))
                self.assertEqual(
                    row.timing.duration_ms, 5000 if row.probe_id == "tcp" else 1000
                )
                if row.attempt == 2:
                    parent = rows[row.retry_of_sequence - 1]
                    row.validate_retry(parent)
                    self.assertEqual(
                        row.timing.scheduled_utc, parent.timing.scheduled_utc
                    )
            self.assertEqual(sum(r.attempt == 2 for r in rows), 120)
            export_session(directory, key, root / "bundle")
            self.assertEqual(import_session(root / "bundle", root / "copy"), key)
            with open_store(root / "copy") as store:
                self.assertEqual(list(store.observations(key)), rows)
            for source in (directory, root / "copy"):
                self.assert_database_integrity(source)

    async def test_disk_pressure_stops_busy_recording_and_keeps_prior_commit(self):
        clock = FakeClock()
        committed = asyncio.Event()
        loop = asyncio.get_running_loop()
        closed = set()

        save = RecordingStore.save_batch

        def commit(store, batch):
            save(store, batch)
            loop.call_soon_threadsafe(committed.set)

        def space(_directory):
            return DiskSpace(DISK.total, DISK.reserve) if committed.is_set() else DISK

        async def execute(work, result):
            if work.operation.target_id == "t0":
                result.outcome = Outcome.REFUSAL
            else:
                try:
                    await asyncio.Event().wait()
                finally:
                    closed.add(work.operation.target_id)

        async def sleep(ms):
            if not committed.is_set():
                await committed.wait()
            # Once the next timeout has been queued, only writer failure should wake us.
            if clock.now_ms >= 5000:
                await asyncio.Event().wait()
            clock.advance(ms)

        with TemporaryDirectory() as temp:
            path = Path(temp) / "recording"
            with (
                patch.object(RecordingStore, "save_batch", commit),
                patch("shutil.disk_usage", side_effect=space),
                self.assertRaisesRegex(OSError, "reserved disk space"),
            ):
                await asyncio.wait_for(
                    run_recording(
                        path,
                        plan(3, 3600),
                        clock=clock.read,
                        sleep_ms=sleep,
                        execute=execute,
                    ),
                    5,
                )
            self.assertEqual(closed, {"t1", "t2"})
            with closing(sqlite3.connect(path / "recordings.sqlite3")) as db:
                self.assertEqual(
                    db.execute("SELECT status FROM sessions").fetchall(),
                    [("interrupted",)],
                )
                self.assertEqual(
                    db.execute("SELECT target_id,outcome FROM attempts").fetchall(),
                    [("t0", "refusal")],
                )
                self.assertEqual(
                    db.execute("PRAGMA integrity_check").fetchone(), ("ok",)
                )
