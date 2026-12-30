import asyncio
import json
import sqlite3
import threading
import unittest
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
from uuid import UUID

from comon.budgets import DiskSpace, estimate_resources, preview_recording
from comon.configuration import parse_configuration
from comon.observations import Outcome, Stage
from comon.recording import run_recording
from comon.scheduler import Scheduler
from comon.storage import RecordingStore, open_store
from comon.storage._database import prepare_directory
from comon.storage.export import export_session
from comon.storage.importer import import_session
from comon.storage.writer import RecordingWriter
from comon.timing import FakeClock, Quality


def config(duration=1, **probe):
    return parse_configuration(
        json.dumps(
            {
                "schema_version": "1.0",
                "duration_s": duration,
                "probes": [{"id": "demo", "interval_s": 1, **probe}],
            }
        )
    )


class RecordingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / "private"
        self.clock = FakeClock()

    async def sleep(self, ms):
        self.clock.advance(ms)

    async def record(self, settings, **kwargs):
        return await run_recording(
            self.directory,
            settings,
            clock=self.clock.read,
            sleep_ms=self.sleep,
            **kwargs,
        )

    def read(self, report):
        key = report.session.session_id
        with open_store(self.directory) as store:
            self.assertEqual(store.session_status(key), "completed")
            return list(store.observations(key))

    def events(self, report):
        destination = self.directory.parent / "export"
        export_session(self.directory, report.session.session_id, destination)
        policy, *events = [
            json.loads(line)
            for line in (destination / "events.jsonl").read_text().splitlines()
        ]
        self.assertEqual(policy["kind"], "execution_metadata")
        self.assertEqual(
            policy["details"], {"schema_version": "1.0", "control_targets": []}
        )
        self.assertEqual(len(events), report.stats.events)
        return events

    async def test_real_writer_snapshot_retention_and_regular_schedule(self):
        settings = config(3, retain=["demo.total"])
        report = await self.record(settings)
        rows = self.read(report)
        self.assertEqual(report.stats.committed, 3)
        self.assertEqual([r.sequence for r in rows], [1, 2, 3])
        self.assertEqual([r.timing.scheduled_utc.second for r in rows], [0, 1, 2])
        for r in rows:
            self.assertTrue(r.synthetic)
            self.assertEqual(r.values, {"demo.total": 30})
            self.assertEqual(r.timing.duration_ms, 30)
            self.assertEqual(r.timing.lateness_ms, 0)
        with open_store(self.directory) as store:
            self.assertEqual(
                store.configuration(report.session.session_id), settings.snapshot()
            )

    async def test_timeout_preserves_progress_and_retry_parent(self):
        closed = []

        async def execute(work, result):
            result.stage = Stage.CONNECTED
            result.values["demo.connect"] = 9
            if work.attempt == 1:
                result.retry = True
                try:
                    await asyncio.Event().wait()
                finally:
                    closed.append(work.id)
            result.outcome = Outcome.SUCCESS
            result.stage = Stage.COMPLETE
            result.values["demo.total"] = 25

        report = await self.record(
            config(max_attempts=2, timeout_ms=100), execute=execute
        )
        first, second = self.read(report)
        self.assertEqual(closed, [1])
        self.assertEqual(
            (first.outcome, first.last_stage), (Outcome.TIMEOUT, Stage.CONNECTED)
        )
        self.assertEqual(first.values, {"demo.connect": 9, "demo.total": None})
        self.assertEqual(first.timing.duration_ms, 100)
        self.assertEqual(second.outcome, Outcome.SUCCESS)
        self.assertEqual(second.retry_of_sequence, first.sequence)
        self.assertEqual(second.timing.scheduled_utc, first.timing.scheduled_utc)

    async def test_retry_after_timeout_cleanup_keeps_original_attempt(self):
        async def execute(work, result):
            if work.attempt == 1:
                try:
                    await asyncio.Event().wait()
                finally:
                    self.clock.advance(cleanup_ms)
            result.outcome = Outcome.SUCCESS

        for cleanup_ms in (249, 250, 251):
            with self.subTest(cleanup_ms=cleanup_ms):
                scheduled = self.clock.read().utc
                report = await self.record(
                    config(max_attempts=2, timeout_ms=100), execute=execute
                )
                self.assertEqual(report.stats.events, 0)
                first, retry = self.read(report)
                self.assertEqual(first.outcome, Outcome.TIMEOUT)
                self.assertEqual(retry.outcome, Outcome.SUCCESS)
                self.assertEqual(retry.attempt, 2)
                self.assertEqual(retry.retry_of_sequence, first.sequence)
                self.assertEqual(first.timing.scheduled_utc, scheduled)
                self.assertEqual(retry.timing.scheduled_utc, scheduled)
                self.assertEqual(retry.timing.lateness_ms, 100 + cleanup_ms)

    async def record_overlapping_retry(self, delay_ms):
        async def execute(work, result):
            await asyncio.Event().wait()

        async def sleep(ms):
            # The retry runs from 700 to 1400 ms across the next release.
            if self.clock.now_ms + ms == 1000:
                ms += delay_ms
            self.clock.advance(ms)

        return await run_recording(
            self.directory,
            config(2, max_attempts=2, timeout_ms=700),
            execute=execute,
            clock=self.clock.read,
            sleep_ms=sleep,
        )

    async def test_release_at_lateness_limit_waits_for_active_retry(self):
        report = await self.record_overlapping_retry(250)
        first, retry, following = self.read(report)
        self.assertEqual(first.outcome, Outcome.TIMEOUT)
        self.assertEqual(retry.retry_of_sequence, first.sequence)
        self.assertEqual(retry.timing.scheduled_utc, first.timing.scheduled_utc)
        self.assertEqual(following.attempt, 1)
        self.assertTrue(following.attempted)
        self.assertEqual(following.timing.scheduled_utc.second, 1)
        self.assertEqual(self.events(report), [])

    async def test_missed_release_preserves_active_retry_parent(self):
        report = await self.record_overlapping_retry(251)
        first, missed, retry = self.read(report)
        self.assertEqual(first.outcome, Outcome.TIMEOUT)
        self.assertEqual(retry.outcome, Outcome.TIMEOUT)
        self.assertEqual(retry.attempt, 2)
        self.assertEqual(retry.retry_of_sequence, first.sequence)
        self.assertEqual(retry.timing.scheduled_utc, first.timing.scheduled_utc)
        self.assertEqual(missed.outcome, Outcome.SKIPPED)
        self.assertFalse(missed.attempted)
        self.assertEqual(missed.timing.scheduled_utc.second, 1)
        (event,) = self.events(report)
        details = event["details"]
        self.assertEqual(details["reason"], "missed_deadline")
        self.assertEqual(details["scheduled_ms"], 1000)
        self.assertEqual(details["sequence"], missed.sequence)
        self.assertIsNone(details["retry_of_sequence"])

    async def record_during_cleanup(self, cleanup_ms):
        settings = self.remote(
            duration_s=6,
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}],
            probes=[
                {"id": "demo", "interval_s": 4},
                {"id": "tcp", "targets": ["site"], "interval_s": 5},
            ],
        )
        entries = []

        async def execute(work, result):
            entries.append((work.operation.probe_id, self.clock.now_ms, work.start_ms))
            if work.scheduled_ms == 4000:
                try:
                    await asyncio.Event().wait()
                finally:
                    self.clock.advance(cleanup_ms)
            result.outcome = Outcome.SUCCESS

        report = await self.record(settings, execute=execute)
        rows = self.read(report)
        self.assertEqual(len(entries), sum(row.attempted for row in rows))
        return entries, rows, self.events(report)

    async def test_short_cleanup_refreshes_dispatch_time(self):
        entries, rows, events = await self.record_during_cleanup(100)
        self.assertEqual(entries[-1], ("tcp", 5100, 5100))
        self.assertEqual(rows[-1].outcome, Outcome.SUCCESS)
        self.assertEqual(rows[-1].timing.lateness_ms, 100)
        self.assertEqual(events, [])

    async def test_cleanup_past_end_skips_unstarted_work(self):
        entries, rows, events = await self.record_during_cleanup(1200)
        self.assertEqual(len(entries), 3)
        self.assertEqual(rows[-2].outcome, Outcome.TIMEOUT)
        self.assertEqual(rows[-1].probe_id, "tcp")
        self.assertEqual(rows[-1].outcome, Outcome.SKIPPED)
        self.assertFalse(rows[-1].attempted)
        (event,) = events
        self.assertEqual(event["details"]["reason"], "missed_deadline")
        self.assertEqual(event["details"]["sequence"], rows[-1].sequence)

    async def test_deadline_before_executor_entry_is_a_skip(self):
        settings = self.remote(
            duration_s=1,
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}],
            probes=[
                {"id": "demo", "timeout_ms": 100},
                {"id": "tcp", "targets": ["site"], "timeout_ms": 100},
            ],
        )
        entries = []

        async def execute(work, result):
            entries.append(work.operation.probe_id)
            self.clock.advance(100)
            result.outcome = Outcome.SUCCESS

        disk = DiskSpace(10**10, 8 * 10**9)
        scheduler = Scheduler(settings, self.clock.read, disk=disk)
        with patch("comon.recording.Scheduler", return_value=scheduler):
            report = await self.record(settings, execute=execute)
        self.assertEqual(entries, ["demo"])
        # TCP was admitted but never entered. Keep its conservative charges,
        # including space for the skipped observation, without inventing traffic.
        high = estimate_resources(settings, disk).conservative
        self.assertEqual(scheduler.in_flight, 0)
        self.assertEqual(scheduler.reserved_database_bytes, high.database_bytes)
        self.assertEqual(scheduler.estimated_traffic_bytes, 1024)
        self.assertEqual(report.observed_traffic_bytes, 0)
        ran, missed = self.read(report)
        self.assertEqual(ran.probe_id, entries[0])
        self.assertEqual(ran.outcome, Outcome.TIMEOUT)
        self.assertEqual(ran.timing.duration_ms, 100)
        self.assertEqual(missed.outcome, Outcome.SKIPPED)
        self.assertIsNone(missed.timing.start_utc)
        self.assertIsNone(missed.timing.duration_ms)
        (event,) = self.events(report)
        self.assertEqual(event["details"]["sequence"], missed.sequence)

    async def test_suspend_between_dispatch_and_entry_skips_unstarted_work(self):
        settings = self.remote(
            duration_s=1,
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}],
            probes=[{"id": "demo"}, {"id": "tcp", "targets": ["site"]}],
        )
        entries = []
        scheduled = self.clock.read().utc

        async def execute(work, result):
            entries.append(work.operation.probe_id)
            if len(entries) == 1:
                self.clock.suspend(50)
            result.outcome = Outcome.SUCCESS

        report = await self.record(settings, execute=execute)
        self.assertEqual(entries, ["demo"])
        ran, skipped = self.read(report)
        self.assertEqual(ran.outcome, Outcome.CANCELLED)
        self.assertEqual(skipped.probe_id, "tcp")
        self.assertEqual(skipped.outcome, Outcome.SKIPPED)
        self.assertEqual(skipped.timing.scheduled_utc, scheduled)
        self.assertIn(Quality.SUSPEND, skipped.timing.flags)
        self.assertIsNone(skipped.timing.start_utc)
        self.assertIsNone(skipped.timing.finish_utc)
        self.assertIsNone(skipped.timing.duration_ms)
        self.assertIsNone(skipped.timing.lateness_ms)
        (event,) = self.events(report)
        self.assertEqual(event["details"]["reason"], "suspend")
        self.assertEqual(event["details"]["sequence"], skipped.sequence)

    async def test_suspend_after_completion_preserves_success(self):
        async def execute(work, result):
            self.clock.advance(10)
            result.outcome = Outcome.SUCCESS
            asyncio.get_running_loop().call_soon(self.clock.suspend, 1200)

        report = await self.record(config(max_attempts=2), execute=execute)
        (row,) = self.read(report)
        self.assertEqual(row.outcome, Outcome.SUCCESS)
        self.assertEqual(row.timing.duration_ms, 10)
        self.assertNotIn(Quality.SUSPEND, row.timing.flags)
        self.assertEqual(report.stats.events, 0)

    async def test_delayed_processing_preserves_success_and_duration(self):
        async def execute(work, result):
            self.clock.advance(10)
            result.outcome = Outcome.SUCCESS
            asyncio.get_running_loop().call_soon(self.clock.advance, 110)

        report = await self.record(
            config(timeout_ms=100, max_attempts=2), execute=execute
        )
        (row,) = self.read(report)
        self.assertEqual(row.outcome, Outcome.SUCCESS)
        self.assertEqual(row.timing.duration_ms, 10)
        self.assertEqual(row.timing.finish_utc.microsecond, 10000)

    async def test_delayed_processing_keeps_on_time_resolution(self):
        async def execute(work, result):
            if work.operation.probe_id == "resolve":
                self.clock.advance(4900)
                result.addresses = ("1.1.1.1",)
                asyncio.get_running_loop().call_soon(self.clock.advance, 200)
            result.outcome = Outcome.SUCCESS

        report = await self.record(self.remote(), execute=execute)
        (row,) = self.read(report)
        self.assertEqual(row.outcome, Outcome.SUCCESS)
        self.assertEqual(str(row.connection.selected_ip), "1.1.1.1")
        self.assertEqual(row.timing.lateness_ms, 5100)

    async def test_rejected_parent_never_retried(self):
        attempts = []

        async def execute(work, result):
            attempts.append(work.attempt)
            result.outcome = Outcome.REFUSAL
            result.retry = True

        with patch.object(RecordingWriter, "submit", return_value=False):
            report = await self.record(config(max_attempts=2), execute=execute)
        self.assertEqual(attempts, [1])
        self.assertEqual(self.read(report), [])
        self.assertEqual(self.events(report)[0]["details"]["reason"], "writer_full")

    async def test_suspend_gap_is_one_skipped_row_and_counted_event(self):
        async def sleep(ms):
            if self.clock.now_ms == 30 and not self.clock.read().suspended_ms:
                self.clock.suspend(2500)
            else:
                self.clock.advance(ms)

        report = await run_recording(
            self.directory, config(4), clock=self.clock.read, sleep_ms=sleep
        )
        first, gap, last = self.read(report)
        self.assertEqual(first.outcome, Outcome.SUCCESS)
        self.assertEqual(gap.outcome, Outcome.SKIPPED)
        self.assertFalse(gap.attempted)
        self.assertIn(Quality.SUSPEND, gap.timing.flags)
        self.assertNotIn(Quality.CLOCK_JUMP, gap.timing.flags)
        self.assertEqual(gap.timing.scheduled_utc.second, 1)
        self.assertEqual(last.timing.scheduled_utc.second, 3)
        (event,) = self.events(report)
        self.assertEqual(event["kind"], "suppression")
        self.assertEqual(event["details"]["reason"], "suspend")
        self.assertEqual(event["details"]["count"], 2)
        self.assertEqual(event["details"]["sequence"], gap.sequence)

    def assert_stopped(self):
        self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()})
        self.assertNotIn("comon-sqlite", [t.name for t in threading.enumerate()])

    def interrupted_attempts(self):
        self.assert_stopped()
        # Inspect before opening a store can recover an unfinished session.
        with closing(sqlite3.connect(self.directory / "recordings.sqlite3")) as db:
            self.assertEqual(
                db.execute("SELECT status FROM sessions").fetchall(), [("interrupted",)]
            )
            return db.execute(
                "SELECT probe_id, outcome, last_stage FROM attempts ORDER BY sequence"
            ).fetchall()

    async def test_cancel_during_preparation_never_opens_writer(self):
        started = threading.Event()
        release = threading.Event()
        finished = threading.Event()

        def delayed_id(directory):
            started.set()
            try:
                if not release.wait(5):
                    raise TimeoutError
                return UUID(int=1)
            finally:
                finished.set()

        with patch("comon.recording.installation_id", delayed_id):
            task = asyncio.create_task(self.record(config()))
            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 3))
                task.cancel()
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(await asyncio.to_thread(finished.wait, 3))
        self.assert_stopped()
        self.assertFalse((self.directory / "recordings.sqlite3").exists())

    async def test_cancel_after_session_creation_before_first_dispatch(self):
        enter = RecordingWriter.__aenter__

        async def cancel_when_ready(writer):
            ready = await enter(writer)
            asyncio.get_running_loop().call_soon(task.cancel)
            return ready

        with patch.object(RecordingWriter, "__aenter__", cancel_when_ready):
            task = asyncio.create_task(self.record(config()))
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(self.interrupted_attempts(), [])

    async def test_cancel_between_dispatch_and_executor_entry(self):
        advance = Scheduler.advance
        entries = []

        def cancel_on_dispatch(scheduler):
            decision = advance(scheduler)
            if decision.starts:
                asyncio.get_running_loop().call_soon(task.cancel)
            return decision

        async def execute(work, result):
            entries.append(work.id)
            result.outcome = Outcome.SUCCESS

        with patch.object(Scheduler, "advance", cancel_on_dispatch):
            task = asyncio.create_task(self.record(config(), execute=execute))
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(entries, [])
        self.assertEqual(self.interrupted_attempts(), [("demo", "skipped", "none")])

    async def test_cancel_concurrent_probes_finalizes_each_once(self):
        settings = self.remote(
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}],
            probes=[{"id": "demo"}, {"id": "tcp", "targets": ["site"]}],
        )
        started = asyncio.Event()
        entries, closed = [], []

        async def execute(work, result):
            entries.append(work.id)
            if len(entries) == 2:
                started.set()
            result.stage = Stage.CONNECTED
            result.retry = True
            try:
                await asyncio.Event().wait()
            finally:
                closed.append(work.id)

        async def sleep(ms):
            await asyncio.Event().wait()

        task = asyncio.create_task(
            run_recording(
                self.directory,
                settings,
                clock=self.clock.read,
                sleep_ms=sleep,
                execute=execute,
            )
        )
        await asyncio.wait_for(started.wait(), 3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(entries, [1, 2])
        self.assertCountEqual(closed, entries)
        self.assertCountEqual(
            self.interrupted_attempts(),
            [("demo", "cancelled", "connected"), ("tcp", "cancelled", "connected")],
        )

    async def test_cancel_while_retry_waits_keeps_failure(self):
        settings = self.remote(
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}]
        )
        waiting = asyncio.Event()
        entries = []

        async def execute(work, result):
            entries.append(work.attempt)
            result.outcome = Outcome.REFUSAL
            result.retry = True

        async def sleep(ms):
            waiting.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(
            run_recording(
                self.directory,
                settings,
                clock=self.clock.read,
                sleep_ms=sleep,
                execute=execute,
            )
        )
        await asyncio.wait_for(waiting.wait(), 3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(entries, [1])
        self.assertEqual(self.interrupted_attempts(), [("tcp", "refusal", "none")])

    async def test_cancellation_reaps_probe_and_flushes_partial_attempt(self):
        started = asyncio.Event()
        closed = asyncio.Event()

        async def execute(work, result):
            result.stage = Stage.CONNECTED
            result.values["demo.connect"] = 5
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                closed.set()

        task = asyncio.create_task(
            run_recording(self.directory, config(10), execute=execute)
        )
        await asyncio.wait_for(started.wait(), 3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(closed.is_set())
        self.assertEqual(
            self.interrupted_attempts(), [("demo", "cancelled", "connected")]
        )
        with closing(sqlite3.connect(self.directory / "recordings.sqlite3")) as db:
            self.assertEqual(
                db.execute(
                    "SELECT metric_id, value FROM metric_values ORDER BY position"
                ).fetchall(),
                [("demo.connect", 5), ("demo.total", None)],
            )

    async def test_writer_failure_during_timeout_cleanup_reaps_probe(self):
        cleaning = threading.Event()
        closed = []
        settings = self.remote(
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}],
            probes=[
                {"id": "demo"},
                {"id": "tcp", "targets": ["site"], "timeout_ms": 100},
            ],
        )

        def capture_writer(*args, **kwargs):
            nonlocal writer
            writer = RecordingWriter(*args, **kwargs, batch_size=1)
            return writer

        def fail(store, batch):
            if not cleaning.wait(3):
                raise TimeoutError("Probe never entered cleanup")
            raise sqlite3.OperationalError("disk full")

        async def execute(work, result):
            if work.operation.probe_id == "demo":
                result.outcome = Outcome.SUCCESS
                return
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await writer.wait_failed()
                closed.append(work.id)

        writer = None
        with (
            patch("comon.recording.RecordingWriter", side_effect=capture_writer),
            patch.object(RecordingStore, "save_batch", fail),
            self.assertRaisesRegex(sqlite3.OperationalError, "disk full"),
        ):
            await asyncio.wait_for(self.record(settings, execute=execute), 5)
        self.assertEqual(closed, [2])
        self.assertEqual(writer.stats.failed, 1)
        self.assertEqual(self.interrupted_attempts(), [])

    async def test_writer_failure_wakes_long_wait(self):
        with (
            patch.object(
                RecordingStore,
                "save_batch",
                side_effect=sqlite3.OperationalError("full"),
            ),
            self.assertRaisesRegex(sqlite3.OperationalError, "full"),
        ):
            await asyncio.wait_for(
                run_recording(self.directory, config(60, interval_s=40)), 3
            )

    async def test_reject_unsafe_plan_before_creating_session(self):
        with self.assertRaisesRegex(ValueError, "recording_limit"):
            await self.record(config().model_copy(update={"recording_limit_bytes": 1}))
        self.assertFalse((self.directory / "recordings.sqlite3").exists())

    def export_volumes(self, settings):
        prepare_directory(self.directory)
        info = self.directory.stat()
        exports = Mock(spec=Path)
        exports.stat.return_value = Mock(st_dev=info.st_dev + 1, st_mode=info.st_mode)
        disk = DiskSpace(10**10, 8 * 10**9)
        high = estimate_resources(settings, disk).conservative
        # Leave one byte over the protected reserve on each separate volume.
        source = DiskSpace(
            disk.total, disk.reserve + high.peak_bytes - high.export_workspace_bytes + 1
        )
        destination = DiskSpace(
            disk.total, disk.reserve + high.export_workspace_bytes + 1
        )
        return exports, source, destination

    async def test_preview_and_startup_include_maximum_control_metadata(self):
        ids = ["t" * 62 + str(i) for i in range(8)]
        settings = self.remote(
            duration_s=1,
            targets=[
                {"id": key, "host": f"t{i}.example.com", "families": [4]}
                for i, key in enumerate(ids)
            ],
            probes=[{"id": "tcp", "targets": ids, "interval_s": 60, "max_attempts": 2}],
        )
        prepare_directory(self.directory)
        exports = self.directory.parent / "exports"
        exports.mkdir()
        disk = DiskSpace(10**10, 8 * 10**9)
        high = estimate_resources(settings, disk).conservative
        # Eight targets, lookup and TCP, two attempts, plus one policy event.
        self.assertEqual(high.event_records, 33)

        async def execute(work, result):
            result.outcome = Outcome.RESOLUTION_ERROR

        for spare, limit, violation in (
            (0, 33, "disk"),
            (1, 32, "export_records"),
            (1, 33, None),
        ):
            available = DiskSpace(disk.total, disk.reserve + high.peak_bytes + spare)
            with (
                self.subTest(spare=spare, limit=limit),
                patch.object(DiskSpace, "measure", return_value=available),
                patch("comon.budgets.MAX_RECORDS", limit),
            ):
                preview = preview_recording(
                    settings, self.directory, export_directory=exports
                )
                self.assertEqual(
                    preview["violations"], [violation] if violation else []
                )
                run = self.record(
                    settings,
                    control_targets=ids,
                    export_directory=exports,
                    execute=execute,
                )
                if violation:
                    with self.assertRaisesRegex(ValueError, violation):
                        await run
                    self.assertFalse((self.directory / "recordings.sqlite3").exists())
                else:
                    report = await run
                    bundle = exports / "bundle"
                    export_session(self.directory, report.session.session_id, bundle)
                    policy, *events = (
                        (bundle / "events.jsonl").read_bytes().splitlines(keepends=True)
                    )
                    self.assertEqual(
                        json.loads(policy)["details"]["control_targets"], ids
                    )
                    self.assertLessEqual(
                        len(policy), preview["assumptions"]["execution_event_bytes"]
                    )
                    self.assertEqual(len(events), report.stats.events)
                    self.assertLessEqual(len(events) + 1, high.event_records)

    async def test_separate_export_volume_matches_preview_without_saving_path(self):
        settings = config()
        exports, source, destination = self.export_volumes(settings)

        async def execute(work, result):
            # A removable export volume may disappear once recording has started.
            exports.stat.side_effect = FileNotFoundError
            result.outcome = Outcome.SUCCESS

        with patch.object(
            DiskSpace, "measure", side_effect=[source, destination, source, destination]
        ) as measure:
            preview = preview_recording(
                settings, self.directory, export_directory=exports
            )
            self.assertTrue(preview["fits"])
            report = await self.record(
                settings, export_directory=exports, execute=execute
            )
            self.assertEqual(
                [call.args[0] for call in measure.call_args_list],
                [self.directory, exports, self.directory, exports],
            )
        self.assertEqual(exports.stat.call_count, 2)
        self.assertEqual(self.read(report)[0].outcome, Outcome.SUCCESS)
        self.assertEqual(report.session.config_hash, settings.config_hash)
        with open_store(self.directory) as store:
            self.assertEqual(
                store.configuration(report.session.session_id), settings.snapshot()
            )

    async def test_default_and_same_export_volume_keep_combined_budget(self):
        settings = config()
        _, source, _ = self.export_volumes(settings)
        exports = self.directory.parent / "exports"
        exports.mkdir()
        for options in ({}, {"export_directory": exports}):
            with (
                self.subTest(options=options),
                patch.object(DiskSpace, "measure", return_value=source) as measure,
            ):
                preview = preview_recording(settings, self.directory, **options)
                self.assertEqual(preview["violations"], ["disk"])
                with self.assertRaisesRegex(
                    ValueError, "Recording exceeds limits: disk"
                ):
                    await self.record(settings, **options)
                self.assertEqual(measure.call_count, 2)
        self.assertEqual(list(self.directory.iterdir()), [])
        self.assertEqual(list(exports.iterdir()), [])

    async def test_export_volume_startup_rechecks_both_reserves(self):
        settings = config()
        exports, source, destination = self.export_volumes(settings)
        for violation, recording, export in [
            ("disk", DiskSpace(source.total, source.free - 1), destination),
            ("export_disk", source, DiskSpace(destination.total, destination.free - 1)),
        ]:
            with (
                self.subTest(violation=violation),
                patch.object(
                    DiskSpace,
                    "measure",
                    side_effect=[source, destination, recording, export],
                ),
            ):
                preview = preview_recording(
                    settings, self.directory, export_directory=exports
                )
                self.assertTrue(preview["fits"])
                with self.assertRaisesRegex(
                    ValueError, f"Recording exceeds limits: {violation}$"
                ):
                    await self.record(settings, export_directory=exports)
                self.assertEqual(list(self.directory.iterdir()), [])

    async def test_export_directory_disappears_or_becomes_a_file(self):
        prepare_directory(self.directory)
        exports = self.directory.parent / "exports"
        exports.mkdir()
        settings = config()
        with patch.object(
            DiskSpace, "measure", return_value=DiskSpace(10**10, 8 * 10**9)
        ):
            preview = preview_recording(
                settings, self.directory, export_directory=exports
            )
            self.assertTrue(preview["fits"])
        exports.rmdir()
        with self.assertRaises(FileNotFoundError):
            await self.record(settings, export_directory=exports)
        exports.touch()
        with self.assertRaises(NotADirectoryError):
            preview_recording(settings, self.directory, export_directory=exports)
        with self.assertRaises(NotADirectoryError):
            await self.record(settings, export_directory=exports)
        self.assertEqual(list(self.directory.iterdir()), [])

    async def test_unknown_control_leaves_new_directory_absent(self):
        with self.assertRaisesRegex(ValueError, "Unknown control target"):
            await self.record(config(), control_targets=["typo"])
        self.assertFalse(self.directory.exists())

    async def test_unknown_control_preserves_existing_history(self):
        report = await self.record(config())
        with self.assertRaisesRegex(ValueError, "Unknown control target"):
            await self.record(config(), control_targets={"typo"})

        def sessions():
            with closing(sqlite3.connect(self.directory / "recordings.sqlite3")) as db:
                return db.execute("SELECT session_id, status FROM sessions").fetchall()

        self.assertEqual(
            await asyncio.to_thread(sessions),
            [(str(report.session.session_id), "completed")],
        )
        self.assertEqual(len(self.read(report)), 1)

    async def test_control_selection_is_frozen_before_preparation(self):
        controls = ["site", "site"]

        def prepare(directory):
            controls.append("typo")
            self.clock.advance(500)
            prepare_directory(directory)

        async def execute(work, result):
            result.addresses = ("1.1.1.1",)
            result.outcome = Outcome.SUCCESS

        with patch("comon.recording.prepare_directory", side_effect=prepare):
            report = await self.record(
                self.remote(), execute=execute, control_targets=controls
            )
        (row,) = self.read(report)
        self.assertEqual(row.outcome, Outcome.SUCCESS)
        self.assertEqual(row.timing.scheduled_utc.microsecond, 500000)
        with open_store(self.directory) as store:
            metadata = store.execution_metadata(report.session.session_id)
            self.assertEqual(metadata.control_targets, ("site",))

    async def test_control_metadata_is_sorted_private_and_survives_interruption(self):
        settings = self.remote(
            targets=[
                {"id": name, "host": f"{name}.example.com", "families": [4]}
                for name in ("alpha", "beta")
            ],
            probes=[{"id": "tcp", "targets": ["alpha", "beta"]}],
        )
        started = asyncio.Event()

        async def execute(work, result):
            started.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(
            run_recording(
                self.directory,
                settings,
                execute=execute,
                control_targets=["beta", "alpha", "beta"],
            )
        )
        try:
            await asyncio.wait_for(started.wait(), 3)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        with closing(sqlite3.connect(self.directory / "recordings.sqlite3")) as db:
            ((session_id, status),) = db.execute(
                "SELECT session_id, status FROM sessions"
            )
        self.assertEqual(status, "interrupted")
        key = UUID(session_id)
        bundle = self.directory.parent / "bundle"
        export_session(self.directory, key, bundle)
        for path in bundle.iterdir():
            self.assertNotIn(b"example.com", path.read_bytes())
        copy = self.directory.parent / "copy"
        import_session(bundle, copy)
        with open_store(copy) as store:
            self.assertEqual(
                store.execution_metadata(key).control_targets, ("alpha", "beta")
            )
            with self.assertRaises(KeyError):
                store.configuration(key)

    def remote(self, **kw):
        return parse_configuration(
            json.dumps(
                {
                    "schema_version": "1.0",
                    "duration_s": 10,
                    "targets": [
                        {"id": "site", "host": "a.example.com", "families": [4]}
                    ],
                    "probes": [{"id": "tcp", "targets": ["site"], "max_attempts": 2}],
                    **kw,
                }
            )
        )

    async def check_jump_during_cooldown(self, jump_ms):
        self.clock.sync_known = True
        due = self.clock.read().utc

        async def sleep(ms):
            if self.clock.now_ms == 0:
                self.clock.jump(jump_ms)
            self.clock.advance(ms)

        async def execute(work, result):
            if work.operation.probe_id == "resolve":
                result.addresses = ("1.1.1.1",)
                result.outcome = Outcome.SUCCESS
            elif work.attempt == 1:
                result.outcome = Outcome.REFUSAL
                result.retry = True
            else:
                result.outcome = Outcome.SUCCESS

        report = await run_recording(
            self.directory,
            self.remote(),
            execute=execute,
            clock=self.clock.read,
            sleep_ms=sleep,
        )
        first, retry = self.read(report)
        self.assertEqual(retry.retry_of_sequence, first.sequence)
        for row, lag in [(first, 2000), (retry, 4000)]:
            self.assertEqual(row.timing.scheduled_utc, due)
            self.assertEqual(
                row.timing.start_utc, due + timedelta(milliseconds=lag + jump_ms)
            )
            self.assertEqual(row.timing.lateness_ms, lag)
            self.assertEqual(row.timing.flags, {Quality.CLOCK_JUMP})

    async def test_forward_jump_during_lookup_cooldown(self):
        await self.check_jump_during_cooldown(60000)

    async def test_backward_jump_during_lookup_cooldown(self):
        await self.check_jump_during_cooldown(-60000)

    async def test_execution_jump_does_not_shift_duration_or_flag_next_release(self):
        self.clock.sync_known = True
        due = self.clock.read().utc

        async def execute(work, result):
            if work.scheduled_ms == 0:
                self.clock.jump(60000)
            self.clock.advance(10)
            result.outcome = Outcome.SUCCESS

        first, following = self.read(await self.record(config(2), execute=execute))
        self.assertEqual(first.timing.flags, {Quality.CLOCK_JUMP})
        self.assertEqual(first.timing.duration_ms, 10)
        self.assertEqual(following.timing.scheduled_utc, due + timedelta(seconds=61))
        self.assertFalse(following.timing.flags)

    async def test_jump_across_coalesced_gap_preserves_first_missed_time(self):
        self.clock.sync_known = True
        due = self.clock.read().utc

        async def sleep(ms):
            if self.clock.now_ms == 30:
                self.clock.jump(-60000)
                self.clock.advance(2500)
            else:
                self.clock.advance(ms)

        report = await run_recording(
            self.directory, config(4), clock=self.clock.read, sleep_ms=sleep
        )
        _, gap, following = self.read(report)
        self.assertEqual(gap.timing.scheduled_utc, due + timedelta(seconds=1))
        self.assertEqual(gap.timing.flags, {Quality.CLOCK_JUMP})
        self.assertFalse(gap.attempted)
        self.assertEqual(self.events(report)[0]["details"]["count"], 2)
        self.assertEqual(following.timing.scheduled_utc, due - timedelta(seconds=57))
        self.assertFalse(following.timing.flags)

    async def record_lookup_retry(self, *, exhaust=False):
        calls = []

        async def execute(work, result):
            probe = work.operation.probe_id
            calls.append((probe, work.attempt, self.clock.now_ms, work.address))
            if probe == "resolve":
                if work.attempt == 1 or exhaust:
                    result.addresses = ("8.8.8.8",)
                    try:
                        await asyncio.Event().wait()
                    finally:
                        self.clock.advance(251)
                result.addresses = ("1.1.1.1",)
            result.outcome = Outcome.SUCCESS

        report = await self.record(self.remote(duration_s=12), execute=execute)
        (sample,) = self.read(report)
        return calls, sample, self.events(report)

    async def test_lookup_retry_releases_tcp_once_after_cleanup(self):
        scheduled = self.clock.read().utc
        calls, tcp, events = await self.record_lookup_retry()
        self.assertEqual(
            calls,
            [
                ("resolve", 1, 0, None),
                ("resolve", 2, 5251, None),
                ("tcp", 1, 7251, "1.1.1.1"),
            ],
        )
        self.assertEqual(tcp.outcome, Outcome.SUCCESS)
        self.assertEqual(tcp.timing.scheduled_utc, scheduled)
        self.assertEqual(tcp.timing.lateness_ms, 7251)
        self.assertIsNone(tcp.retry_of_sequence)
        self.assertEqual(events, [])

    async def test_exhausted_lookup_keeps_timeout_reason_after_cleanup(self):
        calls, tcp, events = await self.record_lookup_retry(exhaust=True)
        self.assertEqual(calls, [("resolve", 1, 0, None), ("resolve", 2, 5251, None)])
        self.assertEqual(tcp.outcome, Outcome.SKIPPED)
        self.assertFalse(tcp.attempted)
        (event,) = events
        self.assertEqual(event["details"]["reason"], "dependency_timeout")
        self.assertEqual(event["details"]["sequence"], tcp.sequence)

    async def test_cancel_recording_during_lookup_cleanup(self):
        cleaning = asyncio.Event()
        calls = []

        async def execute(work, result):
            calls.append(work.operation.probe_id)
            try:
                await asyncio.Event().wait()
            finally:
                result.addresses = ("1.1.1.1",)
                result.retry = True
                cleaning.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(self.record(self.remote(), execute=execute))
        await asyncio.wait_for(cleaning.wait(), 3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(calls, ["resolve"])
        with closing(sqlite3.connect(self.directory / "recordings.sqlite3")) as db:
            self.assertEqual(
                db.execute("SELECT status FROM sessions").fetchall(), [("interrupted",)]
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM attempts").fetchone(), (0,)
            )

    async def test_invalid_ipv4_lookup_retry_does_not_affect_ipv6(self):
        settings = self.remote(
            targets=[{"id": "site", "host": "a.example.com", "families": [4, 6]}]
        )
        lookups, connections = [], []
        ipv6 = "2606:4700:4700::1111"

        async def execute(work, result):
            family = work.operation.family
            if work.operation.probe_id == "resolve":
                lookups.append((family, work.attempt))
                if family == 4 and work.attempt == 1:
                    raise TimeoutError
                result.addresses = (ipv6,)
            else:
                connections.append((family, work.address, work.scheduled_ms))
            result.outcome = Outcome.SUCCESS

        report = await self.record(settings, execute=execute)
        self.assertCountEqual(lookups, [(4, 1), (4, 2), (6, 1)])
        self.assertEqual(connections, [(6, ipv6, 100)])
        rows = {row.connection.family: row for row in self.read(report)}
        self.assertEqual(rows[6].outcome, Outcome.SUCCESS)
        self.assertEqual(rows[4].outcome, Outcome.SKIPPED)
        (event,) = self.events(report)
        self.assertEqual(event["details"]["reason"], "invalid_resolution")
        self.assertEqual(event["details"]["sequence"], rows[4].sequence)

    async def test_synthetic_resolution_and_retry_select_exact_addresses(self):
        async def execute(work, result):
            if work.operation.probe_id == "resolve":
                result.addresses = ("1.1.1.1", "8.8.8.8")
                result.outcome = Outcome.SUCCESS
            elif work.attempt == 1:
                result.outcome = Outcome.REFUSAL
                result.stage = Stage.RESOLVED
                result.retry = True
            else:
                result.outcome = Outcome.SUCCESS
                result.stage = Stage.COMPLETE
                result.values["tcp.connect"] = 0
                result.interface = "fixture"
                result.connection_id = "second"
                result.reused = False
                result.idle_ms = 25
            result.observed_bytes = 200

        with patch("socket.getaddrinfo", side_effect=AssertionError):
            report = await self.record(self.remote(), execute=execute)
        first, last = self.read(report)
        self.assertEqual(first.outcome, Outcome.REFUSAL)
        self.assertEqual(last.retry_of_sequence, first.sequence)
        self.assertEqual(last.values, {"tcp.connect": 0})
        self.assertEqual(last.connection.interface, "fixture")
        self.assertEqual(last.connection.connection_id, "second")
        self.assertEqual(last.connection.idle_ms, 25)
        self.assertIs(last.connection.reused, False)
        self.assertEqual(str(first.connection.selected_ip), "1.1.1.1")
        self.assertEqual(str(last.connection.selected_ip), "8.8.8.8")
        self.assertEqual(last.timing.lateness_ms, 4000)
        self.assertEqual(report.observed_traffic_bytes, 600)

    async def test_invalid_resolution_never_dials(self):
        calls = []

        async def execute(work, result):
            calls.append(work.operation.probe_id)
            result.addresses = ("1.1.1.1", "127.0.0.1")
            result.outcome = Outcome.SUCCESS

        report = await self.record(self.remote(), execute=execute)
        self.assertEqual(calls, ["resolve"])
        self.assertEqual(self.read(report)[0].outcome, Outcome.SKIPPED)
        self.assertEqual(
            self.events(report)[0]["details"]["reason"], "invalid_resolution"
        )

    async def test_remote_requires_explicit_fixture(self):
        with self.assertRaisesRegex(ValueError, "synthetic"):
            await self.record(self.remote())

    async def test_traffic_suppresses_retry_without_fabricating_another_attempt(self):
        async def execute(work, result):
            if work.operation.probe_id == "resolve":
                result.addresses = ("1.1.1.1",)
                result.outcome = Outcome.SUCCESS
            else:
                result.observed_bytes = 3000
                result.outcome = Outcome.REFUSAL
                result.retry = True

        report = await self.record(
            self.remote(daily_traffic_bytes=3072), execute=execute
        )
        (first,) = self.read(report)
        self.assertEqual(first.outcome, Outcome.REFUSAL)
        (event,) = self.events(report)
        self.assertEqual(event["details"]["reason"], "daily_traffic")
        self.assertEqual(event["details"]["retry_of_sequence"], first.sequence)
        self.assertEqual(report.stats.committed, 1)
        self.assertEqual(report.stats.events, 1)

    async def test_real_queue_overflow_is_counted_once_and_does_not_retry(self):
        release = threading.Event()
        save = RecordingStore.save_batch

        def delayed(store, batch):
            if not release.wait(5):
                raise TimeoutError
            save(store, batch)

        attempts = []

        async def execute(work, result):
            attempts.append(work.attempt)
            result.outcome = Outcome.SUCCESS if len(attempts) == 1 else Outcome.REFUSAL
            result.retry = True

        async def wait(ms):
            self.clock.advance(ms)
            if self.clock.now_ms >= 3000:
                release.set()

        try:
            with (
                patch.object(RecordingStore, "save_batch", delayed),
                patch(
                    "comon.recording.RecordingWriter",
                    side_effect=lambda *args, **kwargs: RecordingWriter(
                        *args, **kwargs, capacity=1
                    ),
                ),
            ):
                report = await run_recording(
                    self.directory,
                    config(3, max_attempts=2),
                    clock=self.clock.read,
                    sleep_ms=wait,
                    execute=execute,
                )
        finally:
            release.set()
        self.assertEqual(attempts, [1, 1, 1])
        self.assertEqual(report.stats.dropped, 2)
        self.assertEqual(report.stats.events, 1)
        self.assertEqual(len(self.read(report)), 1)
        (event,) = self.events(report)
        self.assertEqual(event["details"]["count"], 2)
        self.assertEqual(event["details"]["reason"], "writer_full")

    async def test_probe_exception_retains_progress_and_next_cycle_runs(self):
        async def execute(work, result):
            if work.id == 1:
                result.stage = Stage.CONNECTED
                result.values["demo.connect"] = 3
                raise RuntimeError("private diagnostic")
            result.outcome = Outcome.SUCCESS
            result.stage = Stage.COMPLETE

        report = await self.record(config(2), execute=execute)
        first, last = self.read(report)
        self.assertEqual(first.outcome, Outcome.INTERNAL_ERROR)
        self.assertEqual(first.values, {"demo.connect": 3, "demo.total": None})
        self.assertEqual(last.outcome, Outcome.SUCCESS)

    async def test_short_demo_timeout_never_reports_later_progress(self):
        report = await self.record(config(timeout_ms=15))
        (row,) = self.read(report)
        self.assertEqual(row.outcome, Outcome.TIMEOUT)
        self.assertEqual(row.timing.duration_ms, 15)
        self.assertEqual(row.values, {"demo.connect": 10, "demo.total": None})

    async def test_preflight_has_room_for_exported_suppression(self):
        settings = self.remote()

        async def execute(work, result):
            result.outcome = Outcome.RESOLUTION_ERROR

        report = await self.record(settings, execute=execute)
        (event,) = self.events(report)
        preview = preview_recording(settings, self.directory)
        self.assertGreaterEqual(
            preview["assumptions"]["event_bytes_per_attempt"],
            len(json.dumps(event).encode()),
        )

    async def test_suspend_before_retry_entry_preserves_parent_across_end(self):
        settings = self.remote(
            duration_s=3,
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}],
            probes=[
                {"id": "demo", "interval_s": 2},
                {"id": "tcp", "targets": ["site"], "max_attempts": 2},
            ],
        )
        attempts = []

        async def execute(work, result):
            if work.operation.probe_id == "tcp":
                attempts.append(work.attempt)
                result.outcome = Outcome.REFUSAL
                result.retry = True
            else:
                # The second demo and the TCP retry are dispatched together.
                if work.scheduled_ms == 2000:
                    self.clock.suspend(1100)
                result.outcome = Outcome.SUCCESS

        report = await self.record(settings, execute=execute)
        self.assertEqual(attempts, [1])
        (parent,) = [row for row in self.read(report) if row.probe_id == "tcp"]
        self.assertEqual(parent.outcome, Outcome.REFUSAL)
        (event,) = self.events(report)
        details = event["details"]
        self.assertEqual(details["reason"], "suspend")
        self.assertEqual(details["retry_of_sequence"], parent.sequence)
        self.assertIsNone(details["sequence"])
        self.assertEqual(details["scheduled_ms"], 0)

    async def test_suspend_while_retry_waits_for_cooldown(self):
        settings = self.remote(
            targets=[{"id": "site", "host": "1.1.1.1", "families": [4]}]
        )

        async def sleep(ms):
            if not self.clock.read().suspended_ms:
                self.clock.suspend(50)
            else:
                self.clock.advance(ms)

        async def execute(work, result):
            result.outcome = Outcome.REFUSAL
            result.retry = True

        report = await run_recording(
            self.directory,
            settings,
            clock=self.clock.read,
            sleep_ms=sleep,
            execute=execute,
        )
        (parent,) = self.read(report)
        self.assertEqual(parent.outcome, Outcome.REFUSAL)
        (event,) = self.events(report)
        self.assertEqual(event["details"]["reason"], "suspend")
        self.assertEqual(event["details"]["retry_of_sequence"], parent.sequence)

    async def test_suspend_during_timeout_cleanup_prevents_retry(self):
        async def execute(work, result):
            result.retry = True
            try:
                await asyncio.Event().wait()
            finally:
                self.clock.suspend(50)

        report = await self.record(
            config(timeout_ms=100, max_attempts=2), execute=execute
        )
        (row,) = self.read(report)
        self.assertEqual(row.outcome, Outcome.CANCELLED)
        self.assertIn(Quality.SUSPEND, row.timing.flags)
        self.assertEqual(row.timing.duration_ms, 100)
        self.assertEqual(report.stats.events, 0)

    async def test_active_probe_cancelled_on_suspend_is_not_retried(self):
        async def sleep(ms):
            if not self.clock.read().suspended_ms:
                self.clock.suspend(1200)
            else:
                self.clock.advance(ms)

        async def execute(work, result):
            result.retry = True
            await asyncio.Event().wait()

        report = await run_recording(
            self.directory,
            config(2, max_attempts=2),
            clock=self.clock.read,
            sleep_ms=sleep,
            execute=execute,
        )
        cancelled, gap = self.read(report)
        self.assertEqual(cancelled.outcome, Outcome.CANCELLED)
        self.assertIn(Quality.SUSPEND, cancelled.timing.flags)
        self.assertEqual(gap.outcome, Outcome.SKIPPED)

    async def test_unexpected_database_growth_rolls_back_batch(self):
        sizes = [10, 10, 1000000]
        with (
            patch.object(RecordingStore, "_database_bytes", side_effect=sizes),
            self.assertRaisesRegex(OSError, "growth"),
        ):
            await self.record(
                config().model_copy(update={"recording_limit_bytes": 300000})
            )
        with sqlite3.connect(self.directory / "recordings.sqlite3") as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 0
            )
            self.assertEqual(
                db.execute("SELECT status FROM sessions").fetchone()[0], "interrupted"
            )
        db.close()
