import asyncio
import sqlite3
import threading
import unittest
from contextlib import closing
from dataclasses import replace
from itertools import pairwise
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from unittest.mock import patch

from comon.interchange import decode_observation
from comon.storage import RecordingStore, open_store
from comon.storage.writer import RecordingWriter


async def wait_for_event(event: threading.Event) -> None:
    if not await asyncio.to_thread(event.wait, 3):
        raise TimeoutError("Writer did not signal the event")


class WriterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / "private"
        fixture = Path(__file__).parent / "fixtures" / "observation-v1.json"
        self.sample = decode_observation(fixture.read_text(encoding="utf-8"))
        self.session = self.sample.session

    def check_saved(self, expected):
        self.assertEqual(self.load(), expected)

    def check_status(self, expected: str) -> None:
        with open_store(self.directory) as store:
            self.assertEqual(store.session_status(self.session.session_id), expected)

    def load(self):
        with open_store(self.directory) as store:
            return list(store.observations(self.session.session_id))

    async def test_concurrent_producers_drain_in_order_on_one_thread(self) -> None:
        loop_thread = threading.get_ident()
        calls = []
        save = RecordingStore.save_batch

        def track(store, batch):
            calls.append((threading.get_ident(), len(batch)))
            save(store, batch)

        records = [replace(self.sample, sequence=i) for i in range(1, 12)]
        writer = RecordingWriter(self.directory, self.session, {}, batch_size=4)

        async def submit(record):
            self.assertTrue(writer.submit(record))

        with (
            patch.object(RecordingStore, "save_batch", track),
            patch("comon.storage.writer.monotonic", return_value=0),
        ):
            async with writer:
                await asyncio.gather(*(submit(r) for r in records))
        self.addCleanup(self.check_saved, records)
        self.addCleanup(self.check_status, "completed")
        self.assertEqual(len({t for t, _ in calls}), 1)
        self.assertNotEqual(calls[0][0], loop_thread)
        self.assertEqual([size for _, size in calls], [4, 4, 3])
        self.assertEqual(writer.stats.committed, 11)
        self.assertEqual(writer.stats.pending, 0)
        with self.assertRaises(RuntimeError):
            writer.submit(self.sample)

    async def test_slow_sqlite_does_not_block_loop_and_capacity_is_bounded(
        self,
    ) -> None:
        started = threading.Event()
        release = threading.Event()
        save = RecordingStore.save_batch

        def blocked(store, batch):
            started.set()
            if not release.wait(5):
                raise TimeoutError("Event loop failed to release writer")
            save(store, batch)

        with patch.object(RecordingStore, "save_batch", blocked):
            async with RecordingWriter(
                self.directory, self.session, {}, capacity=2, batch_size=1
            ) as writer:
                try:
                    self.assertTrue(writer.submit(self.sample))
                    await wait_for_event(started)
                    self.assertTrue(writer.submit(replace(self.sample, sequence=2)))
                    self.assertFalse(writer.submit(replace(self.sample, sequence=3)))
                    self.assertEqual(writer.stats.pending, 2)
                    self.assertEqual(writer.stats.dropped, 1)
                finally:
                    release.set()
        self.assertEqual(writer.stats.committed, 2)

    async def test_partial_batch_commits_while_open(self) -> None:
        done = threading.Event()
        save = RecordingStore.save_batch

        def notify(store, batch):
            save(store, batch)
            done.set()

        with (
            patch.object(RecordingStore, "save_batch", notify),
            patch("comon.storage.writer.monotonic", side_effect=[0, 0.25, 0.26]),
        ):
            async with RecordingWriter(self.directory, self.session, {}) as writer:
                writer.submit(self.sample)
                await wait_for_event(done)
                self.addCleanup(self.check_saved, [self.sample])
        self.assertEqual(writer.stats.max_busy_gap_ms, 260)

    async def test_sustained_commits_visible_to_a_second_connection(self):
        # Keep submitting below the 32-row threshold for several one-second windows.
        visible = []
        save = RecordingStore.save_batch

        def observe(store, batch):
            save(store, batch)
            with closing(
                sqlite3.connect(self.directory / "recordings.sqlite3")
            ) as reader:
                count = reader.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]
            visible.append((monotonic(), count, batch[-1].sequence))

        writer = RecordingWriter(self.directory, self.session, {})
        with patch.object(RecordingStore, "save_batch", observe):
            async with writer:
                start = monotonic()
                sequence = 0
                while monotonic() - start < 3.2:
                    sequence += 1
                    self.assertTrue(
                        writer.submit(replace(self.sample, sequence=sequence))
                    )
                    await asyncio.sleep(0.05)
                stop = monotonic()
                during = list(visible)
        self.assertGreaterEqual(len(during), 3)
        times = [start, *(t for t, _, _ in during), stop]
        gaps = [b - a for a, b in pairwise(times)]
        self.assertLessEqual(max(gaps), 1.0, gaps)
        self.assertTrue(all(count == expected for _, count, expected in visible))
        self.assertEqual(visible[-1][1], sequence)
        self.assertEqual(writer.stats.committed, sequence)
        self.assertEqual(writer.stats.late_commits, 0)
        self.assertLessEqual(writer.stats.max_busy_gap_ms, 1000)
        self.assertEqual(writer.stats.dropped, 0)

    async def test_failed_batch_rolls_back_and_reports_all_unsaved_work(self) -> None:
        writer = RecordingWriter(self.directory, self.session, {}, batch_size=3)
        with self.assertRaisesRegex(ValueError, "increasing"):
            async with writer:
                writer.submit(self.sample)
                writer.submit(self.sample)
                writer.submit(replace(self.sample, sequence=3))
        self.assertEqual(writer.stats.failed, 3)
        self.assertEqual(writer.stats.committed, 0)
        self.assertEqual(writer.stats.pending, 0)
        self.addCleanup(self.check_saved, [])
        self.addCleanup(self.check_status, "interrupted")

    async def test_startup_error_reaches_caller(self) -> None:
        with self.assertRaises(ValueError):
            async with RecordingWriter(self.directory, self.session, {"wrong": True}):
                self.fail("Writer accepted mismatched settings")

    async def test_reject_invalid_limits(self) -> None:
        for value in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                RecordingWriter(self.directory, self.session, {}, capacity=value)

    async def test_cancel_during_startup(self) -> None:
        started = threading.Event()
        release = threading.Event()
        create = RecordingStore.create_session

        def delayed(store, metadata, config, **kwargs):
            started.set()
            if not release.wait(5):
                raise TimeoutError("Startup barrier timed out")
            create(store, metadata, config, **kwargs)

        writer = RecordingWriter(self.directory, self.session, {})
        with patch.object(RecordingStore, "create_session", delayed):
            task = asyncio.create_task(writer.__aenter__())
            try:
                await wait_for_event(started)
                task.cancel()
                await asyncio.sleep(0)
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(task, 3)
        with self.assertRaises(RuntimeError):
            writer.submit(self.sample)
        self.assertFalse(writer._thread.is_alive())

        def check_cancelled_session():
            # Opening the store would recover unfinished sessions before inspection.
            with closing(sqlite3.connect(self.directory / "recordings.sqlite3")) as db:
                row = db.execute(
                    "SELECT status FROM sessions WHERE session_id=?",
                    (str(self.session.session_id),),
                ).fetchone()
                self.assertEqual(row, ("interrupted",))
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM attempts").fetchone(), (0,)
                )

        await asyncio.to_thread(check_cancelled_session)

    async def test_only_one_background_writer_owns_database(self) -> None:
        other = replace(self.session, session_id=self.session.device_id)
        async with RecordingWriter(self.directory, self.session, {}):
            with self.assertRaisesRegex(RuntimeError, "already"):
                async with RecordingWriter(self.directory, other, {}):
                    self.fail("Opened two writers")
        async with RecordingWriter(self.directory, other, {}) as writer:
            with self.assertRaises(ValueError):
                writer.submit(self.sample)

    async def test_cancel_producer_drains_accepted_samples(self) -> None:
        writer = RecordingWriter(self.directory, self.session, {})
        queued = asyncio.Event()

        async def record():
            async with writer:
                writer.submit(self.sample)
                queued.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(record())
        await asyncio.wait_for(queued.wait(), 3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(writer.stats.committed, 1)
        self.addCleanup(self.check_saved, [self.sample])

    async def test_cancel_during_shutdown_waits_for_final_commit(self) -> None:
        await self.check_cancel_during_shutdown(1)

    async def test_repeated_cancel_during_shutdown_still_joins_writer(self) -> None:
        await self.check_cancel_during_shutdown(2)

    async def check_cancel_during_shutdown(self, cancellations: int) -> None:
        started = threading.Event()
        release = threading.Event()
        save = RecordingStore.save_batch
        writer = RecordingWriter(self.directory, self.session, {})

        def delayed(store, batch):
            started.set()
            if not release.wait(5):
                raise TimeoutError("Final commit was never released")
            save(store, batch)

        async def record():
            async with writer:
                writer.submit(self.sample)

        with patch.object(RecordingStore, "save_batch", delayed):
            task = asyncio.create_task(record())
            try:
                await wait_for_event(started)
                for _ in range(cancellations):
                    task.cancel()
                    await asyncio.sleep(0)
                await asyncio.sleep(0)
                finished_early = task.done()
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertFalse(finished_early)
        self.assertFalse(writer._thread.is_alive())
        self.assertEqual(writer.stats.committed, 1)
        # Inspect the final status before any recovery on reopen.
        with closing(sqlite3.connect(self.directory / "recordings.sqlite3")) as db:
            self.assertEqual(
                db.execute("SELECT status FROM sessions").fetchall(), [("interrupted",)]
            )
        self.addCleanup(self.check_saved, [self.sample])

    async def test_database_lock_reports_unsaved_batch(self) -> None:
        writer = RecordingWriter(self.directory, self.session, {}, batch_size=1)
        save = RecordingStore.save_batch

        def contend(store, batch):
            # Keep both connections on the worker thread and fail immediately.
            with closing(
                sqlite3.connect(self.directory / "recordings.sqlite3")
            ) as other:
                other.execute("BEGIN IMMEDIATE")
                store._db.execute("PRAGMA busy_timeout=0")
                save(store, batch)

        with (
            patch.object(RecordingStore, "save_batch", contend),
            self.assertRaisesRegex(sqlite3.OperationalError, "locked"),
        ):
            async with writer:
                self.assertTrue(writer.submit(self.sample))
        self.assertEqual(writer.stats.failed, 1)
        self.assertEqual(writer.stats.committed, 0)
        self.addCleanup(self.check_saved, [])
        self.addCleanup(self.check_status, "interrupted")

    async def test_busy_commit_gaps_exclude_idle_time_and_count_slow_commits(self):
        now = 0.0
        release = threading.Event()
        drained = threading.Event()
        save = RecordingStore.save_batch

        def controlled(store, batch):
            nonlocal now
            if not release.wait(5):
                raise TimeoutError
            save(store, batch)
            now += {1: 0.75, 2: 1, 3: 1.25, 4: 0.5}[batch[0].sequence]

        def timestamp():
            value = now
            if value == 3.0:
                drained.set()
            return value

        writer = RecordingWriter(self.directory, self.session, {}, batch_size=1)
        with (
            patch.object(RecordingStore, "save_batch", controlled),
            patch("comon.storage.writer.monotonic", side_effect=timestamp),
        ):
            async with writer:
                for sequence in range(1, 4):
                    self.assertTrue(
                        writer.submit(replace(self.sample, sequence=sequence))
                    )
                release.set()
                await wait_for_event(drained)
                now += 60
                self.assertTrue(writer.submit(replace(self.sample, sequence=4)))
        self.assertEqual(writer.stats.committed, 4)
        self.assertEqual(writer.stats.late_commits, 1)
        self.assertEqual(writer.stats.max_busy_gap_ms, 1250)
