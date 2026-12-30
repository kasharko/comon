import json
import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from dataclasses import replace
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from comon.interchange import decode_observation
from comon.storage import Suppression, open_store


class RecoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / "private"
        self.path = self.directory / "recordings.sqlite3"
        self.fixture = Path(__file__).parent / "fixtures" / "observation-v1.json"
        self.sample = decode_observation(self.fixture.read_text(encoding="utf-8"))
        self.session = self.sample.session
        self.key = self.session.session_id

    def test_live_reader_cannot_recover_or_write(self) -> None:
        with open_store(self.directory) as writer:
            writer.create_session(self.session, {})
            with open_store(self.directory) as reader:
                self.assertEqual(reader.session_status(self.key), "recording")
                with self.assertRaises(RuntimeError):
                    reader.save(self.sample)
                writer.save(self.sample)
                self.assertEqual(list(reader.observations(self.key)), [self.sample])
        with open_store(self.directory) as store:
            self.assertEqual(store.session_status(self.key), "completed")
            with self.assertRaises(ValueError):
                store.save(replace(self.sample, sequence=2))
            with self.assertRaises(KeyError):
                store.session_status(self.session.device_id)

    def test_crash_recovers_only_unfinished_session(self) -> None:
        previous = replace(self.session, session_id=self.session.device_id)
        with open_store(self.directory) as store:
            store.create_session(previous, {})
        program = """
import os, sys
from pathlib import Path
from comon.interchange import decode_observation
from comon.storage import open_store

sample = decode_observation(Path(sys.argv[2]).read_text(encoding="utf-8"))
with open_store(Path(sys.argv[1])) as store:
    store.create_session(sample.session, {})
    store.save(sample)
    store._db.execute("DELETE FROM metric_values")
    os._exit(17)
"""
        result = subprocess.run(
            [sys.executable, "-c", program, self.directory, self.fixture],
            timeout=15,
            check=False,
        )
        self.assertEqual(result.returncode, 17)
        for _ in range(2):
            with open_store(self.directory) as store:
                self.assertEqual(store.session_status(previous.session_id), "completed")
                self.assertEqual(store.session_status(self.key), "interrupted")
                self.assertEqual(list(store.observations(self.key)), [self.sample])

    def test_disk_reserve_checked_again_before_each_batch(self) -> None:
        mib = 1024**2
        for total, free in [(4096, 511), (20000, 999), (4096, 512)]:
            with self.subTest(total=total, free=free):
                directory = self.directory / str(free)
                usage = SimpleNamespace(total=total * mib, free=free * mib + 1)
                with (
                    self.assertRaisesRegex(OSError, "reserved"),
                    open_store(directory) as store,
                ):
                    store.create_session(self.session, {})
                    store.save(self.sample)
                    with patch("shutil.disk_usage", return_value=usage):
                        store.save(replace(self.sample, sequence=2))
                with open_store(directory) as store:
                    self.assertEqual(store.session_status(self.key), "interrupted")
                    self.assertEqual(list(store.observations(self.key)), [self.sample])

    def test_sqlite_full_rolls_back_batch_and_keeps_previous_commit(self) -> None:
        event = Suppression(
            self.session,
            self.sample.timing.scheduled_utc,
            "rate_limit",
            "demo",
            "fixture",
            6,
            0,
            retry_of_sequence=1,
        )
        with (
            self.assertRaises(sqlite3.OperationalError) as failure,
            open_store(self.directory) as store,
        ):
            store.create_session(self.session, {})
            store.save_batch([self.sample, event])
            # Refuse file growth without filling the machine's disk.
            store._db.execute("PRAGMA max_page_count=1")
            store.save_batch(
                [
                    replace(self.sample, sequence=2),
                    replace(event, retry_of_sequence=2),
                    *(replace(self.sample, sequence=i) for i in range(3, 101)),
                ]
            )
        self.assertEqual(failure.exception.sqlite_errorcode, sqlite3.SQLITE_FULL)
        with closing(sqlite3.connect(self.path)) as db:
            ((raw,),) = db.execute("SELECT details_json FROM events").fetchall()
            self.assertEqual(json.loads(raw)["retry_of_sequence"], 1)
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
        with open_store(self.directory) as store:
            self.assertEqual(store.session_status(self.key), "interrupted")
            self.assertEqual(list(store.observations(self.key)), [self.sample])

    def test_another_process_can_only_inspect_live_session(self) -> None:
        program = """
import sys
from pathlib import Path
from uuid import UUID
from comon.storage import open_store

with open_store(Path(sys.argv[1])) as reader:
    print(reader.session_status(UUID(sys.argv[2])))
"""
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            result = subprocess.run(
                [sys.executable, "-c", program, self.directory, str(self.key)],
                timeout=15,
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.stdout.strip(), "recording")
            store.save(self.sample)

    def make_v1(self) -> None:
        self.directory.mkdir(mode=0o700)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript(
                files("comon.storage")
                .joinpath("001_initial.sql")
                .read_text(encoding="utf-8")
            )
            db.execute(
                "INSERT INTO sessions VALUES (?,?,?,1,'fixture','1','1.0','0.1.0')",
                (str(self.key), str(self.session.device_id), self.session.config_hash),
            )
            db.execute(
                "INSERT INTO configuration_snapshots VALUES (?, '{}')", (str(self.key),)
            )
        self.path.chmod(0o600)

    def test_upgrade_keeps_verified_private_backup_and_legacy_settings(self) -> None:
        self.make_v1()
        # Populate the original schema directly so the current writer cannot
        # normalize away differences before the migration is exercised.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO targets VALUES (?, 'fixture')", (str(self.key),))
            db.execute(
                """INSERT INTO attempts VALUES (
                    ?, 1, 'fixture', '2000-01-01T00:00:00.000000Z', 'demo', '1',
                    1, NULL, 'tls_error', 'connected', '2000-01-01T00:01:00Z',
                    '2000-01-01T00:00:58.015000Z', 15, 0,
                    '["clock_jump","suspend_resume","sync_unknown"]',
                    'reuse', '2001:db8::1', 6, 'test-ü', 'A', 0, 0
                )""",
                (str(self.key),),
            )
            db.executemany(
                "INSERT INTO metric_values VALUES (?, 1, ?, ?, 'ms', ?)",
                [
                    (str(self.key), 0, "demo.connect", 0),
                    (str(self.key), 1, "demo.total", None),
                ],
            )
        for _ in range(2):
            with open_store(self.directory) as store:
                self.assertEqual(store.session_status(self.key), "unknown")
                self.assertEqual(store.configuration(self.key), {})
                self.assertIsNone(store.execution_metadata(self.key))
                self.assertEqual(list(store.observations(self.key)), [self.sample])
        (backup,) = self.directory.glob("recordings-v1-*.sqlite3")
        if os.name == "posix":
            self.assertEqual(backup.stat().st_mode & 0o077, 0)
        with closing(sqlite3.connect(backup)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (1,))
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM attempts").fetchone(), (1,)
            )
            self.assertEqual(
                db.execute("SELECT session_id FROM sessions").fetchone(),
                (str(self.key),),
            )

    def test_failed_upgrade_leaves_original_usable_and_retry_keeps_backup(self) -> None:
        self.make_v1()
        with patch("comon.storage._database.files") as resources:
            resources.return_value.joinpath.return_value.read_text.return_value = (
                "BEGIN IMMEDIATE; DELETE FROM configuration_snapshots; INVALID SQL;"
            )
            with (
                self.assertRaises(sqlite3.OperationalError),
                open_store(self.directory),
            ):
                self.fail("Opened after failed upgrade")
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (1,))
            self.assertEqual(
                db.execute("SELECT session_id FROM sessions").fetchone(),
                (str(self.key),),
            )
            self.assertEqual(
                db.execute(
                    "SELECT config_json FROM configuration_snapshots"
                ).fetchone(),
                ("{}",),
            )
        (first,) = self.directory.glob("recordings-v1-*.sqlite3")
        with open_store(self.directory):
            pass
        self.assertTrue(first.exists())
        self.assertEqual(len(list(self.directory.glob("recordings-v1-*.sqlite3"))), 2)

    def test_no_upgrade_without_backup_space(self) -> None:
        self.make_v1()
        original = self.path.read_bytes()
        usage = SimpleNamespace(total=1024**3, free=512 * 1024**2 + 1)
        with (
            patch("shutil.disk_usage", return_value=usage),
            self.assertRaises(OSError),
            open_store(self.directory),
        ):
            self.fail("Upgraded without space for a backup")
        self.assertEqual(self.path.read_bytes(), original)
        self.assertFalse(list(self.directory.glob("recordings-v1-*.sqlite3")))

    def test_invalid_backup_stops_upgrade(self) -> None:
        self.make_v1()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA foreign_keys = OFF")
            db.execute("DELETE FROM sessions")
        original = self.path.read_bytes()
        with self.assertRaisesRegex(ValueError, "backup"), open_store(self.directory):
            self.fail("Opened after foreign key verification failure")
        self.assertEqual(self.path.read_bytes(), original)
        self.assertFalse(list(self.directory.glob("recordings-v1-*")))

    def test_backup_cannot_replace_existing_file(self) -> None:
        self.make_v1()
        backup = self.directory / "recordings-v1-fixture.sqlite3"
        backup.write_bytes(b"earlier backup")
        temporary = backup.with_suffix(".tmp")
        with (
            patch(
                "comon.storage._database.mkstemp",
                return_value=(
                    os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600),
                    str(temporary),
                ),
            ),
            self.assertRaises(FileExistsError),
            open_store(self.directory),
        ):
            self.fail("Overwrote previous backup")
        self.assertEqual(backup.read_bytes(), b"earlier backup")
