import json
import os
import sqlite3
import unittest
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

from comon.configuration import ExecutionMetadata, parse_configuration
from comon.interchange import decode_observation
from comon.observations import Arm, Connection, Outcome, Session, Stage
from comon.probes import REGISTRY
from comon.storage import Suppression, open_store
from comon.storage._database import _check_private
from comon.storage.export import export_session
from comon.storage.importer import import_session
from comon.timing import FakeClock, Timing


class StorageTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / "private"
        self.path = self.directory / "recordings.sqlite3"
        fixture = Path(__file__).parent / "fixtures" / "observation-v1.json"
        self.first = decode_observation(fixture.read_text(encoding="utf-8"))
        self.session = self.first.session
        self.retry = replace(
            self.first,
            sequence=2,
            attempt=2,
            retry_of_sequence=1,
            outcome=Outcome.SUCCESS,
            last_stage=Stage.COMPLETE,
            metrics=(
                replace(self.first.metrics[0], value=2.5),
                replace(self.first.metrics[1], value=15),
            ),
        )

    def test_reopen_preserves_failure_retry_and_settings(self) -> None:
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            store.save(self.first)
            store.save(self.retry)
        with open_store(self.directory) as store:
            self.assertEqual(
                list(store.observations(self.session.session_id)),
                [self.first, self.retry],
            )
            self.assertEqual(store.configuration(self.session.session_id), {})
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (2,))
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(
                db.execute(
                    "SELECT value FROM metric_values ORDER BY sequence,position"
                ).fetchall(),
                [(0,), (None,), (2.5,), (15,)],
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM targets").fetchone(), (1,)
            )
        if os.name == "posix":
            self.assertEqual(self.directory.stat().st_mode & 0o077, 0)
            self.assertEqual(self.path.stat().st_mode & 0o077, 0)

    def test_reject_inconsistent_records(self) -> None:
        with open_store(self.directory) as store:
            with self.assertRaises(ValueError):
                store.create_session(self.session, {"changed": True})
            with self.assertRaises(ValueError):
                store.save(self.first)
            store.create_session(self.session, {})
            with self.assertRaises(ValueError):
                store.save(self.retry)
            wrong = replace(self.first.metrics[0], unit="s")
            with self.assertRaises(ValueError):
                store.save(replace(self.first, metrics=(wrong, self.first.metrics[1])))
            store.save(self.first)
            for invalid in (
                self.first,
                replace(self.retry, session=replace(self.session, synthetic=False)),
                replace(
                    self.retry,
                    connection=replace(self.retry.connection, target_id="other"),
                ),
            ):
                with self.assertRaises(ValueError):
                    store.save(invalid)
            self.assertEqual(
                list(store.observations(self.session.session_id)), [self.first]
            )

    def selective_session(self, store, retain):
        config = parse_configuration(
            json.dumps(
                {"schema_version": "1.0", "probes": [{"id": "demo", "retain": retain}]}
            )
        )
        session = Session(self.session.device_id, config, synthetic=True)
        store.create_session(session.metadata, config.snapshot())
        return replace(
            self.first,
            session=session.metadata,
            metrics=tuple(m for m in self.first.metrics if m.id in retain),
        )

    def test_retention_rejects_excluded_metric_on_first_write(self) -> None:
        with open_store(self.directory) as store:
            empty = self.selective_session(store, [])
            other = self.selective_session(store, ["demo.connect"])
            store.save(other)
            with self.assertRaisesRegex(ValueError, "retention"):
                store.save(replace(empty, metrics=other.metrics))
            store.save(empty)
            for sample in (empty, other):
                self.assertEqual(
                    list(store.observations(sample.session.session_id)), [sample]
                )

    def test_retention_mismatch_rolls_back_batch_and_preserves_null(self) -> None:
        for metrics in ((), self.first.metrics, self.first.metrics[:1]):
            with self.subTest(metrics=metrics), TemporaryDirectory() as temp:
                root = Path(temp)
                with open_store(root / "source") as store:
                    first = self.selective_session(store, ["demo.total"])
                    self.assertEqual(first.values, {"demo.total": None})
                    key = first.session.session_id
                    store.save(first)
                    second = replace(first, sequence=2)
                    event = Suppression(
                        first.session,
                        FakeClock().read().utc,
                        "rate_limit",
                        "demo",
                        "fixture",
                        6,
                        0,
                        retry_of_sequence=2,
                    )
                    invalid = replace(first, sequence=3, metrics=metrics)
                    with self.assertRaisesRegex(ValueError, "retention"):
                        store.save_batch([second, event, invalid])
                    self.assertEqual(list(store.observations(key)), [first])
                    self.assertEqual(
                        store._db.execute("SELECT COUNT(*) FROM events").fetchone()[0],
                        0,
                    )
                    store.save(second)

                export_session(root / "source", key, root / "bundle")
                self.assertEqual(import_session(root / "bundle", root / "copy"), key)
                with open_store(root / "copy") as store:
                    self.assertEqual(list(store.observations(key)), [first, second])

    def test_invalid_suppression_rolls_back_batch(self) -> None:
        event = Suppression(
            self.session,
            FakeClock().read().utc,
            "rate_limit",
            "demo",
            "fixture",
            6,
            0,
            retry_of_sequence=1,
        )
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            other = replace(self.session, session_id=self.session.device_id)
            store.create_session(other, {})
            store.save(replace(self.first, session=other, sequence=99))
            store.save(self.first)
            for changes in [
                {"retry_of_sequence": 99},
                {"probe_id": "tcp"},
                {"target_id": "other"},
                {"family": 4},
                {"count": True},
            ]:
                with self.subTest(changes=changes), self.assertRaises(ValueError):
                    store.save_batch([replace(event, **changes)])
            with self.assertRaisesRegex(ValueError, "failed attempt"):
                store.save_batch(
                    [event, self.retry, replace(event, retry_of_sequence=2)]
                )
            self.assertEqual(
                store._db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 0
            )
            self.assertEqual(
                list(store.observations(self.session.session_id)), [self.first]
            )

    def test_suppression_cannot_omit_a_remote_target_named_like_the_probe(self) -> None:
        sample = replace(
            self.first,
            probe_id="tcp",
            connection=replace(self.first.connection, target_id="tcp"),
            metrics=(replace(self.first.metrics[0], id="tcp.connect"),),
        )
        event = Suppression(
            self.session,
            FakeClock().read().utc,
            "rate_limit",
            "tcp",
            None,
            6,
            0,
            retry_of_sequence=1,
        )
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            store.save(sample)
            with self.assertRaises(ValueError):
                store.save_batch([event])

    def test_suppressed_retry_requires_failed_attempt(self) -> None:
        now = FakeClock().read()
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            for sequence, outcome in enumerate(
                (Outcome.SUCCESS, Outcome.CANCELLED, Outcome.UNSUPPORTED), start=1
            ):
                with self.subTest(outcome=outcome):
                    store.save(replace(self.first, sequence=sequence, outcome=outcome))
                    event = Suppression(
                        self.session,
                        now.utc,
                        "rate_limit",
                        "demo",
                        "fixture",
                        6,
                        0,
                        retry_of_sequence=sequence,
                    )
                    with self.assertRaisesRegex(ValueError, "failed attempt"):
                        store.save_batch([event])

    def test_suppression_links_and_unlinked_summaries_round_trip(self) -> None:
        now = FakeClock().read()
        skipped = replace(
            self.first,
            sequence=2,
            outcome=Outcome.SKIPPED,
            last_stage=Stage.NONE,
            connection=Connection("demo", Arm.CONTROL),
            timing=Timing.capture(now),
            metrics=tuple(replace(m, value=None) for m in self.first.metrics),
        )
        gap = Suppression(
            self.session, now.utc, "suspend", "demo", None, None, 1000, 3, skipped
        )
        retry = Suppression(
            self.session,
            now.utc,
            "rate_limit",
            "demo",
            "fixture",
            6,
            0,
            retry_of_sequence=1,
        )
        setup = Suppression(
            self.session, now.utc, "rate_limit", "resolve", "site", 4, 0
        )
        overflow = replace(gap, skipped=None, reason="writer_full")
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            store.save(self.first)
            with self.assertRaises(ValueError):
                store.save_batch([replace(gap, target_id="other")])
            with self.assertRaises(ValueError):
                store.save_batch([replace(gap, retry_of_sequence=1)])
            store.save_batch([retry, gap, setup, overflow])

        root = self.directory.parent
        export_session(self.directory, self.session.session_id, root / "bundle")
        key = import_session(root / "bundle", root / "copy")
        export_session(root / "copy", key, root / "again")
        events = (root / "bundle" / "events.jsonl").read_bytes()
        self.assertEqual(len(events.splitlines()), 4)
        self.assertEqual((root / "again" / "events.jsonl").read_bytes(), events)

    def test_export_inside_mixed_batch_sees_only_previous_commit(self) -> None:
        root = self.directory.parent
        key = self.session.session_id
        now = FakeClock().read()
        suppressed = Suppression(
            self.session,
            now.utc,
            "rate_limit",
            "demo",
            "fixture",
            6,
            0,
            retry_of_sequence=1,
        )
        failure = replace(self.first, sequence=2)
        retry = replace(self.retry, sequence=3, retry_of_sequence=2)
        skipped = replace(
            self.first,
            sequence=4,
            outcome=Outcome.SKIPPED,
            last_stage=Stage.NONE,
            timing=Timing.capture(now),
            connection=Connection("demo", Arm.CONTROL),
            metrics=tuple(replace(metric, value=None) for metric in self.first.metrics),
        )
        gap = Suppression(
            self.session, now.utc, "suspend", "demo", None, None, 1000, skipped=skipped
        )
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            store.save_batch([self.first, suppressed])
            check_growth = store._check_growth

            def export_before_commit():
                check_growth()
                self.assertTrue(store._db.in_transaction)
                self.assertEqual(
                    store._db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 2
                )
                export_session(self.directory, key, root / "during")

            with patch.object(store, "_check_growth", export_before_commit):
                store.save_batch([failure, retry, gap])
        export_session(self.directory, key, root / "after")

        for name, expected in (
            ("during", [self.first]),
            ("after", [self.first, failure, retry, skipped]),
        ):
            bundle = root / name
            manifest = json.loads((bundle / "manifest.json").read_bytes())
            self.assertEqual(manifest["sequence_cutoff"], expected[-1].sequence)
            events = [
                json.loads(line)["details"]
                for line in (bundle / "events.jsonl").read_bytes().splitlines()
            ]
            self.assertEqual(len(events), 1 if name == "during" else 2)
            self.assertEqual(events[0]["retry_of_sequence"], 1)
            if name == "after":
                self.assertEqual(events[1]["sequence"], skipped.sequence)
            copy = root / f"{name}-copy"
            self.assertEqual(import_session(bundle, copy), key)
            with open_store(copy) as reader:
                self.assertEqual(list(reader.observations(key)), expected)
                self.assertEqual(
                    reader._db.execute("PRAGMA integrity_check").fetchone()[0], "ok"
                )
                self.assertEqual(
                    reader._db.execute("PRAGMA foreign_key_check").fetchall(), []
                )

    def test_execution_metadata_is_atomic_and_validated(self) -> None:
        config = parse_configuration('{"schema_version":"1.0","probes":[]}')
        session = Session(self.session.device_id, config, synthetic=True)
        now = FakeClock().read().utc
        empty = ExecutionMetadata(schema_version="1.0", control_targets=())
        invalid = ExecutionMetadata(schema_version="1.0", control_targets=("unknown",))
        with open_store(self.directory) as store:
            for execution in [
                (now, invalid),
                (now.replace(tzinfo=None), empty),
                (now, empty.model_copy(update={"schema_version": "2.0"})),
            ]:
                with self.assertRaises(ValueError):
                    store.create_session(
                        session.metadata, config.snapshot(), execution=execution
                    )
            with closing(sqlite3.connect(self.path)) as db:
                db.execute("""CREATE TRIGGER reject_policy BEFORE INSERT ON events
                    WHEN NEW.kind='execution_metadata' BEGIN SELECT RAISE(ABORT,'policy'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                store.create_session(
                    session.metadata, config.snapshot(), execution=(now, empty)
                )
            with self.assertRaises(KeyError):
                store.execution_metadata(session.metadata.session_id)
            with self.assertRaises(KeyError):
                store.configuration(session.metadata.session_id)
            with closing(sqlite3.connect(self.path)) as db:
                for table in ("sessions", "configuration_snapshots", "events"):
                    self.assertEqual(
                        db.execute(f"SELECT COUNT(*) FROM {table}").fetchone(), (0,)
                    )
                db.execute("DROP TRIGGER reject_policy")
            store.create_session(
                session.metadata, config.snapshot(), execution=(now, empty)
            )
            self.assertEqual(
                store.execution_metadata(session.metadata.session_id), empty
            )

    def test_growth_limit_uses_sqlite_pages_and_rolls_back_growth(self) -> None:
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            store.save(self.first)
            pages = store._db.execute("PRAGMA page_count").fetchone()[0]
            size = store._db.execute("PRAGMA page_size").fetchone()[0]
            self.assertEqual(store._database_bytes(), pages * size)
            store.limit_growth(0)
            # The next batch must allocate new pages, even before a WAL checkpoint.
            with self.assertRaisesRegex(OSError, "growth limit"):
                store.save_batch(
                    [replace(self.first, sequence=i) for i in range(2, 102)]
                )
            self.assertEqual(store._database_bytes(), pages * size)
        with open_store(self.directory) as store:
            self.assertEqual(
                list(store.observations(self.session.session_id)), [self.first]
            )

    def test_partial_write_rolls_back(self) -> None:
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            with closing(sqlite3.connect(self.path)) as db:
                db.execute("""CREATE TRIGGER interrupt BEFORE INSERT ON metric_values
                    WHEN NEW.position = 1 BEGIN SELECT RAISE(ABORT,'write failure'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                store.save(self.first)
            with closing(sqlite3.connect(self.path)) as db:
                for table in ("attempts", "targets", "metric_values"):
                    self.assertEqual(
                        db.execute(f"SELECT count(*) FROM {table}").fetchone(), (0,)
                    )

    def test_refuse_newer_database(self) -> None:
        with open_store(self.directory):
            pass
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("PRAGMA user_version = 99")
        with self.assertRaises(ValueError), open_store(self.directory):
            self.fail("Opened incompatible database")

    def test_leave_unrelated_database_alone(self) -> None:
        self.directory.mkdir(mode=0o700)
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("CREATE TABLE unrelated (id INTEGER)")
        self.path.chmod(0o600)
        original = self.path.read_bytes()
        with self.assertRaises(ValueError), open_store(self.directory):
            self.fail("Opened unrelated database")
        self.assertEqual(self.path.read_bytes(), original)

    def test_sessions_keep_independent_settings_and_targets(self) -> None:
        config = {"label": "it's a fixture", "interval": 5}
        with patch(
            "comon.observations.uuid4",
            return_value=UUID("00000000-0000-4000-8000-000000000003"),
        ):
            session = Session(self.session.device_id, config, synthetic=True)
        skipped = session.observe(
            REGISTRY["demo"],
            Outcome.SKIPPED,
            Stage.NONE,
            {},
            timing=Timing.capture(FakeClock().read()),
            connection=Connection("fixture", Arm.CONTROL),
        )
        with open_store(self.directory) as store:
            store.create_session(session.metadata, config)
            config.clear()
            store.create_session(self.session, {})
            store.save(self.first)
            store.save(skipped)
        with open_store(self.directory) as store:
            self.assertEqual(
                store.configuration(session.metadata.session_id),
                {"label": "it's a fixture", "interval": 5},
            )
            self.assertEqual(
                list(store.observations(session.metadata.session_id)), [skipped]
            )
            self.assertEqual(
                list(store.observations(self.session.session_id)), [self.first]
            )

    def test_failed_migration_can_be_retried(self) -> None:
        with patch("comon.storage._database.files") as resources:
            resources.return_value.joinpath.return_value.read_text.return_value = (
                "BEGIN IMMEDIATE; CREATE TABLE sessions (id INTEGER); INVALID SQL;"
            )
            with (
                self.assertRaises(sqlite3.OperationalError),
                open_store(self.directory),
            ):
                self.fail("Opened half-created database")
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            store.save(self.first)

    @unittest.skipUnless(os.name == "posix", "Unix permission bits")
    def test_refuse_exposed_recording_file(self) -> None:
        with open_store(self.directory):
            pass
        self.path.chmod(0o644)
        with self.assertRaises(PermissionError), open_store(self.directory):
            self.fail("Opened a world-readable database")

    def test_windows_rejects_links_without_using_unix_ownership(self) -> None:
        with (
            patch("sys.platform", "win32"),
            patch("os.getuid", create=True) as getuid,
            patch.object(Path, "is_symlink", return_value=False) as linked,
        ):
            _check_private(self.directory)
            getuid.assert_not_called()
            linked.return_value = True
            with self.assertRaisesRegex(ValueError, "symbolic links"):
                _check_private(self.directory)

    def test_query_attempts_and_indexes_directly(self) -> None:
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            store.save(self.first)
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("""
                SELECT synthetic, target_id, selected_ip, family, duration_ms, outcome
                FROM attempts JOIN sessions USING (session_id)
            """).fetchone()
            self.assertEqual(row, (1, "fixture", "2001:db8::1", 6, 15, "tls_error"))
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            for index, key in (
                ("session_time", "session_id"),
                ("target_time", "target_id"),
            ):
                columns = db.execute(
                    "SELECT name FROM pragma_index_info(?) ORDER BY seqno", (index,)
                )
                self.assertEqual(list(columns), [(key,), ("scheduled_utc",)])

    def test_session_registration_and_duplicate_are_atomic(self) -> None:
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            with self.assertRaises(sqlite3.IntegrityError):
                store.create_session(self.session, {})
            store.save(self.first)
            self.assertEqual(
                list(store.observations(self.session.session_id)), [self.first]
            )

    def test_idle_readers_do_not_require_large_wal_checkpoints(self):
        # Keep the writer open. Closing would checkpoint and remove the WAL.
        with open_store(self.directory) as store:
            store.create_session(self.session, {})
            for start in range(1, 481, 12):
                store.save_batch(
                    [replace(self.first, sequence=i) for i in range(start, start + 12)]
                )
            with closing(sqlite3.connect(self.path)) as db:
                page_size = db.execute("PRAGMA page_size").fetchone()[0]
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 480
                )
            size = self.path.with_name("recordings.sqlite3-wal").stat().st_size
            self.assertLess(size, 256 * (page_size + 24) + 32)
