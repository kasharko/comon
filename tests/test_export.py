import hashlib
import json
import os
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from comon.interchange import decode_observation, encode_observation
from comon.observations import configuration_hash
from comon.storage import open_store
from comon.storage.export import export_session


class ExportTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "private"
        self.out = self.root / "snapshot"
        fixture = Path(__file__).parent / "fixtures" / "observation-v1.json"
        sample = decode_observation(fixture.read_text(encoding="utf-8"))
        self.config = {"label": "PRIVATE-SETTING"}
        self.session = replace(
            sample.session, config_hash=configuration_hash(self.config)
        )
        self.key = self.session.session_id
        self.sample = replace(sample, session=self.session)
        with open_store(self.source) as store:
            store.create_session(self.session, self.config)
            store.save(self.sample)

    def manifest(self):
        return json.loads((self.out / "manifest.json").read_bytes())

    def test_one_session_with_ordered_records_checksums_and_units(self) -> None:
        other = replace(self.session, session_id=self.session.device_id)
        with open_store(self.source) as store:
            store.create_session(other, self.config)
            store.save(replace(self.sample, session=other, sequence=3))
            with store._db:
                for key, kind in [
                    (other.session_id, "excluded"),
                    (self.key, "clock_jump"),
                ]:
                    store._db.execute(
                        "INSERT INTO events(session_id,occurred_utc,kind,details_json) VALUES (?,?,?,?)",
                        (
                            str(key),
                            "2000-01-01T00:00:00Z",
                            kind,
                            json.dumps({"text": "a\nbü"}),
                        ),
                    )
        export_session(self.source, self.key, self.out)
        self.assertEqual(
            {p.name for p in self.out.iterdir()},
            {"observations.jsonl", "events.jsonl", "manifest.json"},
        )
        manifest = self.manifest()
        self.assertEqual(manifest["format_version"], "1.0")
        self.assertEqual(
            manifest["session"], json.loads(encode_observation(self.sample))["session"]
        )
        self.assertEqual(manifest["status"], "completed")
        self.assertEqual(manifest["sequence_cutoff"], 1)
        self.assertEqual(manifest["units"], {"demo.connect": "ms", "demo.total": "ms"})
        self.assertIn("configuration", manifest["exclusions"])
        for name in ("events.jsonl", "observations.jsonl"):
            raw = (self.out / name).read_bytes()
            self.assertEqual(raw.count(b"\n"), 1)
            self.assertTrue(raw.endswith(b"\n"))
            self.assertNotIn(b"\r", raw)
            self.assertEqual(
                manifest["files"][name],
                {
                    "records": 1,
                    "bytes": len(raw),
                    "sha256": hashlib.sha256(raw).hexdigest(),
                },
            )
        event = json.loads((self.out / "events.jsonl").read_bytes())
        self.assertEqual(event["kind"], "clock_jump")
        self.assertEqual(event["details"], {"text": "a\nbü"})
        self.assertEqual(
            decode_observation(
                (self.out / "observations.jsonl").read_text(encoding="utf-8")
            ),
            self.sample,
        )
        for path in self.out.iterdir():
            self.assertNotIn(b"PRIVATE-SETTING", path.read_bytes())
            if os.name == "posix":
                self.assertEqual(path.stat().st_mode & 0o077, 0)
        if os.name == "posix":
            self.assertEqual(self.out.stat().st_mode & 0o077, 0)

    def test_live_snapshot_excludes_later_commits_in_both_files(self) -> None:
        active = replace(self.session, session_id=self.session.device_id)
        first = replace(self.sample, session=active, sequence=3)
        with open_store(self.source) as writer:
            writer.create_session(active, self.config)
            writer.save(first)

            def during_export(record):
                self.assertFalse(self.out.exists())
                writer.save(replace(first, sequence=4))
                with writer._db:
                    writer._db.execute(
                        "INSERT INTO events(session_id,occurred_utc,kind,details_json) VALUES (?,?,'late','{}')",
                        (str(active.session_id), "2000-01-01T00:00:00Z"),
                    )
                return encode_observation(record)

            with patch(
                "comon.storage.export.encode_observation", side_effect=during_export
            ):
                export_session(self.source, active.session_id, self.out)
            self.assertEqual(
                [o.sequence for o in writer.observations(active.session_id)], [3, 4]
            )
        manifest = self.manifest()
        self.assertEqual(manifest["sequence_cutoff"], 3)
        self.assertEqual(manifest["status"], "recording")
        self.assertEqual((self.out / "events.jsonl").read_bytes(), b"")
        self.assertEqual(
            (self.out / "observations.jsonl").read_bytes(),
            (encode_observation(first) + "\n").encode(),
        )

    def test_empty_session(self) -> None:
        empty = replace(self.session, session_id=self.session.device_id)
        with open_store(self.source) as store:
            store.create_session(empty, self.config)
        export_session(self.source, empty.session_id, self.out)
        self.assertEqual(self.manifest()["sequence_cutoff"], 0)
        self.assertEqual(self.manifest()["units"], {})
        for name in ("events.jsonl", "observations.jsonl"):
            self.assertEqual((self.out / name).read_bytes(), b"")
            self.assertEqual(self.manifest()["files"][name]["records"], 0)

    def test_missing_source_and_unknown_session_create_nothing(self) -> None:
        with self.assertRaises(FileNotFoundError):
            export_session(self.root / "missing", self.key, self.out)
        with self.assertRaises(KeyError):
            export_session(self.source, self.session.device_id, self.out)
        self.assertEqual(list(self.root.iterdir()), [self.source])

    def test_unsupported_platform_rejected_before_staging(self) -> None:
        with (
            patch("comon.storage.export.sys", SimpleNamespace(platform="darwin")),
            patch(
                "comon.storage.export.TemporaryDirectory", wraps=TemporaryDirectory
            ) as staging,
            self.assertRaisesRegex(NotImplementedError, "Linux or Windows"),
        ):
            export_session(self.source, self.key, self.out)
        staging.assert_not_called()
        self.assertEqual(set(self.root.iterdir()), {self.source})

    def test_windows_uses_rename_for_publication(self) -> None:
        with (
            patch("comon.storage.export.sys", SimpleNamespace(platform="win32")),
            patch.object(Path, "rename", autospec=True) as rename,
        ):
            export_session(self.source, self.key, self.out)
        rename.assert_called_once()
        staged, destination = rename.call_args.args
        self.assertEqual(staged.parent, self.root)
        self.assertEqual(destination, self.out)

    def test_existing_destination_is_untouched(self) -> None:
        self.out.mkdir()
        with self.assertRaises(FileExistsError):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.out.iterdir()), [])

    def test_destination_created_during_export_is_untouched(self) -> None:
        def compete(record):
            self.out.mkdir()
            return encode_observation(record)

        with (
            patch("comon.storage.export.encode_observation", side_effect=compete),
            self.assertRaises(FileExistsError),
        ):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.out.iterdir()), [])

    def test_interruption_removes_staging_files(self) -> None:
        with (
            patch(
                "comon.storage.export.encode_observation", side_effect=KeyboardInterrupt
            ),
            self.assertRaises(KeyboardInterrupt),
        ):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.root.iterdir()), [self.source])
        with open_store(self.source) as store:
            self.assertEqual(list(store.observations(self.key)), [self.sample])

    def test_disk_reserve(self) -> None:
        usage = SimpleNamespace(total=1024**3, free=512 * 1024**2)
        with patch("shutil.disk_usage", return_value=usage), self.assertRaises(OSError):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.root.iterdir()), [self.source])

    def test_export_size_bound(self) -> None:
        with (
            patch("comon.storage.export.MAX_EXPORT_BYTES", 100),
            self.assertRaises(ValueError),
        ):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.root.iterdir()), [self.source])

    def test_invalid_event_stops_publication(self) -> None:
        with open_store(self.source) as store, store._db:
            store._db.execute(
                "INSERT INTO events(session_id,occurred_utc,kind,details_json) VALUES (?,?,'bad','{')",
                (str(self.key), "2000-01-01T00:00:00Z"),
            )
        with self.assertRaises(ValueError):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.root.iterdir()), [self.source])

    def test_multiple_records_keep_sequence_gaps_and_order(self) -> None:
        active = replace(self.session, session_id=self.session.device_id)
        samples = [replace(self.sample, session=active, sequence=n) for n in (1, 3, 10)]
        with open_store(self.source) as store:
            store.create_session(active, self.config)
            store.save_batch(samples)
        export_session(self.source, active.session_id, self.out)
        with (self.out / "observations.jsonl").open(encoding="utf-8") as stream:
            self.assertEqual([decode_observation(line) for line in stream], samples)
        self.assertEqual(self.manifest()["sequence_cutoff"], 10)
        self.assertEqual(self.manifest()["files"]["observations.jsonl"]["records"], 3)

    def test_refuse_linked_destination_parent(self) -> None:
        with (
            patch.object(Path, "is_symlink", lambda path: path == self.root),
            self.assertRaises(ValueError),
        ):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.root.iterdir()), [self.source])

    def test_no_unrelated_session_columns_in_manifest(self) -> None:
        with open_store(self.source) as store, store._db:
            store._db.execute(
                "ALTER TABLE sessions ADD COLUMN local_note TEXT DEFAULT 'sensitive'"
            )
        export_session(self.source, self.key, self.out)
        self.assertNotIn("local_note", self.manifest()["session"])

    def test_oversized_event_stops_publication(self) -> None:
        with open_store(self.source) as store, store._db:
            store._db.execute(
                "INSERT INTO events(session_id,occurred_utc,kind,details_json) VALUES (?,?,'large',?)",
                (
                    str(self.key),
                    "2000-01-01T00:00:00Z",
                    json.dumps({"text": "x" * 65536}),
                ),
            )
        with self.assertRaisesRegex(ValueError, "64 KiB"):
            export_session(self.source, self.key, self.out)
        self.assertEqual(list(self.root.iterdir()), [self.source])
