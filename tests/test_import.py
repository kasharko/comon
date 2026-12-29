import hashlib
import json
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from comon.interchange import decode_observation
from comon.storage import open_store
from comon.storage.export import export_session
from comon.storage.importer import import_session


class ImportTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "source"
        self.bundle = self.root / "bundle"
        self.out = self.root / "offline"
        self.manifest = self.bundle / "manifest.json"
        fixture = Path(__file__).parent / "fixtures" / "observation-v1.json"
        self.sample = decode_observation(fixture.read_text(encoding="utf-8"))
        self.key = self.sample.session.session_id
        retry = replace(self.sample, sequence=3, attempt=2, retry_of_sequence=1)
        self.samples = [self.sample, retry]
        with open_store(self.source) as store:
            store.create_session(self.sample.session, {})
            store.save_batch(self.samples)
            with store._db:
                store._db.execute(
                    "INSERT INTO events VALUES (7,?,?,?,?)",
                    (
                        str(self.key),
                        "2000-01-01T00:00:00Z",
                        "note",
                        json.dumps({"text": "'); DROP TABLE sessions; --"}),
                    ),
                )
            export_session(self.source, self.key, self.bundle)
        self.original = json.loads(self.manifest.read_bytes())

    def reject(self):
        with self.assertRaises(ValueError):
            import_session(self.bundle, self.out)
        self.assertEqual(set(self.root.iterdir()), {self.source, self.bundle})

    def rewrite(self, name, raw):
        (self.bundle / name).write_bytes(raw)
        self.original["files"][name] = {
            "bytes": len(raw),
            "records": raw.count(b"\n"),
            "sha256": hashlib.sha256(raw).hexdigest(),
        }
        self.manifest.write_bytes(json.dumps(self.original).encode())

    def test_live_snapshot_is_read_only_and_preserves_events(self):
        with patch("comon.probes.SyntheticProbe.measure", side_effect=AssertionError):
            self.assertEqual(import_session(self.bundle, self.out), self.key)
        with open_store(self.out) as store:
            self.assertEqual(store.session_status(self.key), "recording")
            self.assertEqual(list(store.observations(self.key)), self.samples)
            with self.assertRaises(KeyError):
                store.configuration(self.key)
            with self.assertRaises(RuntimeError):
                store.save(replace(self.sample, sequence=4))
        copy = self.root / "again"
        export_session(self.out, self.key, copy)
        for file in self.bundle.iterdir():
            self.assertEqual(file.read_bytes(), (copy / file.name).read_bytes())

    def test_legacy_execution_metadata_is_unknown(self):
        import_session(self.bundle, self.out)
        for directory in (self.source, self.out):
            with open_store(directory) as store:
                self.assertIsNone(store.execution_metadata(self.key))

    def test_reject_invalid_execution_metadata(self):
        name = "events.jsonl"
        event = json.loads((self.bundle / name).read_bytes())
        event["kind"] = "execution_metadata"
        valid = {"schema_version": "1.0", "control_targets": ["site"]}
        invalid = [
            {},
            {"schema_version": "1.0"},
            {**valid, "schema_version": "2.0"},
            {**valid, "host": "a.example.com"},
            *[
                {**valid, "control_targets": value}
                for value in (
                    "site",
                    None,
                    [True],
                    ["site", "site"],
                    ["a.example.com"],
                    ["a" * 64],
                    [f"t{i}" for i in range(9)],
                )
            ],
        ]
        for index, details in enumerate([*invalid, valid]):
            with self.subTest(details=details):
                event["details"] = details
                raw = json.dumps(event).encode() + b"\n"
                if details == valid:
                    raw += json.dumps({**event, "event_id": 8}).encode() + b"\n"
                self.rewrite(name, raw)
                destination = self.root / f"invalid-{index}"
                with self.assertRaises(ValueError):
                    import_session(self.bundle, destination)
                self.assertFalse(destination.exists())

    def test_unsupported_platform_rejected_before_staging(self) -> None:
        with (
            patch("comon.storage.export.sys", SimpleNamespace(platform="darwin")),
            patch(
                "comon.storage.importer.TemporaryDirectory", wraps=TemporaryDirectory
            ) as staging,
            self.assertRaisesRegex(NotImplementedError, "Linux or Windows"),
        ):
            import_session(self.bundle, self.out)
        staging.assert_not_called()
        self.assertEqual(set(self.root.iterdir()), {self.source, self.bundle})

    def test_destination_created_during_import_is_untouched(self) -> None:
        def compete(line):
            if not self.out.exists():
                self.out.mkdir()
            return decode_observation(line)

        with (
            patch("comon.storage.importer.decode_observation", side_effect=compete),
            self.assertRaises(FileExistsError),
        ):
            import_session(self.bundle, self.out)
        self.assertEqual(list(self.out.iterdir()), [])
        self.assertEqual(set(self.root.iterdir()), {self.source, self.bundle, self.out})

    def test_existing_destination(self):
        with self.assertRaises(FileExistsError):
            import_session(self.bundle, self.source)

    def test_empty_completed_session(self):
        key = self.sample.session.device_id
        with open_store(self.source) as store:
            store.create_session(replace(self.sample.session, session_id=key), {})
        export_session(self.source, key, self.root / "empty")
        import_session(self.root / "empty", self.out)
        with open_store(self.out) as store:
            self.assertEqual(store.session_status(key), "completed")
            self.assertEqual(list(store.observations(key)), [])

    def test_manifest_validation(self):
        for field, value in [
            ("format_version", "99.0"),
            ("units", {}),
            ("sequence_cutoff", True),
            ("sequence_cutoff", 2),
            ("sequence_cutoff", 4),
            ("status", "bad"),
            ("files", {"../escape": {}}),
            ("unexpected", 1),
        ]:
            with self.subTest(field=field, value=value):
                self.manifest.write_bytes(
                    json.dumps({**self.original, field: value}).encode()
                )
                self.reject()

    def test_duplicate_keys_and_invalid_bytes(self):
        for data in [
            b'{"status":"completed",' + self.manifest.read_bytes()[1:],
            b"\xff",
            b"SQLite format 3\0",
            b" " * 65538,
        ]:
            self.manifest.write_bytes(data)
            self.reject()

    def test_counts_sizes_and_digests(self):
        for name, meta in self.original["files"].items():
            for field, value in [("records", 0), ("bytes", 0), ("sha256", "0" * 64)]:
                with (
                    self.subTest(name=name, field=field),
                    patch.dict(meta, {field: value}),
                ):
                    self.manifest.write_bytes(json.dumps(self.original).encode())
                    self.reject()

    def test_rehashed_invalid_observations(self):
        name = "observations.jsonl"
        first, retry = (self.bundle / name).read_bytes().splitlines(keepends=True)
        for data in [
            retry,
            first + first + retry,
            first.replace(b'"sequence":1', b'"sequence":2') + retry,
            first.replace(b'"schema_version":"1.0"', b'"schema_version":"8.0"') + retry,
            first.replace(b'"synthetic":true', b'"synthetic":false') + retry,
            b"x" * 65537 + b"\n",
            first + retry[:-1],
        ]:
            self.rewrite(name, data)
            self.reject()

    def test_rehashed_invalid_events(self):
        name = "events.jsonl"
        event = json.loads((self.bundle / name).read_bytes())
        for changes in [
            {"event_id": True},
            {"occurred_utc": "yesterday"},
            {"session_id": str(self.sample.session.device_id)},
            {"details": []},
        ]:
            self.rewrite(name, json.dumps({**event, **changes}).encode() + b"\n")
            self.reject()

    def test_rehashed_invalid_suppression_links_are_not_published(self):
        name = "events.jsonl"
        event = json.loads((self.bundle / name).read_bytes())
        event["kind"] = "suppression"
        details = {
            "reason": "rate_limit",
            "probe_id": "demo",
            "target_id": "fixture",
            "family": 6,
            "scheduled_ms": 0,
            "count": 1,
            "sequence": None,
            "retry_of_sequence": 1,
        }
        for index, changes in enumerate(
            [
                {"retry_of_sequence": 2},  # Gap below the cutoff.
                {"retry_of_sequence": 99},
                {"retry_of_sequence": True},
                {"retry_of_sequence": 2**63},
                {"sequence": 1, "retry_of_sequence": None},
                {"sequence": 3},
                {"probe_id": "tcp"},
                {"target_id": "other"},
                {"family": 4},
                {"count": 0},
                {"count": True},
            ]
        ):
            with self.subTest(changes=changes):
                event["details"] = {**details, **changes}
                self.rewrite(name, json.dumps(event).encode() + b"\n")
                destination = self.root / f"invalid-{index}"
                with self.assertRaises(ValueError):
                    import_session(self.bundle, destination)
                self.assertFalse(destination.exists())
        self.assertEqual(set(self.root.iterdir()), {self.source, self.bundle})

    def test_missing_extra_and_linked_files(self):
        extra = self.bundle / "recordings.sqlite3"
        extra.touch()
        self.reject()
        extra.unlink()
        with patch.object(Path, "is_symlink", lambda path: path == self.manifest):
            self.reject()
        self.manifest.unlink()
        self.reject()

    def test_space_and_total_bound(self):
        with (
            patch(
                "shutil.disk_usage", return_value=SimpleNamespace(total=1024**3, free=1)
            ),
            self.assertRaises(OSError),
        ):
            import_session(self.bundle, self.out)
        with patch("comon.storage.importer.MAX_EXPORT_BYTES", 100):
            self.reject()

    def test_destination_cannot_change_source_bundle(self):
        with self.assertRaises(ValueError):
            import_session(self.bundle, self.bundle / "offline")
        self.assertFalse((self.bundle / "offline").exists())
