import hashlib
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

from comon.configuration import ChartPreferences, parse_configuration
from comon.interchange import decode_observation, encode_observation
from comon.observations import Arm, Connection, Outcome, Session, Stage
from comon.probes import REGISTRY
from comon.storage import open_store
from comon.storage.export import export_session
from comon.storage.importer import import_session
from comon.timing import FakeClock, Timing


def config(**changes):
    return parse_configuration(
        json.dumps({"schema_version": "1.0", "probes": [{"id": "demo"}], **changes})
    )


def tcp(host="Example.COM.", families=(6, 4), **settings):
    return config(
        targets=[{"id": "web", "host": host, "families": families}],
        probes=[{"id": "tcp", "targets": ["web"], **settings}],
    )


class ConfigurationTests(unittest.TestCase):
    def test_effective_defaults_and_hash(self):
        default = config()
        explicit = config(
            duration_s=3600,
            probes=[
                {
                    "id": "demo",
                    "enabled": True,
                    "retain": ["demo.total", "demo.connect"],
                    "interval_s": 5,
                    "timeout_ms": 1000,
                    "max_attempts": 1,
                }
            ],
        )
        self.assertEqual(default.snapshot(), explicit.snapshot())
        self.assertEqual(default.config_hash, explicit.config_hash)
        self.assertNotEqual(default.config_hash, config(duration_s=86400).config_hash)
        snap = default.snapshot()
        snap.clear()
        self.assertEqual(default.config_hash, explicit.config_hash)
        self.assertEqual(default, parse_configuration(json.dumps(default.snapshot())))
        with self.assertRaises(ValueError):
            default.probes[0].interval_s = 10

    def test_charts_are_independent(self):
        recording = config()
        initial = recording.config_hash
        charts = ChartPreferences(visible=("demo.total",))
        self.assertEqual(charts.visible, ("demo.total",))
        self.assertEqual(recording.config_hash, initial)
        self.assertNotIn("visible", recording.snapshot())
        with self.assertRaises(ValueError):
            ChartPreferences(visible=("bogus",))
        with self.assertRaises(ValueError):
            config(visible=["demo.total"])
        self.assertEqual(
            config(probes=[{"id": "demo", "enabled": False}]).snapshot(),
            config(probes=[]).snapshot(),
        )

    def test_invalid_document(self):
        for text in [
            "{",
            "{}",
            "[]",
            '{"schema_version":"2.0","probes":[]}',
            '{"schema_version":"1.0","probes":[],"probes":[]}',
            '{"schema_version":"1.0","probes":[{"id":"demo","id":"demo"}]}',
            " " * 65537,
        ]:
            with self.subTest(text=text[:50]), self.assertRaises(ValueError):
                parse_configuration(text)
        for value in [False, 0, -1, 1.0, "1", float("inf"), float("nan"), 10**12]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                config(duration_s=value)

    def test_invalid_settings(self):
        for changes in [
            {"id": "bogus"},
            {"enabled": 1},
            {"interval_s": 0},
            {"timeout_ms": 0},
            {"timeout_ms": 1001},
            {"max_attempts": 0},
            {"max_attempts": 999},
            {"retain": ["bogus"]},
            {"retain": ["demo.total"] * 2},
            {"targets": ["missing"]},
            {"foo": True},
            {"retain": None},
        ]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                config(probes=[{"id": "demo", **changes}])
        with self.assertRaises(ValueError):
            config(probes=[{"id": "demo"}] * 2)

    def test_target_normalization_without_dns(self):
        with patch("socket.getaddrinfo", side_effect=AssertionError):
            self.assertEqual(
                tcp().config_hash,
                tcp("example.com", [4, 6], interval_s=20, timeout_ms=5000).config_hash,
            )
            self.assertEqual(tcp().targets[0].host, "example.com")
            self.assertEqual(tcp("2606:4700:4700::1111", [6]).targets[0].families, (6,))
        for kwargs in [
            {"families": []},
            {"families": [4, 4]},
            {"families": [4.0]},
            {"families": [5]},
            {"interval_s": 4},
            {"timeout_ms": 5001},
            {"port": 22},
            {"targets": ["missing"]},
            {"targets": ["web", "web"]},
            {"host": "1.1.1.1", "families": [6]},
        ]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                tcp(**kwargs)

    def test_reject_unsafe_targets(self):
        for host in [
            "localhost",
            "a.local",
            "127.0.0.1",
            "::1",
            "10.0.0.1",
            "169.254.169.254",
            "::ffff:127.0.0.1",
            "fe80::1%eth0",
            "224.0.0.1",
            "192.0.2.1",
            "127.1",
            "0x7f000001",
            "https://example.com",
            "a@b.com",
            "a.com:80",
            "foo..org",
            "example.com/path",
        ]:
            with self.subTest(host=host), self.assertRaises(ValueError):
                tcp(host, [4] if ":" not in host else [6])

    def test_duplicate_and_excess_targets(self):
        for targets in [
            [{"id": "a", "host": "a.com"}, {"id": "a", "host": "b.com"}],
            [{"id": "a", "host": "a.com"}, {"id": "b", "host": "A.COM."}],
            [{"id": f"a{i}", "host": f"a{i}.com"} for i in range(9)],
        ]:
            with self.assertRaises(ValueError):
                config(
                    targets=targets,
                    probes=[{"id": "tcp", "targets": [t["id"] for t in targets]}],
                )

    def test_retention_round_trip(self):
        for retain in [[], ["demo.total"]]:
            recording = config(probes=[{"id": "demo", "retain": retain}])
            session = Session(
                UUID("00000000-0000-4000-8000-000000000001"), recording, synthetic=True
            )
            self.assertEqual(session.metadata.config_hash, recording.config_hash)
            sample = session.observe(
                REGISTRY["demo"],
                Outcome.SKIPPED,
                Stage.NONE,
                {},
                timing=Timing.capture(FakeClock().read()),
                connection=Connection("demo", Arm.CONTROL),
            )
            self.assertEqual(sample.values, {name: None for name in retain})
            self.assertEqual(sample.session.schema_version, "1.1")
            with TemporaryDirectory() as temp:
                root = Path(temp)
                with open_store(root / "src") as store:
                    store.create_session(session.metadata, recording.snapshot())
                    store.save(sample)
                export_session(
                    root / "src", session.metadata.session_id, root / "bundle"
                )
                key = import_session(root / "bundle", root / "copy")
                with open_store(root / "copy") as store:
                    self.assertEqual(list(store.observations(key)), [sample])

    def test_excluded_value_is_never_serialized(self):
        recording = config(probes=[{"id": "demo", "retain": ["demo.total"]}])
        session = Session(
            UUID("00000000-0000-4000-8000-000000000001"), recording, synthetic=True
        )
        now = FakeClock().read()
        sample = session.observe(
            REGISTRY["demo"],
            Outcome.SUCCESS,
            Stage.COMPLETE,
            {"demo.total": 0, "demo.connect": 321},
            timing=Timing.capture(now, now, now),
            connection=Connection("demo", Arm.CONTROL),
        )
        self.assertEqual(sample.values, {"demo.total": 0})
        data = json.loads(encode_observation(sample))
        self.assertEqual(
            data["metrics"], [{"id": "demo.total", "unit": "ms", "value": 0}]
        )
        data["metrics"] *= 2
        with self.assertRaises(ValueError):
            decode_observation(json.dumps(data))

    def test_snapshot_cannot_bypass_retention(self):
        recording = config(probes=[{"id": "demo", "retain": []}])
        device = UUID("00000000-0000-4000-8000-000000000001")
        session = Session(device, recording.snapshot(), synthetic=True)
        self.assertEqual(session.metadata.schema_version, "1.1")
        with self.assertRaises(ValueError):
            Session(device, config(probes=[]), synthetic=True).observe(
                REGISTRY["demo"],
                Outcome.SKIPPED,
                Stage.NONE,
                {},
                timing=Timing.capture(FakeClock().read()),
                connection=Connection("demo", Arm.CONTROL),
            )

    def test_budget_bounds(self):
        for changes in [
            {"daily_traffic_bytes": 0},
            {"daily_traffic_bytes": True},
            {"recording_limit_bytes": 1024**3 + 1},
            {"recording_limit_bytes": -1},
        ]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                config(**changes)

    def test_different_order_same_hash(self):
        targets = [{"id": "a", "host": "a.com"}, {"id": "b", "host": "b.com"}]
        probes = [{"id": "demo"}, {"id": "tcp", "targets": ["b", "a"]}]
        a = config(targets=targets, probes=probes)
        b = config(
            targets=targets[::-1],
            probes=[{"id": "tcp", "targets": ["a", "b"]}, {"id": "demo"}],
        )
        self.assertEqual(a.config_hash, b.config_hash)

    def test_import_rejects_changing_retention_between_attempts(self):
        recording = config(probes=[{"id": "demo", "retain": ["demo.total"]}])
        session = Session(
            UUID("00000000-0000-4000-8000-000000000001"), recording, synthetic=True
        )
        with TemporaryDirectory() as temp:
            root = Path(temp)
            with open_store(root / "src") as store:
                store.create_session(session.metadata, recording.snapshot())
                for _ in range(2):
                    store.save(
                        session.observe(
                            REGISTRY["demo"],
                            Outcome.SKIPPED,
                            Stage.NONE,
                            {},
                            timing=Timing.capture(FakeClock().read()),
                            connection=Connection("demo", Arm.CONTROL),
                        )
                    )
            bundle = root / "bundle"
            export_session(root / "src", session.metadata.session_id, bundle)
            path = bundle / "observations.jsonl"
            first, second = path.read_bytes().splitlines()
            data = json.loads(second)
            data["metrics"] = []
            raw = first + b"\n" + json.dumps(data).encode() + b"\n"
            path.write_bytes(raw)
            manifest = bundle / "manifest.json"
            info = json.loads(manifest.read_bytes())
            info["files"][path.name].update(
                bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()
            )
            manifest.write_bytes(json.dumps(info).encode())
            with self.assertRaisesRegex(ValueError, "retention"):
                import_session(bundle, root / "copy")
