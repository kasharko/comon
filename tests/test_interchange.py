import json
import unittest
from dataclasses import replace
from ipaddress import ip_address
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from comon.interchange import MAX_RECORD_BYTES, decode_observation, encode_observation
from comon.observations import Arm, Connection, Outcome, Session, Stage
from comon.probes import REGISTRY
from comon.timing import FakeClock, Quality, Timing

DEMO = REGISTRY["demo"]


class InterchangeTests(unittest.TestCase):
    def setUp(self) -> None:
        with patch(
            "comon.observations.uuid4",
            return_value=UUID("00000000-0000-4000-8000-000000000002"),
        ):
            self.session = Session(
                UUID("00000000-0000-4000-8000-000000000001"),
                {},
                synthetic=True,
                preset_version="1",
            )
        clock = FakeClock()
        scheduled = clock.read()
        clock.suspend(60000)
        start = clock.read()
        clock.advance(15)
        clock.jump(-2000)
        self.timing = Timing.capture(scheduled, start, clock.read())
        self.connection = Connection(
            "fixture", Arm.REUSE, ip_address("2001:db8::1"), 6, "test-ü", "A", False, 0
        )
        self.failed = self.session.observe(
            DEMO,
            Outcome.TLS_ERROR,
            Stage.CONNECTED,
            {"demo.connect": 0},
            timing=self.timing,
            connection=self.connection,
        )

    def test_portable_v1_fixture(self) -> None:
        path = Path(__file__).parent / "fixtures" / "observation-v1.json"
        text = path.read_text(encoding="utf-8")
        expected = replace(
            self.failed,
            session=replace(
                self.failed.session, os_version="fixture", app_version="0.1.0"
            ),
        )
        self.assertEqual(decode_observation(text), expected)
        self.assertEqual(json.loads(encode_observation(expected)), json.loads(text))

    def test_partial_tls_and_successful_retry_round_trip(self) -> None:
        retry = self.session.observe(
            DEMO,
            Outcome.SUCCESS,
            Stage.COMPLETE,
            {"demo.connect": 2.5, "demo.total": 15},
            timing=self.timing,
            connection=replace(self.connection, connection_id="B"),
            retry_of=self.failed,
        )
        for record in (self.failed, retry):
            encoded = encode_observation(record)
            self.assertEqual(decode_observation(encoded), record)
            self.assertEqual(encode_observation(decode_observation(encoded)), encoded)
            self.assertNotIn("\n", encoded)
        data = json.loads(encode_observation(self.failed))
        self.assertEqual(data["session"]["schema_version"], "1.0")
        self.assertEqual(data["timing"]["flags"], sorted(q.value for q in Quality))
        self.assertEqual(data["timing"]["duration_ms"], 15)
        self.assertTrue(data["timing"]["start_utc"].endswith("Z"))
        self.assertEqual(data["connection"]["selected_ip"], "2001:db8::1")
        self.assertEqual(
            data["metrics"],
            [
                {"id": "demo.connect", "unit": "ms", "value": 0},
                {"id": "demo.total", "unit": "ms", "value": None},
            ],
        )

    def test_skip_preserves_absence(self) -> None:
        skip = self.session.observe(
            DEMO,
            Outcome.SKIPPED,
            Stage.NONE,
            {},
            timing=Timing.capture(FakeClock().read()),
            connection=Connection("fixture", Arm.CONTROL),
        )
        self.assertEqual(decode_observation(encode_observation(skip)), skip)

    def test_version_dispatch_precedes_payload_validation(self) -> None:
        with self.assertRaisesRegex(ValueError, "2.0.*[Uu]pgrade"):
            decode_observation('{"session":{"schema_version":"2.0"},"future":true}')

    def test_reject_invalid_fields(self) -> None:
        encoded = encode_observation(self.failed)
        for path, value in [
            ("sequence", True),
            ("attempt", "1"),
            ("attempt", 0),
            ("retry_of_sequence", 1),
            ("session.config_hash", "abc"),
            ("session.synthetic", 1),
            ("session.device_id", str(UUID(int=0))),
            ("connection.family", 4),
            ("connection.family", 6.0),
            ("timing.flags", ["sync_unknown", "sync_unknown"]),
            ("timing.start_utc", "2020-01-01T10:00:00.1234567Z"),
            ("session.schema_version", "1.1"),
            ("connection.reused", 1),
            ("connection.unknown", "secret"),
            ("timing.duration_ms", -1),
            ("timing.start_utc", "2020-01-01T10:00:00"),
            ("metrics.0.unit", "s"),
            ("metrics.1.value", False),
            ("metrics.1.value", 1001),
            ("metrics.1.id", "demo.connect"),
            ("metrics", []),
            ("outcome", "skipped"),
            ("last_stage", "bogus"),
        ]:
            with self.subTest(path=path):
                data = json.loads(encoded)
                parts = path.split(".")
                obj = data
                for key in parts[:-1]:
                    obj = obj[int(key) if key.isdigit() else key]
                obj[parts[-1]] = value
                with self.assertRaises(ValueError):
                    decode_observation(json.dumps(data))

    def test_malformed_oversized_and_duplicate_input(self) -> None:
        valid = encode_observation(self.failed)
        for text in (
            "{",
            "null",
            "[]",
            "{}",
            "[" * 2000 + "]" * 2000,
            " " * MAX_RECORD_BYTES + valid,
            valid.replace('"sequence":1', '"sequence":2,"sequence":1'),
            valid.replace('"value":0', '"value":NaN'),
        ):
            with self.assertRaises(ValueError):
                decode_observation(text)

    def test_invalid_export_rejected(self) -> None:
        with self.assertRaises(ValueError):
            encode_observation(replace(self.failed, sequence=0))
