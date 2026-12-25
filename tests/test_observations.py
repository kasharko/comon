import unittest
from dataclasses import FrozenInstanceError, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

from comon.observations import (
    Arm,
    Connection,
    Outcome,
    Session,
    Stage,
    configuration_hash,
    installation_id,
)
from comon.probes import REGISTRY, FakeClock
from comon.timing import Timing

DEVICE = UUID("00000000-0000-4000-8000-000000000001")
FIRST = UUID("00000000-0000-4000-8000-000000000002")
SECOND = UUID("00000000-0000-4000-8000-000000000003")
DEMO = REGISTRY["demo"]
NOW = FakeClock().read()
TIMING = Timing.capture(NOW, NOW, NOW)
SKIPPED = Timing.capture(NOW)
CONNECTION = Connection("demo", Arm.CONTROL)


class IdentityTests(unittest.TestCase):
    def test_device_is_stable_per_directory(self) -> None:
        with (
            TemporaryDirectory() as tmp,
            patch("comon.observations.uuid4", side_effect=[DEVICE, FIRST]),
        ):
            root = Path(tmp)
            self.assertEqual(installation_id(root / "a"), DEVICE)
            self.assertEqual(installation_id(root / "a"), DEVICE)
            self.assertEqual(installation_id(root / "b"), FIRST)

    def test_corrupt_identity_is_preserved(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "device-id"
            for bad in ("", "broken", str(UUID(int=0)), str(DEVICE) + "trailing"):
                path.write_text(bad, encoding="ascii")
                with self.assertRaises(ValueError):
                    installation_id(path.parent)
                self.assertEqual(path.read_text(encoding="ascii"), bad)

    def test_hash_is_stable_and_sensitive_to_list_order(self) -> None:
        self.assertEqual(
            configuration_hash({}),
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
        )
        digest = configuration_hash({"probe": {"x": 1, "y": [2, 3]}})
        self.assertEqual(digest, configuration_hash({"probe": {"y": [2, 3], "x": 1}}))
        self.assertNotEqual(
            digest, configuration_hash({"probe": {"x": 1, "y": [3, 2]}})
        )
        for bad in (float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                configuration_hash({"nested": [bad]})
        with self.assertRaises(TypeError):
            configuration_hash({"nested": [{1: "ambiguous"}]})


class ObservationTests(unittest.TestCase):
    def test_sessions_and_sequence_scope(self) -> None:
        config = {"probe": "demo"}
        with patch("comon.observations.uuid4", side_effect=[FIRST, SECOND]):
            a = Session(DEVICE, config, synthetic=True)
            b = Session(DEVICE, config, synthetic=True)
        config.clear()
        failed = a.observe(
            DEMO,
            Outcome.TIMEOUT,
            Stage.CONNECTED,
            {"demo.connect": 0},
            timing=TIMING,
            connection=CONNECTION,
        )
        success = a.observe(
            DEMO,
            Outcome.SUCCESS,
            Stage.COMPLETE,
            {"demo.connect": 1, "demo.total": 2},
            timing=TIMING,
            connection=CONNECTION,
        )
        other = b.observe(
            DEMO, Outcome.SKIPPED, Stage.NONE, {}, timing=SKIPPED, connection=CONNECTION
        )
        self.assertEqual([failed.sequence, success.sequence, other.sequence], [1, 2, 1])
        self.assertEqual(failed.session.session_id, FIRST)
        self.assertEqual(success.session, failed.session)
        self.assertEqual(other.session.session_id, SECOND)
        self.assertEqual(other.session.device_id, DEVICE)
        self.assertEqual(
            failed.session.config_hash, configuration_hash({"probe": "demo"})
        )
        self.assertEqual(failed.session.schema_version, "1.0")
        self.assertEqual(failed.session.app_version, "0.1.0")
        self.assertTrue(failed.session.synthetic)
        self.assertEqual(failed.outcome, Outcome.TIMEOUT)
        self.assertEqual(failed.last_stage, Stage.CONNECTED)
        self.assertEqual(failed.values, {"demo.connect": 0, "demo.total": None})
        self.assertEqual(other.values, {"demo.connect": None, "demo.total": None})
        self.assertEqual([m.unit for m in failed.metrics], ["ms", "ms"])
        with self.assertRaises(FrozenInstanceError):
            failed.sequence = 4

    def test_reject_invalid_measurements_before_numbering(self) -> None:
        session = Session(DEVICE, {}, synthetic=True)
        for values in (
            {"unknown": 1},
            {"demo.connect": True},
            {"demo.total": -1},
            {"demo.total": 1001},
            {"demo.total": float("nan")},
        ):
            with self.assertRaises(ValueError):
                session.observe(
                    DEMO,
                    Outcome.TIMEOUT,
                    Stage.NONE,
                    values,
                    timing=TIMING,
                    connection=CONNECTION,
                )
        duplicate = replace(DEMO, metrics=DEMO.metrics * 2)
        with self.assertRaises(ValueError):
            session.observe(
                duplicate,
                Outcome.TIMEOUT,
                Stage.NONE,
                {},
                timing=TIMING,
                connection=CONNECTION,
            )
        sample = session.observe(
            DEMO,
            Outcome.CANCELLED,
            Stage.NONE,
            {"demo.total": None},
            timing=TIMING,
            connection=CONNECTION,
        )
        self.assertEqual(sample.sequence, 1)

    def test_outcome_ids(self) -> None:
        self.assertEqual(
            {o.value for o in Outcome},
            {
                "success",
                "timeout",
                "refusal",
                "resolution_error",
                "tls_error",
                "protocol_error",
                "unsupported",
                "skipped",
                "cancelled",
                "internal_error",
            },
        )

    def test_require_known_outcome_and_stage(self) -> None:
        session = Session(DEVICE, {}, synthetic=True)
        with self.assertRaises(TypeError):
            session.observe(
                DEMO, "offline", Stage.NONE, {}, timing=TIMING, connection=CONNECTION
            )
        with self.assertRaises(TypeError):
            session.observe(
                DEMO,
                Outcome.SKIPPED,
                "unknown",
                {},
                timing=SKIPPED,
                connection=CONNECTION,
            )

    def test_snapshot_is_independent_of_input_and_result_mappings(self) -> None:
        session = Session(DEVICE, {}, synthetic=True)
        values = {"demo.total": 30, "demo.connect": 10}
        observation = session.observe(
            DEMO,
            Outcome.SUCCESS,
            Stage.COMPLETE,
            values,
            timing=TIMING,
            connection=CONNECTION,
        )
        values.clear()
        observation.values.clear()
        self.assertEqual(
            [(m.id, m.value) for m in observation.metrics],
            [("demo.connect", 10), ("demo.total", 30)],
        )
