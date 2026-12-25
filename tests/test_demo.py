import unittest
from unittest.mock import AsyncMock, patch

from comon.probes import REGISTRY, FakeClock, SyntheticProbe
from comon.service import run_demo


class DemoTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_operation(self) -> None:
        clock = FakeClock(now_ms=500)
        probe = SyntheticProbe(clock)
        self.assertTrue(probe.available())
        result = await run_demo(probe)
        self.assertTrue(result.synthetic)
        self.assertEqual(result.sequence, 1)
        self.assertEqual(result.outcome.value, "success")
        self.assertEqual(result.last_stage.value, "complete")
        self.assertEqual(result.timing.duration_ms, 30)
        self.assertEqual(result.timing.lateness_ms, 0)
        self.assertEqual(result.connection.target_id, "demo")
        self.assertEqual(result.attempt, 1)
        self.assertEqual(result.session.preset_version, "1")
        self.assertEqual(clock.now_ms, 530)
        self.assertEqual(result.values, {"demo.connect": 10, "demo.total": 30})
        self.assertFalse(probe.available())
        spec = REGISTRY[result.probe_id]
        self.assertEqual(probe.describe(), spec)
        self.assertEqual(spec.prerequisites, ())
        self.assertGreaterEqual(spec.default_interval_s, spec.minimum_interval_s)
        self.assertGreater(spec.minimum_interval_s, 0)
        self.assertGreater(spec.timeout_ms, result.values["demo.total"])
        self.assertEqual(spec.network_bytes, 0)
        self.assertEqual(spec.storage_bytes, 0)
        self.assertEqual(spec.retention, "memory")
        self.assertEqual(set(result.values), {metric.id for metric in spec.metrics})
        for metric in spec.metrics:
            self.assertEqual(metric.unit, "ms")
            self.assertLessEqual(metric.minimum, result.values[metric.id])
            self.assertGreaterEqual(metric.maximum, result.values[metric.id])

    async def test_unavailable(self) -> None:
        probe = SyntheticProbe(FakeClock())
        await probe.close()
        with self.assertRaises(RuntimeError):
            await run_demo(probe)

    async def test_cleanup_on_error(self) -> None:
        probe = SyntheticProbe(FakeClock())
        with (
            patch.object(probe, "measure", AsyncMock(side_effect=ValueError)),
            self.assertRaises(ValueError),
        ):
            await run_demo(probe)
        self.assertFalse(probe.available())
