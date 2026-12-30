import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from comon.interface_counters import CounterDelta, CounterSnapshot, InterfaceCounters
from comon.interface_reader import InterfaceReading, read_interface
from comon.timing import FakeClock


class InterfaceReaderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.lan = SimpleNamespace(bytes_recv=100, bytes_sent=200, errin=3, errout=4)
        self.stats = self.enterContext(patch("psutil.net_if_stats"))
        self.io = self.enterContext(patch("psutil.net_io_counters"))
        self.stats.return_value = {"lan": SimpleNamespace(isup=True)}
        self.io.return_value = {"vpn": self.lan, "lan": self.lan}

    async def read(self) -> InterfaceReading:
        return await read_interface("lan", self.clock.read)

    async def test_raw_selected_counters_and_status_off_loop(self) -> None:
        loop_thread = threading.get_ident()

        def stats():
            self.assertNotEqual(threading.get_ident(), loop_thread)
            return self.stats.return_value

        def totals(**kwargs):
            self.assertNotEqual(threading.get_ident(), loop_thread)
            self.clock.advance(15)
            return {"vpn": None, "lan": self.lan}

        self.stats.side_effect = stats
        self.io.side_effect = totals
        result = await self.read()
        self.io.assert_called_once_with(pernic=True, nowrap=False)
        self.assertEqual(
            result,
            InterfaceReading(
                True, CounterSnapshot("lan", self.clock.read(), 100, 200, 3, 4)
            ),
        )

    async def test_down_and_unknown_status_are_distinct(self) -> None:
        self.stats.return_value["lan"].isup = False
        self.assertEqual(await self.read(), InterfaceReading(False, None))
        self.stats.return_value = {"vpn": SimpleNamespace(isup=True)}
        self.assertEqual(await self.read(), InterfaceReading(None, None))
        self.io.assert_not_called()

    async def test_disappearance_breaks_continuity_without_switching_interface(
        self,
    ) -> None:
        first = await self.read()
        self.clock.advance(100)
        del self.io.return_value["lan"]
        missing = await self.read()
        self.assertEqual(missing, InterfaceReading(True, None))
        self.clock.advance(100)
        self.io.return_value["lan"] = self.lan
        restored = await self.read()
        snapshots = iter([first.snapshot, missing.snapshot, restored.snapshot])
        counters = InterfaceCounters(snapshots.__next__)
        for _ in range(3):
            self.assertEqual(counters.sample(), CounterDelta())

    async def test_os_failures_preserve_only_observed_status(self) -> None:
        self.stats.side_effect = PermissionError()
        self.assertEqual(await self.read(), InterfaceReading(None, None))
        self.stats.side_effect = None
        self.io.side_effect = OSError()
        self.assertEqual(await self.read(), InterfaceReading(True, None))

    async def test_decrease_reaches_delta_calculator_unchanged(self) -> None:
        first = await self.read()
        self.clock.advance(100)
        self.lan.bytes_recv = 1
        second = await self.read()
        self.assertEqual(
            second.snapshot, CounterSnapshot("lan", self.clock.read(), 1, 200, 3, 4)
        )
        counters = InterfaceCounters(iter([first.snapshot, second.snapshot]).__next__)
        counters.sample()
        self.assertEqual(counters.sample(), CounterDelta())
