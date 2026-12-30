"""Passive OS readings for one explicitly selected network interface."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass

import psutil  # type: ignore[import-untyped]

from .interface_counters import CounterSnapshot
from .timing import Reading


@dataclass(frozen=True)
class InterfaceReading:
    """Status at the first lookup and counters if available at the second."""

    is_up: bool | None
    snapshot: CounterSnapshot | None


def _read_interface(
    interface: str, read_clock: Callable[[], Reading]
) -> InterfaceReading:
    try:
        status = psutil.net_if_stats().get(interface)
    except (OSError, psutil.Error):
        return InterfaceReading(None, None)
    if status is None:
        return InterfaceReading(None, None)
    if not status.isup:
        return InterfaceReading(False, None)

    try:
        # Keep decreases visible so the delta calculator can detect resets.
        totals = psutil.net_io_counters(pernic=True, nowrap=False).get(interface)
    except (OSError, psutil.Error):
        return InterfaceReading(True, None)
    if totals is None:
        return InterfaceReading(True, None)

    return InterfaceReading(
        True,
        CounterSnapshot(
            interface=interface,
            reading=read_clock(),
            received_bytes=totals.bytes_recv,
            sent_bytes=totals.bytes_sent,
            received_errors=totals.errin,
            sent_errors=totals.errout,
        ),
    )


async def read_interface(
    interface: str, read_clock: Callable[[], Reading]
) -> InterfaceReading:
    """Read both OS tables and timestamp the counters on a worker thread."""
    return await asyncio.to_thread(_read_interface, interface, read_clock)
