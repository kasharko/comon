"""Measure changes in cumulative counters for one selected interface."""

from collections.abc import Callable
from dataclasses import dataclass

from .timing import Reading


@dataclass(frozen=True)
class CounterSnapshot:
    """Raw totals at one instant. An unavailable counter is None."""

    interface: str
    reading: Reading
    received_bytes: int | None
    sent_bytes: int | None
    received_errors: int | None
    sent_errors: int | None


@dataclass(frozen=True)
class CounterDelta:
    """Changes over one continuous interval, or all None without a baseline."""

    elapsed_ms: int | None = None
    received_bytes: int | None = None
    sent_bytes: int | None = None
    received_errors: int | None = None
    sent_errors: int | None = None


def _change(before: int | None, after: int | None) -> int | None:
    return None if before is None or after is None else after - before


class InterfaceCounters:
    """Keep only the previous snapshot. The source returns None for a missed read."""

    def __init__(self, source: Callable[[], CounterSnapshot | None]) -> None:
        self._source = source
        self._previous: CounterSnapshot | None = None

    def sample(self) -> CounterDelta:
        previous = self._previous
        self._previous = None  # A source exception also breaks continuity.
        current = self._source()
        self._previous = current
        if (
            previous is None
            or current is None
            or previous.interface != current.interface
        ):
            return CounterDelta()

        elapsed = current.reading.idle_since(previous.reading)
        if elapsed is None or elapsed == 0:
            return CounterDelta()

        changes = (
            _change(previous.received_bytes, current.received_bytes),
            _change(previous.sent_bytes, current.sent_bytes),
            _change(previous.received_errors, current.received_errors),
            _change(previous.sent_errors, current.sent_errors),
        )
        # A rollover cannot be distinguished reliably from an interface reset.
        if any(value is not None and value < 0 for value in changes):
            return CounterDelta()
        return CounterDelta(elapsed, *changes)
