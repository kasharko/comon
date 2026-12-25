"""Derive portable attempt timings from local clock readings."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from itertools import pairwise

CLOCK_JUMP_TOLERANCE = timedelta(milliseconds=250)


class Quality(StrEnum):
    CLOCK_JUMP = "clock_jump"
    SUSPEND = "suspend_resume"
    SYNC_UNKNOWN = "sync_unknown"


@dataclass(frozen=True)
class Reading:
    """Process-local sample. suspended_ms counts sleep excluded by this clock."""

    utc: datetime
    monotonic_ms: int
    suspended_ms: int = 0
    sync_known: bool = False

    def __post_init__(self) -> None:
        if self.utc.utcoffset() != timedelta(0):
            raise ValueError("Clock readings must use UTC")

    def idle_since(self, previous_finish: "Reading | None") -> int | None:
        """Caller supplies the last finish for this target and family."""
        if previous_finish is None or self.suspended_ms != previous_finish.suspended_ms:
            return None
        elapsed = self.monotonic_ms - previous_finish.monotonic_ms
        return elapsed if elapsed >= 0 else None


@dataclass(frozen=True)
class Timing:
    scheduled_utc: datetime
    start_utc: datetime | None
    finish_utc: datetime | None
    duration_ms: int | None
    lateness_ms: int | None
    flags: frozenset[Quality]

    def __post_init__(self) -> None:
        for instant in (self.scheduled_utc, self.start_utc, self.finish_utc):
            if instant is not None and instant.utcoffset() != timedelta(0):
                raise ValueError("Attempt timestamps must use UTC")
        if self.start_utc is None and any(
            value is not None
            for value in (self.finish_utc, self.duration_ms, self.lateness_ms)
        ):
            raise ValueError("Unstarted work cannot have execution timings")
        if self.duration_ms is not None and self.finish_utc is None:
            raise ValueError("Duration requires a finish")
        for interval in (self.duration_ms, self.lateness_ms):
            if interval is not None and (type(interval) is not int or interval < 0):
                raise ValueError("Expected nonnegative integer milliseconds")

    @classmethod
    def capture(
        cls,
        scheduled: Reading,
        start: Reading | None = None,
        finish: Reading | None = None,
    ) -> "Timing":
        """Compare each interval independently so opposite jumps cannot cancel."""
        if finish and not start:
            raise ValueError("Finish requires a start")
        readings = [r for r in (scheduled, start, finish) if r is not None]
        flags: set[Quality] = set()
        if any(not r.sync_known for r in readings):
            flags.add(Quality.SYNC_UNKNOWN)
        for before, after in pairwise(readings):
            elapsed = after.monotonic_ms - before.monotonic_ms
            sleep = after.suspended_ms - before.suspended_ms
            if elapsed < 0 or sleep < 0:
                raise ValueError("Clock counters cannot go backwards")
            if sleep:
                flags.add(Quality.SUSPEND)
            drift = after.utc - before.utc - timedelta(milliseconds=elapsed + sleep)
            if abs(drift) > CLOCK_JUMP_TOLERANCE:
                flags.add(Quality.CLOCK_JUMP)
        return cls(
            scheduled.utc,
            start.utc if start else None,
            finish.utc if finish else None,
            finish.monotonic_ms - start.monotonic_ms if start and finish else None,
            start.monotonic_ms - scheduled.monotonic_ms if start else None,
            frozenset(flags),
        )


@dataclass
class FakeClock:
    """Simulate a monotonic clock that pauses during suspend."""

    now_ms: int = 0
    sync_known: bool = False
    _offset_ms: int = 0
    _suspended_ms: int = 0

    def read(self) -> Reading:
        utc = datetime(2000, 1, 1, tzinfo=UTC) + timedelta(
            milliseconds=self.now_ms + self._offset_ms + self._suspended_ms
        )
        return Reading(utc, self.now_ms, self._suspended_ms, self.sync_known)

    def advance(self, milliseconds: int) -> None:
        if milliseconds < 0:
            raise ValueError("Cannot reverse monotonic time")
        self.now_ms += milliseconds

    def jump(self, milliseconds: int) -> None:
        self._offset_ms += milliseconds

    def suspend(self, milliseconds: int) -> None:
        if milliseconds <= 0:
            raise ValueError("Expected positive sleep duration")
        self._suspended_ms += milliseconds
