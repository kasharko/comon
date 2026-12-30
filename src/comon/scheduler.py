"""Single-owner, clock-driven admission decisions. No I/O or background tasks."""

from collections import deque
from collections.abc import Callable, Collection
from dataclasses import dataclass
from ipaddress import IPv6Address, ip_address

from .budgets import INITIAL_DATABASE_BYTES, DiskSpace, attempt_cost, estimate_resources
from .configuration import RecordingConfig
from .planner import PlannedOperation
from .timing import Reading

_DAY_MS = 86_400_000
_LATE_MS = 250


@dataclass(frozen=True)
class Dispatch:
    id: int
    operation: PlannedOperation
    scheduled_ms: int
    start_ms: int
    deadline_ms: int
    attempt: int
    address: str | None
    anchor: Reading


@dataclass(frozen=True)
class Skipped:
    operation: PlannedOperation
    scheduled_ms: int
    reason: str
    anchor: Reading
    count: int = 1


@dataclass(frozen=True)
class Decision:
    starts: tuple[Dispatch, ...]
    cancel: tuple[int, ...]
    skipped: tuple[Skipped, ...]
    delay_ms: int | None


@dataclass
class _Slot:
    op: PlannedOperation
    due: int
    anchor: Reading
    last_id: int = 0
    starts: int = 0
    pending: int | None = None
    queued_ms: int = 0
    attempt: int = 1
    blocked: str = "dependency"
    completed: int | None = None
    failure: str | None = None
    addresses: tuple[str, ...] = ()

    def skip(self, reason: str) -> Skipped:
        assert self.pending is not None
        result = Skipped(self.op, self.pending, reason, self.anchor)
        self.pending = None
        self.failure = reason
        return result


def _validated(answers: tuple[str, ...], family: int | None) -> tuple[str, ...]:
    """Reject the entire answer set on an unsafe address. Never do a lookup."""
    if len(answers) > 16:
        return ()
    result = []
    for value in answers:
        if not isinstance(value, str) or len(value) > 45 or "%" in value:
            return ()
        try:
            ip = ip_address(value)
        except ValueError:
            return ()
        if (
            ip.version != family
            or not ip.is_global
            or ip.is_multicast
            or ip.is_reserved
            or (isinstance(ip, IPv6Address) and ip.ipv4_mapped)
        ):
            return ()
        result.append(str(ip))
    return tuple(dict.fromkeys(result))


def validate_control_targets(
    config: RecordingConfig, control_targets: Collection[str]
) -> frozenset[str]:
    """Freeze the selection and require targets used by enabled probes."""
    controls = frozenset(control_targets)
    declared = {target.id for target in config.targets}
    enabled = {key for probe in config.probes if probe.enabled for key in probe.targets}
    if not controls.issubset(declared & enabled):
        raise ValueError("Unknown control target")
    return controls


class Scheduler:
    """Call advance on wake or completion. Times are elapsed ms including sleep."""

    def __init__(
        self,
        config: RecordingConfig,
        clock: Callable[[], Reading],
        *,
        disk: DiskSpace,
        control_targets: Collection[str] = (),
    ) -> None:
        self._clock = clock
        self._origin = clock()
        self._previous = self._origin
        self._end = config.duration_s * 1000
        self._config = config
        self._disk = disk
        self._controls = validate_control_targets(config, control_targets)
        self._slots = []
        groups: dict[tuple[str, int | None], int] = {}
        preview = estimate_resources(config, disk)
        plan = preview.plan
        self._workspace = (
            preview.conservative.wal_bytes + preview.conservative.log_bytes
        )
        self._next_wake = 0
        factor = plan.required_interval_factor
        if factor > 1:
            raise ValueError(
                f"Rate limit exceeded. Multiply remote intervals by {factor}."
            )
        group_count = len(
            {(op.target_id, op.family) for op in plan.operations if op.target_id}
        )
        spacing = min(100, 1000 // max(1, group_count))
        for op in plan.operations:
            # Prerequisites and consumers have the same phase.
            phase = 0
            if op.target_id:
                phase = groups.setdefault(
                    (op.target_id, op.family), len(groups) * spacing
                )
            self._slots.append(_Slot(op, phase, self._origin))
        self._lookups = {
            (slot.op.target_id, slot.op.family): slot
            for slot in self._slots
            if slot.op.probe_id == "resolve"
        }
        self._active: dict[int, tuple[Dispatch, _Slot]] = {}
        self._cancelling: set[int] = set()
        self._stopped = False
        self._resume_ms = 0
        self._serial = 0
        self._tokens = 2000  # one thousand credits buy a start; refill one per ms
        self._last_refill = 0
        self._cooldown: dict[str, int] = {}
        self._charges: deque[tuple[int, int, int]] = deque()
        self._excess = 0
        self.estimated_traffic_bytes = 0
        self.observed_traffic_bytes = 0
        self.reserved_database_bytes = INITIAL_DATABASE_BYTES
        self._pending_disk_bytes = INITIAL_DATABASE_BYTES

    @property
    def in_flight(self) -> int:
        return len(self._active)

    def elapsed(self, reading: Reading) -> int:
        return (
            reading.monotonic_ms
            - self._origin.monotonic_ms
            + reading.suspended_ms
            - self._origin.suspended_ms
        )

    def cancel(self) -> tuple[int, ...]:
        """Request cancellation once. Work remains active until finish."""
        self._stopped = True
        ids = tuple(i for i in self._active if i not in self._cancelling)
        self._cancelling.update(ids)
        return ids

    def finish(
        self,
        work_id: int,
        *,
        addresses: tuple[str, ...] = (),
        observed_bytes: int = 0,
        retry: bool = False,
        success: bool = True,
        completed_at: Reading | None = None,
    ) -> bool:
        """Acknowledge cleanup. Only the attempt deadline uses executor completion."""
        if type(observed_bytes) is not int or observed_bytes < 0:
            raise ValueError("Invalid byte count")
        work, slot = self._active.pop(work_id)
        reading = self._clock()
        now = self.elapsed(reading)
        estimate, _ = attempt_cost(work.operation)
        if estimate and observed_bytes > estimate:
            excess = observed_bytes - estimate
            self._charges.append((now, 0, excess))
            self._excess += excess
        self.observed_traffic_bytes += observed_bytes
        completed_ms = self.elapsed(completed_at) if completed_at is not None else now
        cancelled = work_id in self._cancelling or completed_ms >= work.deadline_ms
        self._cancelling.discard(work_id)
        # Cleanup of an older attempt must not fail the next lookup.
        if slot.pending is not None and slot.pending > work.scheduled_ms:
            return False
        if (
            self._stopped
            or work.start_ms < self._resume_ms
            or reading.suspended_ms != self._previous.suspended_ms
            or now >= min(self._end, work.scheduled_ms + slot.op.interval_s * 1000)
        ):
            slot.failure = "dependency_timeout"
            return False
        if retry and work.attempt < slot.op.attempts_per_start:
            slot.attempt += 1
            slot.pending = work.scheduled_ms
            slot.queued_ms = now
            slot.anchor = work.anchor
            return True
        if cancelled:
            slot.failure = "dependency_timeout"
            return False
        if not success or retry:
            slot.failure = "dependency_failed"
            return False
        if slot.op.probe_id == "resolve":
            slot.addresses = _validated(addresses, slot.op.family)
            if not slot.addresses:
                slot.failure = "invalid_resolution"
                return False
        slot.completed = work.scheduled_ms
        return False

    def _release(
        self, slot: _Slot, now: int, slept: bool, skips: list[Skipped]
    ) -> None:
        """Keep at most one waiting occurrence and skip gaps in constant time."""
        if slot.pending is not None and (slept or now >= slot.due or now >= self._end):
            skips.append(slot.skip("suspend" if slept else slot.blocked))
        interval = slot.op.interval_s * 1000
        cutoff = min(
            self._end - 1, now if slept or now >= self._end else now - _LATE_MS - 1
        )
        if slot.due <= cutoff:
            missed = (cutoff - slot.due) // interval + 1
            skips.append(
                Skipped(
                    slot.op,
                    slot.due,
                    "suspend" if slept else "missed_deadline",
                    self._previous,
                    missed,
                )
            )
            slot.due += interval * missed
        if slot.due <= now and slot.due < self._end:
            slot.pending = slot.due
            slot.queued_ms = now
            slot.anchor = self._previous
            slot.due += interval
            slot.attempt = 1
            slot.failure = None
            slot.addresses = ()
            slot.blocked = "dependency"

    def _pending_suppression(self, slot: _Slot, now: int) -> str | None:
        # A retry keeps its original schedule but only starts waiting at cleanup
        # acknowledgement. Its consumer must wait for the same lookup occurrence.
        wake = max(self._next_wake, slot.queued_ms)
        if "resolve" in slot.op.dependencies:
            lookup = self._lookups[slot.op.target_id, slot.op.family]
            if lookup.failure:
                return lookup.failure
            if lookup.pending == slot.pending:
                wake = max(wake, lookup.queued_ms)
        return "missed_deadline" if now > wake + _LATE_MS else None

    def _reserve(self, op: PlannedOperation, now: int) -> str | None:
        traffic, storage = attempt_cost(op)
        if (
            traffic
            and self.estimated_traffic_bytes + self._excess + traffic
            > self._config.daily_traffic_bytes
        ):
            return "daily_traffic"
        total = self.reserved_database_bytes + storage
        if total > self._config.recording_limit_bytes:
            return "recording_limit"
        pending = self._pending_disk_bytes + storage
        if self._disk.free - pending - self._workspace <= self._disk.reserve:
            return "disk"
        self.reserved_database_bytes = total
        self._pending_disk_bytes = pending
        if traffic:
            self._charges.append((now, traffic, 0))
            self.estimated_traffic_bytes += traffic
        return None

    def _remote_ready(
        self, slot: _Slot, address: str | None, active: list[Dispatch], now: int
    ) -> int | None:
        """Return the earliest start time, or wait for a completion."""
        target = slot.op.target_id
        assert target is not None
        remote = [w for w in active if w.operation.target_id]
        reserved = (
            self._controls
            and target not in self._controls
            and sum(w.operation.target_id not in self._controls for w in remote) >= 3
        )
        if len(remote) >= 4 or reserved:
            slot.blocked = "global_concurrency"
            return None
        if sum(w.operation.target_id == target for w in remote) >= 2 or (
            address and sum(w.address == address for w in remote) >= 2
        ):
            slot.blocked = "destination_concurrency"
            return None
        return max(
            now + 1000 - self._tokens,
            self._cooldown.get(target, 0),
            self._cooldown.get(address or "", 0),
        )

    def advance(self, *, disk: DiskSpace | None = None) -> Decision:
        """A fresh disk reading accounts for setup and completed writes."""
        if self._stopped:
            return Decision((), (), (), None)
        reading = self._clock()
        if (
            reading.monotonic_ms < self._previous.monotonic_ms
            or reading.suspended_ms < self._previous.suspended_ms
        ):
            raise ValueError("Clock counters cannot go backwards")
        now = self.elapsed(reading)
        slept = reading.suspended_ms > self._previous.suspended_ms
        if slept:
            self._resume_ms = now
        if disk is not None:
            self._disk = disk
            # Keep in-flight reservations, including work awaiting cancellation
            # cleanup. The lifetime recording limit remains cumulative.
            self._pending_disk_bytes = sum(
                attempt_cost(work.operation)[1] for work, _ in self._active.values()
            )
        self._tokens = min(
            1000 if slept else 2000, self._tokens + now - self._last_refill
        )
        self._last_refill = now
        self._cooldown = {k: v for k, v in self._cooldown.items() if v > now}
        while self._charges and self._charges[0][0] + _DAY_MS <= now:
            _, estimate, excess = self._charges.popleft()
            self.estimated_traffic_bytes -= estimate
            self._excess -= excess

        starts = []
        skips: list[Skipped] = []
        # Consume failures while the lookup and consumer still share a release.
        # Rolling the lookup forward clears its failure for the next occurrence.
        if not slept:
            for slot in self._slots:
                if slot.pending is not None:
                    reason = self._pending_suppression(slot, now)
                    if reason:
                        skips.append(slot.skip(reason))
        # Project newly due times from the last reading before this wake.
        # A jump during the wait must not rewrite the scheduled UTC.
        for slot in self._slots:
            self._release(slot, now, slept, skips)
        self._previous = reading
        if now >= self._end:
            return Decision((), self.cancel(), tuple(skips), None)
        wake = min([self._end] + [s.due for s in self._slots])
        cancel = []
        for i, (work, _) in self._active.items():
            if i in self._cancelling:
                continue
            if slept or work.deadline_ms <= now:
                cancel.append(i)
                self._cancelling.add(i)
            else:
                wake = min(wake, work.deadline_ms)

        # Earlier phases can be ready more often. Prioritize the least served
        # share of each requested cadence, breaking ties by oldest start.
        for slot in sorted(
            self._slots, key=lambda s: (s.starts * s.op.interval_s, s.last_id)
        ):
            pending = slot.pending
            if pending is None:
                continue
            op = slot.op
            active = [w for w, _ in self._active.values()]
            # A release at an expired deadline overlaps work awaiting cleanup.
            # Earlier releases can wait in their single slot until cleanup finishes.
            if any(w.operation == op and pending >= w.deadline_ms for w in active):
                skips.append(slot.skip("overlap"))
                continue
            # Cleanup may outlast a pending release. Recheck time and capacity
            # after acknowledgement before reserving any new starts.
            if cancel:
                continue
            if any(
                w.operation.probe_id == op.probe_id
                and w.operation.target_id == op.target_id
                for w in active
            ):
                slot.blocked = "overlap"
                continue
            address = None
            if op.target_id:
                if op.probe_id != "resolve":
                    if "resolve" in op.dependencies:
                        lookup = self._lookups[op.target_id, op.family]
                        if lookup.failure:
                            skips.append(slot.skip(lookup.failure))
                            continue
                        if lookup.completed != pending:
                            continue
                        address = lookup.addresses[
                            (slot.attempt - 1) % len(lookup.addresses)
                        ]
                    else:
                        address = op.host
                ready = self._remote_ready(slot, address, active, now)
                if ready is None:
                    continue
                if ready > now:
                    slot.blocked = "rate_limit"
                    wake = min(wake, ready)
                    continue
            reason = self._reserve(op, now)
            if reason:
                skips.append(slot.skip(reason))
                continue
            if op.target_id:
                self._tokens -= 1000
                self._cooldown[op.target_id] = now + 2000
                if address:
                    self._cooldown[address] = now + 2000
            self._serial += 1
            slot.last_id = self._serial
            slot.starts += 1
            deadline = min(now + op.timeout_ms, self._end)
            work = Dispatch(
                self._serial,
                op,
                pending,
                now,
                deadline,
                slot.attempt,
                address,
                slot.anchor,
            )
            self._active[work.id] = (work, slot)
            starts.append(work)
            slot.pending = None
            wake = min(wake, deadline)
        self._next_wake = now if cancel else wake
        return Decision(tuple(starts), tuple(cancel), tuple(skips), wake - now)
