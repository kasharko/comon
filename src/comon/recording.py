"""Run a validated synthetic recording with one scheduler and one SQLite writer."""

import asyncio
from collections.abc import Callable, Collection, Coroutine
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from pathlib import Path
from time import monotonic_ns

from .budgets import DiskSpace, estimate_resources, measure_recording_disks
from .configuration import ExecutionMetadata, RecordingConfig, parse_configuration
from .observations import (
    Arm,
    Connection,
    Observation,
    Outcome,
    Session,
    SessionMetadata,
    Stage,
    installation_id,
)
from .planner import PlannedOperation
from .probes import REGISTRY, ProbeResult, simulate_demo
from .scheduler import Dispatch, Scheduler, Skipped, validate_control_targets
from .storage import Suppression
from .storage._database import prepare_directory
from .storage.writer import RecordingWriter, WriterStats
from .timing import Reading, Timing

type Execute = Callable[[Dispatch, ProbeResult], Coroutine[object, object, None]]
type Sleep = Callable[[int], Coroutine[object, object, None]]


def _read() -> Reading:
    return Reading(datetime.now(UTC), monotonic_ns() // 1_000_000)


async def _sleep(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


@dataclass(frozen=True)
class RecordingReport:
    session: SessionMetadata
    stats: WriterStats
    observed_traffic_bytes: int


@dataclass
class _Execution:
    start: Reading
    finish: Reading
    result: ProbeResult


@dataclass
class _Attempt:
    work: Dispatch
    parent: Observation | None
    task: asyncio.Task[_Execution | Skipped]


def _connection(op: PlannedOperation, address: str | None = None) -> Connection:
    return Connection(
        op.target_id or op.probe_id,
        Arm.FRESH if op.target_id else Arm.CONTROL,
        ip_address(address) if address else None,
        4 if op.family == 4 else 6 if op.family == 6 else None,
    )


class _Recording:
    def __init__(
        self,
        session: Session,
        writer: RecordingWriter,
        scheduler: Scheduler,
        clock: Callable[[], Reading],
        execute: Execute,
        sleep_ms: Sleep,
    ) -> None:
        self.session = session
        self.writer = writer
        self.scheduler = scheduler
        self.clock = clock
        self.execute = execute
        self.sleep_ms = sleep_ms
        owner = asyncio.current_task()
        assert owner is not None
        self._owner = owner
        self._initial_cancellations = owner.cancelling()
        self.active: dict[int, _Attempt] = {}
        self.waiting_parents: dict[tuple[PlannedOperation, int], Observation] = {}

    def suppress(self, skip: Skipped, parent: Observation | None = None) -> None:
        op = skip.operation
        now = self.clock()
        sample = None
        if parent is None:
            parent = self.waiting_parents.pop((op, skip.scheduled_ms), None)
        if op.requested and not parent and skip.reason != "writer_full":
            offset = skip.scheduled_ms - self.scheduler.elapsed(skip.anchor)
            timing = Timing(
                skip.anchor.utc + timedelta(milliseconds=offset),
                None,
                None,
                None,
                None,
                Timing.capture(skip.anchor, now).flags,
            )
            sample = self.session.observe(
                REGISTRY[op.probe_id],
                Outcome.SKIPPED,
                Stage.NONE,
                {},
                timing=timing,
                connection=_connection(op),
            )
        self.writer.suppress(
            Suppression(
                self.session.metadata,
                now.utc,
                skip.reason,
                op.probe_id,
                op.target_id,
                op.family,
                skip.scheduled_ms,
                skip.count,
                sample,
                parent.sequence if parent else None,
            )
        )

    async def _execute(self, work: Dispatch) -> _Execution | Skipped:
        # A queued child can run before the owner processes its CancelledError.
        if self._owner.cancelling() > self._initial_cancellations:
            return Skipped(work.operation, work.scheduled_ms, "cancelled", work.anchor)
        start = self.clock()
        # The scheduler discards pending releases on suspend, so the anchor
        # and dispatch share a suspend counter. Check it before the deadline.
        if start.suspended_ms != work.anchor.suspended_ms:
            return Skipped(work.operation, work.scheduled_ms, "suspend", work.anchor)
        if self.scheduler.elapsed(start) >= work.deadline_ms:
            return Skipped(
                work.operation, work.scheduled_ms, "missed_deadline", work.anchor
            )
        result = ProbeResult()
        try:
            await self.execute(work, result)
        except asyncio.CancelledError:
            result.outcome = Outcome.CANCELLED
        except TimeoutError:
            result.outcome = Outcome.TIMEOUT
        except Exception:  # noqa: BLE001 - retain partial progress on adapter failure
            result.outcome = Outcome.INTERNAL_ERROR
            result.retry = False
        return _Execution(start, self.clock(), result)

    def finish(self, key: int, forced: Outcome | None = None) -> None:
        attempt = self.active.pop(key)
        work = attempt.work
        op = work.operation
        execution = (
            Skipped(op, work.scheduled_ms, "cancelled", work.anchor)
            if attempt.task.cancelled()
            else attempt.task.result()
        )
        if isinstance(execution, Skipped):
            self.scheduler.finish(key, success=False)
            self.suppress(execution, attempt.parent)
            return
        start, finish, result = execution.start, execution.finish, execution.result
        if finish.suspended_ms != start.suspended_ms:
            forced = Outcome.CANCELLED
        elif not forced and self.scheduler.elapsed(finish) >= work.deadline_ms:
            forced = Outcome.TIMEOUT
        outcome = forced or result.outcome
        retry = (
            (result.retry or outcome == Outcome.TIMEOUT)
            and work.attempt < op.attempts_per_start
            and outcome not in (Outcome.SUCCESS, Outcome.CANCELLED, Outcome.UNSUPPORTED)
        )
        if op.requested:
            offset = work.scheduled_ms - self.scheduler.elapsed(work.anchor)
            scheduled = replace(
                work.anchor,
                utc=work.anchor.utc + timedelta(milliseconds=offset),
                monotonic_ms=work.anchor.monotonic_ms + offset,
            )
            parent = attempt.parent
            sample = self.session.observe(
                REGISTRY[op.probe_id],
                outcome,
                result.stage,
                result.values,
                timing=Timing.capture(scheduled, start, finish),
                connection=replace(
                    _connection(op, work.address),
                    interface=result.interface,
                    connection_id=result.connection_id,
                    reused=result.reused,
                    idle_ms=result.idle_ms,
                ),
                retry_of=parent,
            )
            if not self.writer.submit(sample):
                retry = False
                self.suppress(
                    Skipped(op, work.scheduled_ms, "writer_full", work.anchor)
                )
        queued = self.scheduler.finish(
            key,
            addresses=result.addresses,
            observed_bytes=result.observed_bytes,
            retry=retry,
            success=outcome == Outcome.SUCCESS,
            completed_at=finish,
        )

        if queued and op.requested:
            self.waiting_parents[op, work.scheduled_ms] = sample

    async def _wake(self, deadline: int) -> None:
        # A synchronous fixture may already have completed before this timer runs.
        if not any(a.task.done() for a in self.active.values()):
            remaining = deadline - self.scheduler.elapsed(self.clock())
            if remaining > 0:
                await self.sleep_ms(remaining)

    async def run(self) -> None:
        failure = asyncio.create_task(self.writer.wait_failed())
        try:
            while not failure.done():
                for key in list(self.active):
                    if self.active[key].task.done():
                        self.finish(key)
                decision = self.scheduler.advance()
                now = self.scheduler.elapsed(self.clock())
                if decision.cancel:
                    tasks = [self.active[key].task for key in decision.cancel]
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    for key in decision.cancel:
                        self.finish(key, Outcome.TIMEOUT)
                for skip in decision.skipped:
                    self.suppress(skip)
                for work in decision.starts:
                    # A later release can be skipped while this retry is active.
                    parent = None
                    if work.operation.requested and work.attempt > 1:
                        parent = self.waiting_parents.pop(
                            (work.operation, work.scheduled_ms)
                        )
                    self.active[work.id] = _Attempt(
                        work, parent, asyncio.create_task(self._execute(work))
                    )
                if decision.delay_ms is None:
                    break
                if decision.cancel:
                    continue
                timer = asyncio.create_task(self._wake(now + decision.delay_ms))
                try:
                    await asyncio.wait(
                        [timer, failure, *(a.task for a in self.active.values())],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    timer.cancel()
                    await asyncio.gather(timer, return_exceptions=True)
                if not timer.cancelled():
                    timer.result()
        finally:
            self.scheduler.cancel()
            failure.cancel()
            cancelled = {k for k, a in self.active.items() if a.task.cancel()}
            await asyncio.gather(
                failure, *(a.task for a in self.active.values()), return_exceptions=True
            )
            if failure.cancelled():
                for key in list(self.active):
                    self.finish(key, Outcome.CANCELLED if key in cancelled else None)


async def run_recording(
    directory: Path,
    config: RecordingConfig,
    *,
    execute: Execute | None = None,
    clock: Callable[[], Reading] = _read,
    sleep_ms: Sleep = _sleep,
    control_targets: Collection[str] = (),
    export_directory: Path | None = None,
) -> RecordingReport:
    """Record offline. The optional export directory is used only for preflight.

    Only trusted, explicitly injected fixtures can simulate TCP.
    """
    config = parse_configuration(config.model_dump_json())
    if execute is None and any(p.id != "demo" for p in config.probes):
        raise ValueError("A synthetic executor is required for remote operations")
    controls = validate_control_targets(config, control_targets)
    execution = ExecutionMetadata(schema_version="1.0", control_targets=tuple(controls))

    def prepare() -> tuple[DiskSpace, Session]:
        prepare_directory(directory)
        disk, export_disk = measure_recording_disks(directory, export_directory)
        preview = estimate_resources(config, disk, export_disk=export_disk)
        if not preview.fits:
            raise ValueError(
                "Recording exceeds limits: " + ", ".join(preview.violations)
            )
        session = Session(installation_id(directory), config, synthetic=True)
        return disk, session

    async def demo(work: Dispatch, result: ProbeResult) -> None:
        remaining = work.deadline_ms - work.start_ms

        async def wait(ms: int) -> None:
            nonlocal remaining
            await sleep_ms(min(ms, remaining))
            remaining -= ms
            if remaining <= 0:
                raise TimeoutError

        await simulate_demo(result, wait)

    disk, session = await asyncio.to_thread(prepare)
    async with RecordingWriter(
        directory,
        session.metadata,
        config.snapshot(),
        execution=(clock().utc, execution),
    ) as writer:
        # Deliver cancellation queued during startup before admitting any work.
        await asyncio.sleep(0)
        scheduler = Scheduler(config, clock, disk=disk, control_targets=controls)
        recording = _Recording(
            session, writer, scheduler, clock, execute or demo, sleep_ms
        )
        await recording.run()
    return RecordingReport(
        session.metadata, writer.stats, scheduler.observed_traffic_bytes
    )
