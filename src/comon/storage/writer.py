"""Async lifetime and nonblocking submission for one SQLite writer thread."""

import asyncio
from collections import deque
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from math import ceil
from pathlib import Path
from threading import Condition, Event, Thread
from time import monotonic
from types import TracebackType
from typing import Self

from ..configuration import ExecutionMetadata
from ..observations import Observation, SessionMetadata
from . import Suppression, open_store

_BATCH_WAIT_SECONDS = 0.25


@dataclass(frozen=True)
class WriterStats:
    pending: int
    committed: int
    dropped: int
    failed: int
    events: int = 0
    max_busy_gap_ms: int = 0
    late_commits: int = 0


class RecordingWriter:
    """One recording per async context. Capacity includes the batch in flight."""

    def __init__(
        self,
        directory: Path,
        metadata: SessionMetadata,
        config: dict[str, object],
        *,
        execution: tuple[datetime, ExecutionMetadata] | None = None,
        capacity: int = 256,
        batch_size: int = 32,
    ) -> None:
        for limit in (capacity, batch_size):
            if type(limit) is not int or limit < 1:
                raise ValueError("Writer limits must be positive integers")
        self._directory = directory
        self._metadata = metadata
        self._config = deepcopy(config)
        self._execution = execution
        self._capacity = capacity
        self._batch_size = min(batch_size, capacity)
        self._queue: deque[tuple[float, Observation | Suppression]] = deque()
        self._condition = Condition()
        self._interrupted = False
        self._failure = asyncio.Event()
        self._overflow: dict[tuple[str, str, str | None, int | None], Suppression] = {}
        self._ready = Event()
        self._thread = Thread(target=self._run, name="comon-sqlite")
        self._stopping = False
        self._error: Exception | None = None
        self._events = 0
        self._max_busy_gap_ms = self._late_commits = 0
        self._pending = self._committed = self._dropped = self._failed = 0

    @property
    def stats(self) -> WriterStats:
        with self._condition:
            return WriterStats(
                self._pending,
                self._committed,
                self._dropped,
                self._failed,
                self._events,
                self._max_busy_gap_ms,
                self._late_commits,
            )

    def submit(self, observation: Observation) -> bool:
        """Queue in submission order. False means this new sample was dropped."""
        return self._enqueue(observation)

    def suppress(self, event: Suppression) -> None:
        """Keep one summary per plan operation and reason under queue pressure."""
        self._enqueue(event)

    def _summarize(self, event: Suppression) -> None:
        key = (event.reason, event.probe_id, event.target_id, event.family)
        previous = self._overflow.get(key)
        self._overflow[key] = replace(
            previous or event,
            skipped=None,
            retry_of_sequence=None if previous else event.retry_of_sequence,
            count=event.count + (previous.count if previous else 0),
        )

    async def wait_failed(self) -> None:
        await self._failure.wait()

    def _enqueue(self, observation: Observation | Suppression) -> bool:
        with self._condition:
            if self._error is not None:
                raise RuntimeError("SQLite writer failed") from self._error
            if not self._ready.is_set() or self._stopping:
                raise RuntimeError("Writer is not open")
            if observation.session != self._metadata:
                raise ValueError("Observation belongs to a different session")
            if self._pending >= self._capacity:
                if isinstance(observation, Observation) or observation.skipped:
                    self._dropped += 1
                if isinstance(observation, Suppression):
                    # Register the summary before a concurrent failure counts it.
                    self._summarize(observation)
                return False
            self._queue.append((monotonic(), observation))
            self._pending += 1
            self._condition.notify()
            return True

    async def __aenter__(self) -> Self:
        self._loop = asyncio.get_running_loop()
        self._thread.start()
        try:
            await asyncio.to_thread(self._ready.wait)
        except asyncio.CancelledError:
            self._interrupted = True
            await self._stop()
            raise
        if self._error is not None:
            await self._stop()
            raise self._error
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._interrupted = exc_type is not None
        await self._stop()
        if self._error is not None:
            raise self._error

    async def _stop(self) -> None:
        with self._condition:
            self._stopping = True
            self._condition.notify()
        # Cancellation must not release the caller while SQLite is still closing.
        joined = asyncio.create_task(asyncio.to_thread(self._thread.join))
        cancelled = None
        while not joined.done():
            try:
                await asyncio.shield(joined)
            except asyncio.CancelledError as exc:
                # Keep the join shielded even if the caller cancels again.
                self._interrupted = True
                cancelled = exc
        joined.result()
        if cancelled is not None:
            raise cancelled

    def _next_batch(self) -> list[tuple[float, Observation | Suppression]]:
        with self._condition:
            while not self._stopping and len(self._queue) < self._batch_size:
                timeout = None
                if self._queue:
                    timeout = self._queue[0][0] + _BATCH_WAIT_SECONDS - monotonic()
                    if timeout <= 0:
                        break
                self._condition.wait(timeout)
            count = min(self._batch_size, len(self._queue))
            return [self._queue.popleft() for _ in range(count)]

    def _run(self) -> None:
        try:
            with open_store(self._directory) as store:
                limit = self._config.get("recording_limit_bytes")
                if isinstance(limit, int):
                    store.limit_growth(limit)
                store.create_session(
                    self._metadata, self._config, execution=self._execution
                )
                self._ready.set()
                last_commit = 0.0
                while queued := self._next_batch():
                    batch = [item for _, item in queued]
                    store.save_batch(batch)
                    # Idle time before the oldest queued item is not a missed commit.
                    completed = monotonic()
                    gap = completed - max(last_commit, queued[0][0])
                    last_commit = completed
                    with self._condition:
                        self._max_busy_gap_ms = max(
                            self._max_busy_gap_ms, ceil(gap * 1000)
                        )
                        if gap > 1:
                            self._late_commits += 1
                        for item in batch:
                            if isinstance(item, Suppression):
                                self._events += 1
                                if item.skipped is None:
                                    continue
                            self._committed += 1
                        self._pending -= len(batch)
                # Once stopping, the producer no longer mutates the summaries.
                for key in tuple(self._overflow):
                    store.save_batch([self._overflow[key]])
                    with self._condition:
                        del self._overflow[key]
                        self._events += 1
                if self._interrupted:
                    store._finish("interrupted")
        except Exception as error:  # noqa: BLE001 - propagate worker failures on context exit
            with self._condition:
                self._stopping = True
                self._error = error
                self._failed = self._pending + len(self._overflow)
                self._pending = 0
                self._queue.clear()
                self._overflow.clear()
            self._loop.call_soon_threadsafe(self._failure.set)
        finally:
            self._ready.set()
