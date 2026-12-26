"""Async lifetime and nonblocking submission for one SQLite writer thread."""

import asyncio
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from threading import Condition, Event, Lock, Thread
from time import monotonic
from types import TracebackType
from typing import Self

from ..observations import Observation, SessionMetadata
from . import open_store

_BATCH_WAIT_SECONDS = 0.25
_owners_lock = Lock()
_active_directories: set[Path] = set()


@contextmanager
def _claim_directory(directory: Path) -> Iterator[None]:
    """Allow one background writer per database in this process."""
    key = directory.resolve()
    with _owners_lock:
        if key in _active_directories:
            raise RuntimeError("Database already has a background writer")
        _active_directories.add(key)
    try:
        yield
    finally:
        with _owners_lock:
            _active_directories.remove(key)


@dataclass(frozen=True)
class WriterStats:
    pending: int
    committed: int
    dropped: int
    failed: int


class RecordingWriter:
    """One recording per async context. Capacity includes the batch in flight."""

    def __init__(
        self,
        directory: Path,
        metadata: SessionMetadata,
        config: dict[str, object],
        *,
        capacity: int = 256,
        batch_size: int = 32,
    ) -> None:
        for limit in (capacity, batch_size):
            if type(limit) is not int or limit < 1:
                raise ValueError("Writer limits must be positive integers")
        self._directory = directory
        self._metadata = metadata
        self._config = deepcopy(config)
        self._capacity = capacity
        self._batch_size = min(batch_size, capacity)
        self._queue: deque[tuple[float, Observation]] = deque()
        self._condition = Condition()
        self._ready = Event()
        self._thread = Thread(target=self._run, name="comon-sqlite")
        self._stopping = False
        self._error: Exception | None = None
        self._pending = self._committed = self._dropped = self._failed = 0

    @property
    def stats(self) -> WriterStats:
        with self._condition:
            return WriterStats(
                self._pending, self._committed, self._dropped, self._failed
            )

    def submit(self, observation: Observation) -> bool:
        """Queue in submission order. False means this new sample was dropped."""
        with self._condition:
            if self._error is not None:
                raise RuntimeError("SQLite writer failed") from self._error
            if not self._ready.is_set() or self._stopping:
                raise RuntimeError("Writer is not open")
            if observation.session != self._metadata:
                raise ValueError("Observation belongs to a different session")
            if self._pending >= self._capacity:
                self._dropped += 1
                return False
            self._queue.append((monotonic(), observation))
            self._pending += 1
            self._condition.notify()
            return True

    async def __aenter__(self) -> Self:
        self._thread.start()
        try:
            await asyncio.to_thread(self._ready.wait)
        except asyncio.CancelledError:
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
        await self._stop()
        if self._error is not None:
            raise self._error

    async def _stop(self) -> None:
        with self._condition:
            self._stopping = True
            self._condition.notify()
        # Cancellation must not release the caller while SQLite is still closing.
        joined = asyncio.create_task(asyncio.to_thread(self._thread.join))
        try:
            await asyncio.shield(joined)
        except asyncio.CancelledError:
            await joined
            raise

    def _next_batch(self) -> list[Observation]:
        with self._condition:
            while not self._stopping and len(self._queue) < self._batch_size:
                timeout = None
                if self._queue:
                    timeout = self._queue[0][0] + _BATCH_WAIT_SECONDS - monotonic()
                    if timeout <= 0:
                        break
                self._condition.wait(timeout)
            count = min(self._batch_size, len(self._queue))
            return [self._queue.popleft()[1] for _ in range(count)]

    def _run(self) -> None:
        try:
            with (
                _claim_directory(self._directory),
                open_store(self._directory) as store,
            ):
                store.create_session(self._metadata, self._config)
                self._ready.set()
                while batch := self._next_batch():
                    store.save_batch(batch)
                    with self._condition:
                        self._committed += len(batch)
                        self._pending -= len(batch)
        except Exception as error:  # noqa: BLE001 - propagate worker failures on context exit
            with self._condition:
                self._stopping = True
                self._error = error
                self._failed = self._pending
                self._pending = 0
                self._queue.clear()
        finally:
            self._ready.set()
