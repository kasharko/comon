"""Probe descriptions and a deterministic offline implementation."""

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class Metric:
    id: str
    label_key: str
    unit: str
    minimum: int
    maximum: int


@dataclass(frozen=True)
class ProbeSpec:
    id: str
    label_key: str
    metrics: tuple[Metric, ...]
    prerequisites: tuple[str, ...]
    default_interval_s: int
    minimum_interval_s: int
    timeout_ms: int
    network_bytes: int
    storage_bytes: int
    retention: str


REGISTRY = {
    "demo": ProbeSpec(
        id="demo",
        label_key="probe.demo",
        metrics=(
            Metric("demo.connect", "metric.connect", "ms", 0, 1000),
            Metric("demo.total", "metric.total", "ms", 0, 1000),
        ),
        prerequisites=(),
        default_interval_s=5,
        minimum_interval_s=1,
        timeout_ms=1000,
        network_bytes=0,
        storage_bytes=0,
        retention="memory",
    )
}


class Probe(Protocol):
    def describe(self) -> ProbeSpec: ...
    def available(self) -> bool: ...
    async def measure(self) -> dict[str, int]: ...
    async def close(self) -> None: ...


@dataclass
class FakeClock:
    now_ms: int = 0

    def advance(self, milliseconds: int) -> None:
        self.now_ms += milliseconds


class SyntheticProbe:
    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self._closed = False

    def describe(self) -> ProbeSpec:
        return REGISTRY["demo"]

    def available(self) -> bool:
        return not self._closed

    async def measure(self) -> dict[str, int]:
        if not self.available():
            raise RuntimeError("Probe is closed")
        start = self._clock.now_ms
        self._clock.advance(10)
        connected = self._clock.now_ms
        self._clock.advance(20)
        return {
            "demo.connect": connected - start,
            "demo.total": self._clock.now_ms - start,
        }

    async def close(self) -> None:
        self._closed = True
