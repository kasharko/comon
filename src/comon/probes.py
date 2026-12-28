"""Probe descriptions and a deterministic offline implementation."""

from dataclasses import dataclass
from typing import Protocol

from .timing import FakeClock, Reading

__all__ = ["REGISTRY", "FakeClock", "Metric", "Probe", "ProbeSpec", "SyntheticProbe"]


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
    network_bytes: int | None
    storage_bytes: int | None
    retention: str
    version: str
    requires_target: bool = False
    implemented: bool = False


# Keep each published version here when advancing the current registry.
_V1 = {
    # Configuration metadata only. No TCP adapter is registered for execution.
    "tcp": ProbeSpec(
        id="tcp",
        label_key="probe.tcp",
        metrics=(Metric("tcp.connect", "metric.tcp.connect", "ms", 0, 5000),),
        prerequisites=("resolve",),
        default_interval_s=20,
        minimum_interval_s=5,
        timeout_ms=5000,
        network_bytes=None,
        storage_bytes=None,
        retention="recording",
        version="1",
        requires_target=True,
    ),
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
        implemented=True,
        version="1",
    ),
}


REGISTRY = dict(_V1)
_RECORDED = {(spec.id, spec.version): spec for spec in _V1.values()}


def recorded_spec(probe_id: str, version: str) -> ProbeSpec | None:
    """Read historical metric definitions independently of the active probes."""
    current = REGISTRY.get(probe_id)
    if current and current.version == version:
        return current
    return _RECORDED.get((probe_id, version))


class Probe(Protocol):
    def read_clock(self) -> Reading: ...
    def describe(self) -> ProbeSpec: ...
    def available(self) -> bool: ...
    async def measure(self) -> dict[str, int]: ...
    async def close(self) -> None: ...


class SyntheticProbe:
    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self._closed = False

    def read_clock(self) -> Reading:
        return self._clock.read()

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
