"""Probe descriptions and a deterministic offline implementation."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

from .timing import FakeClock, Reading

__all__ = [
    "REGISTRY",
    "FakeClock",
    "Metric",
    "Outcome",
    "Probe",
    "ProbeResult",
    "ProbeSpec",
    "Stage",
    "SyntheticProbe",
]


class Outcome(StrEnum):
    SUCCESS = "success"
    TIMEOUT = "timeout"
    REFUSAL = "refusal"
    RESOLUTION_ERROR = "resolution_error"
    TLS_ERROR = "tls_error"
    PROTOCOL_ERROR = "protocol_error"
    UNSUPPORTED = "unsupported"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"
    INTERNAL_ERROR = "internal_error"


class Stage(StrEnum):
    NONE = "none"
    RESOLVED = "resolved"
    CONNECTED = "connected"
    TLS_ESTABLISHED = "tls_established"
    REQUEST_SENT = "request_sent"
    FIRST_BYTE = "first_byte"
    COMPLETE = "complete"


@dataclass
class ProbeResult:
    """One attempt's progress, still available after cancellation."""

    outcome: Outcome = Outcome.INTERNAL_ERROR
    stage: Stage = Stage.NONE
    values: dict[str, int | float | None] = field(default_factory=dict)
    retry: bool = False
    observed_bytes: int = 0
    addresses: tuple[str, ...] = ()
    interface: str | None = None
    connection_id: str | None = None
    reused: bool | None = None
    idle_ms: int | None = None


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
    async def measure(self) -> ProbeResult: ...
    async def close(self) -> None: ...


async def simulate_demo(
    result: ProbeResult, sleep_ms: Callable[[int], Awaitable[None]]
) -> None:
    await sleep_ms(10)
    result.stage = Stage.CONNECTED
    result.values["demo.connect"] = 10
    await sleep_ms(20)
    result.values["demo.total"] = 30
    result.stage = Stage.COMPLETE
    result.outcome = Outcome.SUCCESS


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

    async def measure(self) -> ProbeResult:
        if not self.available():
            raise RuntimeError("Probe is closed")

        async def advance(ms: int) -> None:
            self._clock.advance(ms)

        result = ProbeResult()
        await simulate_demo(result, advance)
        return result

    async def close(self) -> None:
        self._closed = True
