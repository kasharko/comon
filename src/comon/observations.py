"""In-memory contract for one probe attempt and its session."""

import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from ipaddress import IPv4Address, IPv6Address
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

from . import __version__
from ._json import configuration_hash as configuration_hash  # noqa: PLC0414 - public re-export
from ._json import configuration_json
from .configuration import RecordingConfig, parse_configuration
from .probes import REGISTRY, ProbeSpec
from .timing import Timing

SCHEMA_VERSION = "1.0"
SELECTIVE_SCHEMA_VERSION = "1.1"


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


def installation_id(state_dir: Path) -> UUID:
    """Load or create the installation UUID in a trusted, private directory."""
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = state_dir / "device-id"
    try:
        stream = path.open("xb")
    except FileExistsError:
        with path.open("rb") as source:
            raw = source.read(37)
        device = UUID(raw.decode("ascii"))
        if device.version != 4 or raw != str(device).encode("ascii"):
            raise ValueError("Invalid CoMon device ID")
        return device
    with stream:
        device = uuid4()
        stream.write(str(device).encode("ascii"))
    return device


class Arm(StrEnum):
    CONTROL = "control"
    FRESH = "fresh"
    REUSE = "reuse"
    FIRST_AFTER_IDLE = "first_after_idle"


@dataclass(frozen=True)
class Connection:
    """Planned arm and observed transport facts for this attempt only."""

    target_id: str
    arm: Arm
    selected_ip: IPv4Address | IPv6Address | None = None
    family: Literal[4, 6] | None = None
    interface: str | None = None
    connection_id: str | None = None
    reused: bool | None = None
    idle_ms: int | None = None

    def __post_init__(self) -> None:
        if not self.target_id or not isinstance(self.arm, Arm):
            raise ValueError("Expected a target and experiment arm")
        if self.family not in (4, 6, None) or (
            self.selected_ip and self.selected_ip.version != self.family
        ):
            raise ValueError("Address and family must agree")
        if self.idle_ms is not None and (
            type(self.idle_ms) is not int or self.idle_ms < 0
        ):
            raise ValueError("Invalid observed idle time")
        if self.reused is not None and type(self.reused) is not bool:
            raise TypeError("Expected a reuse flag")
        if self.reused and (not self.connection_id or self.arm == Arm.FRESH):
            raise ValueError("Reuse requires an identified, non-fresh connection")


def _os_version() -> str:
    if sys.platform == "win32":
        version = sys.getwindowsversion()
        return f"Windows {version.major}.{version.minor}.{version.build}"
    return f"{sys.platform} {os.uname().release}"


@dataclass(frozen=True)
class SessionMetadata:
    device_id: UUID
    session_id: UUID
    config_hash: str
    synthetic: bool
    os_version: str
    preset_version: str | None
    schema_version: str = SCHEMA_VERSION
    app_version: str = __version__


@dataclass(frozen=True)
class MetricValue:
    id: str
    unit: str
    value: int | float | None


@dataclass(frozen=True)
class Observation:
    session: SessionMetadata
    sequence: int
    probe_id: str
    outcome: Outcome
    last_stage: Stage
    metrics: tuple[MetricValue, ...]
    probe_version: str
    timing: Timing
    connection: Connection
    attempt: int
    retry_of_sequence: int | None

    def __post_init__(self) -> None:
        if self.outcome == Outcome.SKIPPED:
            if (
                self.timing.start_utc
                or self.last_stage != Stage.NONE
                or any(m.value is not None for m in self.metrics)
            ):
                raise ValueError(
                    "Skipped work cannot have a start, stage or measurement"
                )
        elif self.outcome != Outcome.UNSUPPORTED and not self.timing.start_utc:
            raise ValueError("Attempt requires a start")

    def validate_retry(self, retry_of: "Observation") -> None:
        if (
            not self.attempted
            or not 1 <= retry_of.sequence < self.sequence
            or self.retry_of_sequence != retry_of.sequence
            or self.attempt != retry_of.attempt + 1
            or retry_of.session != self.session
            or retry_of.probe_version != self.probe_version
            or retry_of.probe_id != self.probe_id
            or retry_of.connection.target_id != self.connection.target_id
            or retry_of.connection.arm != self.connection.arm
            or retry_of.connection.family != self.connection.family
            or not retry_of.attempted
            or retry_of.outcome
            in (Outcome.SUCCESS, Outcome.CANCELLED, Outcome.UNSUPPORTED)
        ):
            raise ValueError(
                "Retry must follow a failed attempt in the same experiment"
            )

    @property
    def attempted(self) -> bool:
        return self.timing.start_utc is not None

    @property
    def synthetic(self) -> bool:
        return self.session.synthetic

    @property
    def values(self) -> dict[str, int | float | None]:
        return {metric.id: metric.value for metric in self.metrics}


class Session:
    """Single-owner sequence allocator for a recording or synthetic run."""

    def __init__(
        self,
        device_id: UUID,
        config: dict[str, object] | RecordingConfig,
        *,
        synthetic: bool,
        preset_version: str | None = None,
    ) -> None:
        if device_id.version != 4:
            raise ValueError("Device ID must be a random UUID")
        self._retained: dict[str, tuple[str, ...]] | None = None
        version = SCHEMA_VERSION
        # Legacy demo sessions used unversioned dictionaries.
        if isinstance(config, dict) and "schema_version" in config:
            config = parse_configuration(configuration_json(config))
        if not isinstance(config, dict):
            self._retained = {p.id: p.retain for p in config.probes if p.enabled}
            if any(
                len(ids) != len(REGISTRY[key].metrics)
                for key, ids in self._retained.items()
            ):
                version = SELECTIVE_SCHEMA_VERSION
            config = config.snapshot()
        self._metadata = SessionMetadata(
            device_id,
            uuid4(),
            configuration_hash(config),
            synthetic,
            _os_version(),
            preset_version,
            schema_version=version,
        )
        self._sequence = 0

    @property
    def metadata(self) -> SessionMetadata:
        return self._metadata

    def observe(
        self,
        spec: ProbeSpec,
        outcome: Outcome,
        last_stage: Stage,
        values: Mapping[str, int | float | None],
        *,
        timing: Timing,
        connection: Connection,
        retry_of: Observation | None = None,
    ) -> Observation:
        """Capture one value per retained metric, in registry order."""
        if not isinstance(outcome, Outcome) or not isinstance(last_stage, Stage):
            raise TypeError("Expected an Outcome and a Stage")
        ids = {metric.id for metric in spec.metrics}
        if len(ids) != len(spec.metrics) or not ids.issuperset(values):
            raise ValueError("Duplicate or unknown metric ID")
        retained = ids
        if self._retained is not None:
            if spec.id not in self._retained or spec != REGISTRY[spec.id]:
                raise ValueError("Probe is not enabled for this session")
            retained = set(self._retained[spec.id])
        metrics = []
        for metric in spec.metrics:
            value = values.get(metric.id)
            if value is not None and (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not metric.minimum <= value <= metric.maximum
            ):
                raise ValueError(f"Invalid value for {metric.id}")
            if metric.id in retained:
                metrics.append(MetricValue(metric.id, metric.unit, value))
        observation = Observation(
            session=self._metadata,
            sequence=self._sequence + 1,
            probe_id=spec.id,
            outcome=outcome,
            last_stage=last_stage,
            metrics=tuple(metrics),
            probe_version=spec.version,
            timing=timing,
            connection=connection,
            attempt=retry_of.attempt + 1 if retry_of else 1,
            retry_of_sequence=retry_of.sequence if retry_of else None,
        )
        if retry_of is not None:
            observation.validate_retry(retry_of)
        self._sequence += 1
        return observation
