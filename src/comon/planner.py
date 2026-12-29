"""Pure recording previews. No name resolution, timing or dispatch."""

from dataclasses import asdict, dataclass, replace
from fractions import Fraction
from ipaddress import ip_address
from math import ceil

from .configuration import ProbeSettings, RecordingConfig, Target
from .probes import REGISTRY, ProbeSpec

# Setup work is charged to its consumer and cannot be selected as a probe.
_RESOLVE = ProbeSpec(
    id="resolve",
    label_key="probe.resolve",
    metrics=(),
    prerequisites=(),
    default_interval_s=20,
    minimum_interval_s=1,
    timeout_ms=5000,
    network_bytes=None,
    storage_bytes=None,
    retention="none",
    version="1",
    requires_target=True,
)


@dataclass(frozen=True)
class PlannedOperation:
    """One recurring operation, summarized without allocating individual starts."""

    probe_id: str
    probe_version: str
    target_id: str | None
    host: str | None
    family: int | None
    interval_s: int
    timeout_ms: int
    attempts_per_start: int
    scheduled: int
    dependencies: tuple[str, ...]
    requested: bool
    retain: tuple[str, ...]
    implemented: bool

    @property
    def max_attempts(self) -> int:
        return self.scheduled * self.attempts_per_start


@dataclass(frozen=True)
class MeasurementPlan:
    config_hash: str
    duration_s: int
    operations: tuple[PlannedOperation, ...]

    @property
    def scheduled_measurements(self) -> int:
        return sum(op.scheduled for op in self.operations if op.requested)

    @property
    def scheduled_operations(self) -> int:
        return sum(op.scheduled for op in self.operations)

    @property
    def max_measurement_attempts(self) -> int:
        return sum(op.max_attempts for op in self.operations if op.requested)

    @property
    def max_attempts(self) -> int:
        return sum(op.max_attempts for op in self.operations)

    @property
    def max_retries(self) -> int:
        return self.max_attempts - self.scheduled_operations

    @property
    def expected_samples(self) -> int:
        """Retained metric slots before retries, including possible nulls."""
        return sum(op.scheduled * len(op.retain) for op in self.operations)

    @property
    def operations_per_minute(self) -> float:
        return self.scheduled_operations * 60 / self.duration_s

    @property
    def max_attempts_per_minute(self) -> float:
        """Run-wide average if every available retry is used."""
        return self.max_attempts * 60 / self.duration_s

    @property
    def required_interval_factor(self) -> int:
        """Whole multiplier satisfying both sustained remote start limits."""
        rates: dict[str, Fraction] = {}
        for op in self.operations:
            if op.target_id:
                rate = Fraction(op.attempts_per_start, op.interval_s)
                rates[op.target_id] = rates.get(op.target_id, Fraction()) + rate
        return max(
            1,
            ceil(sum(rates.values())),
            ceil(2 * max(rates.values(), default=Fraction())),
        )

    def preview(self) -> dict[str, object]:
        return {
            "config_hash": self.config_hash,
            "required_interval_factor": self.required_interval_factor,
            "duration_s": self.duration_s,
            "operations": [
                {
                    **asdict(op),
                    "dependencies": list(op.dependencies),
                    "retain": list(op.retain),
                    "max_attempts": op.max_attempts,
                }
                for op in self.operations
            ],
            "scheduled_measurements": self.scheduled_measurements,
            "scheduled_operations": self.scheduled_operations,
            "max_measurement_attempts": self.max_measurement_attempts,
            "max_attempts": self.max_attempts,
            "max_retries": self.max_retries,
            "expected_samples": self.expected_samples,
            "operations_per_minute": self.operations_per_minute,
            "max_attempts_per_minute": self.max_attempts_per_minute,
        }


type _Key = tuple[str, str | None, int | None]


def count_starts(duration_s: int, interval_s: int) -> int:
    """Count starts at zero and each interval strictly before the end."""
    return (duration_s + interval_s - 1) // interval_s


def build_plan(config: RecordingConfig) -> MeasurementPlan:
    """Expand requested probes in stable dependency-first order."""
    targets = {t.id: t for t in config.targets}
    operations: dict[_Key, PlannedOperation] = {}
    visiting: set[_Key] = set()

    def add(
        probe_id: str,
        target: Target | None,
        family: int | None,
        settings: ProbeSettings,
        requested: bool = False,
    ) -> None:
        spec = _RESOLVE if probe_id == "resolve" else REGISTRY.get(probe_id)
        if spec is None:
            raise ValueError(f"Unknown prerequisite {probe_id}")
        if not spec.requires_target:
            target = family = None
        elif target is None:
            raise ValueError(f"Missing target for prerequisite {probe_id}")
        target_id = target.id if target else None
        key = (probe_id, target_id, family)
        if key in visiting:
            raise ValueError(f"Cyclic prerequisite at {probe_id}")
        interval = settings.interval_s
        if interval < spec.minimum_interval_s:
            raise ValueError(
                f"{probe_id} requires an interval of at least {spec.minimum_interval_s} seconds"
            )
        previous = operations.get(key)
        timeout = settings.timeout_ms if requested else spec.timeout_ms
        if previous:
            if (
                previous.interval_s,
                previous.attempts_per_start,
                previous.timeout_ms,
            ) != (interval, settings.max_attempts, timeout):
                scope = f"{target_id} IPv{family}" if target else "local"
                raise ValueError(
                    f"Conflicting settings for {probe_id} ({scope}). "
                    "Use matching intervals, deadlines and attempt limits."
                )
            if requested and not previous.requested:
                operations[key] = replace(
                    previous, requested=True, retain=settings.retain
                )
            return

        visiting.add(key)
        dependencies = []
        for dependency in sorted(set(spec.prerequisites)):
            if dependency == "resolve" and target:
                try:
                    ip_address(target.host)
                except ValueError:
                    pass
                else:
                    continue
            add(dependency, target, family, settings)
            dependencies.append(dependency)
        visiting.remove(key)
        operations[key] = PlannedOperation(
            probe_id=probe_id,
            probe_version=spec.version,
            target_id=target_id,
            host=target.host if target else None,
            family=family,
            interval_s=interval,
            timeout_ms=timeout,
            attempts_per_start=settings.max_attempts,
            scheduled=count_starts(config.duration_s, interval),
            dependencies=tuple(dependencies),
            requested=requested,
            retain=settings.retain if requested else (),
            implemented=spec.implemented,
        )

    for settings in config.probes:
        if not settings.enabled:
            continue
        if not settings.targets:
            add(settings.id, None, None, settings, True)
        for key in settings.targets:
            target = targets[key]
            for family in target.families:
                add(settings.id, target, family, settings, True)
    return MeasurementPlan(
        config.config_hash, config.duration_s, tuple(operations.values())
    )
