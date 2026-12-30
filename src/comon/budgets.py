"""Offline preflight estimates for recording and exporting on local volumes."""

import shutil
import stat
from dataclasses import asdict, dataclass
from pathlib import Path

from .configuration import RecordingConfig
from .planner import MeasurementPlan, PlannedOperation, build_plan, count_starts
from .storage._database import reserve_bytes
from .storage.export import EXPORT_CHUNK_BYTES, MAX_EXPORT_BYTES, MAX_RECORDS

_MIB = 1024**2
_DAY = 86400


@dataclass(frozen=True)
class DiskSpace:
    total: int
    free: int

    def __post_init__(self) -> None:
        if (
            type(self.total) is not int
            or type(self.free) is not int
            or self.total <= 0
            or not 0 <= self.free <= self.total
        ):
            raise ValueError("Invalid disk capacity or free space")

    @classmethod
    def measure(cls, directory: Path) -> "DiskSpace":
        usage = shutil.disk_usage(directory)
        return cls(usage.total, usage.free)

    @property
    def reserve(self) -> int:
        return reserve_bytes(self.total)


# Provisional allowances in bytes. Unknown operations must not silently cost zero.
_TRAFFIC = {"demo": 0, "tcp": 1024, "resolve": 512}
_DB_FIXED = 128 * 1024
_ROW = 320
_METRIC = 80
_ROW_INDEX = 256
_METRIC_INDEX = 96
_JSON_ROW = 1024
_JSON_METRIC = 64
_EVENT_ALLOWANCE = 512
_DB_EVENT = 256
_LOG_FIXED = 64 * 1024
_MANIFEST = 64 * 1024
_EXECUTION_EVENT = 1024  # One envelope and up to eight 63-character IDs.
_WAL_BASE = 4 * _MIB + 32 * 1024
_WAL_WINDOW_S = 60
_WAL_PER_WRITE = 64 * 1024


@dataclass(frozen=True)
class Estimate:
    traffic_bytes: int
    daily_traffic_bytes: int
    observation_records: int
    event_records: int
    payload_bytes: int
    index_bytes: int
    database_bytes: int
    export_bytes: int
    export_workspace_bytes: int
    wal_bytes: int
    log_bytes: int

    @property
    def peak_bytes(self) -> int:
        # Publication renames the staged export on its own volume.
        return (
            self.database_bytes
            + self.export_workspace_bytes
            + self.wal_bytes
            + self.log_bytes
        )


@dataclass(frozen=True)
class ResourcePreview:
    plan: MeasurementPlan
    scheduled: Estimate
    conservative: Estimate
    violations: tuple[str, ...]
    suggested_duration_s: int | None

    @property
    def fits(self) -> bool:
        return not self.violations


def _estimate(plan: MeasurementPlan, duration: int, *, conservative: bool) -> Estimate:
    traffic = daily = rows = metrics = writes = events = 0
    for op in plan.operations:
        if op.probe_id not in _TRAFFIC:
            raise ValueError(f"No traffic estimate for {op.probe_id}")
        attempts = op.attempts_per_start if conservative else 1
        starts = count_starts(duration, op.interval_s)
        count = starts * attempts
        events += count
        traffic += count * _TRAFFIC[op.probe_id]
        daily += (
            min(starts, count_starts(_DAY, op.interval_s))
            * attempts
            * _TRAFFIC[op.probe_id]
        )
        # A suppressed prerequisite writes an event even without an observation.
        writes += min(starts, count_starts(_WAL_WINDOW_S, op.interval_s)) * attempts
        if op.requested:
            rows += count
            metrics += count * len(op.retain)

    def allowance(size: int) -> int:
        return (3 * size + 1) // 2 if conservative else size

    payload = rows * _ROW + metrics * _METRIC
    indexes = rows * _ROW_INDEX + metrics * _METRIC_INDEX
    database = allowance(_DB_FIXED + payload + indexes + events * _DB_EVENT)
    export = allowance(
        _MANIFEST
        + _EXECUTION_EVENT
        + rows * _JSON_ROW
        + metrics * _JSON_METRIC
        + events * _EVENT_ALLOWANCE
    )
    wal = allowance(_WAL_BASE + writes * _WAL_PER_WRITE)
    return Estimate(
        traffic_bytes=traffic,
        daily_traffic_bytes=daily,
        observation_records=rows,
        event_records=events + 1,
        payload_bytes=payload,
        index_bytes=indexes,
        database_bytes=database,
        export_bytes=export,
        export_workspace_bytes=export + EXPORT_CHUNK_BYTES,
        wal_bytes=wal,
        log_bytes=allowance(_LOG_FIXED),
    )


def estimate_resources(
    config: RecordingConfig, disk: DiskSpace, *, export_disk: DiskSpace | None = None
) -> ResourcePreview:
    """Check a simultaneous export. Supply export_disk only for a separate volume."""
    plan = build_plan(config)

    def violations(estimate: Estimate) -> tuple[str, ...]:
        reasons = []
        if estimate.daily_traffic_bytes > config.daily_traffic_bytes:
            reasons.append("daily_traffic")
        if estimate.database_bytes > config.recording_limit_bytes:
            reasons.append("recording_limit")
        if estimate.export_bytes > MAX_EXPORT_BYTES:
            reasons.append("export_size")
        if max(estimate.observation_records, estimate.event_records) > MAX_RECORDS:
            reasons.append("export_records")
        required = estimate.peak_bytes
        if export_disk is not None:
            required -= estimate.export_workspace_bytes
            if (
                export_disk.free - estimate.export_workspace_bytes
                <= export_disk.reserve
            ):
                reasons.append("export_disk")
        if disk.free - required <= disk.reserve:
            reasons.append("disk")
        return tuple(reasons)

    scheduled = _estimate(plan, plan.duration_s, conservative=False)
    high = _estimate(plan, plan.duration_s, conservative=True)
    reasons = violations(high)
    suggestion = None
    if plan.required_interval_factor > 1:
        reasons += ("rate_limit",)
    elif reasons:
        # With fixed intervals every cost is monotonic in the duration.
        low, high_s = 0, plan.duration_s
        while high_s - low > 1:
            mid = (low + high_s) // 2
            if violations(_estimate(plan, mid, conservative=True)):
                high_s = mid
            else:
                low = mid
        suggestion = low or None
    return ResourcePreview(plan, scheduled, high, reasons, suggestion)


def measure_recording_disks(
    directory: Path, export_directory: Path | None
) -> tuple[DiskSpace, DiskSpace | None]:
    """Measure each volume once, returning a second reading only for a separate disk."""
    disk = DiskSpace.measure(directory)
    if export_directory is None:
        return disk, None
    info = export_directory.stat()
    if not stat.S_ISDIR(info.st_mode):
        raise NotADirectoryError("Expected an existing export directory")
    if info.st_dev == directory.stat().st_dev:
        return disk, None
    return disk, DiskSpace.measure(export_directory)


def preview_recording(
    config: RecordingConfig, directory: Path, *, export_directory: Path | None = None
) -> dict[str, object]:
    """Measure existing directories outside the event loop and return a JSON preview."""
    disk, other = measure_recording_disks(directory, export_directory)
    result = estimate_resources(config, disk, export_disk=other)
    return {
        **result.plan.preview(),
        "disk": {**asdict(disk), "reserve": disk.reserve, "source": "measured"},
        "separate_export_disk": {
            **asdict(other),
            "reserve": other.reserve,
            "source": "measured",
        }
        if other
        else None,
        "recording_limit_bytes": config.recording_limit_bytes,
        "daily_traffic_limit_bytes": config.daily_traffic_bytes,
        "export_limit_bytes": MAX_EXPORT_BYTES,
        "export_record_limit": MAX_RECORDS,
        "estimate_source": "provisional",
        "assumptions": {
            "traffic_bytes_per_attempt": dict(_TRAFFIC),
            "database_fixed_bytes": _DB_FIXED,
            "row_bytes": _ROW,
            "metric_bytes": _METRIC,
            "row_index_bytes": _ROW_INDEX,
            "metric_index_bytes": _METRIC_INDEX,
            "json_row_bytes": _JSON_ROW,
            "json_metric_bytes": _JSON_METRIC,
            "database_event_bytes_per_attempt": _DB_EVENT,
            "event_bytes_per_attempt": _EVENT_ALLOWANCE,
            "manifest_bytes": _MANIFEST,
            "execution_event_bytes": _EXECUTION_EVENT,
            "export_headroom_bytes": EXPORT_CHUNK_BYTES,
            "log_bytes": _LOG_FIXED,
            "wal_base_bytes": _WAL_BASE,
            "wal_window_s": _WAL_WINDOW_S,
            "wal_bytes_per_write": _WAL_PER_WRITE,
            "storage_margin_percent": 50,
        },
        "scheduled": {
            **asdict(result.scheduled),
            "peak_bytes": result.scheduled.peak_bytes,
        },
        "conservative": {
            **asdict(result.conservative),
            "peak_bytes": result.conservative.peak_bytes,
        },
        "observed_traffic_bytes": None,
        "cpu_percent": None,
        "fits": result.fits,
        "violations": list(result.violations),
        "suggested_duration_s": result.suggested_duration_s,
    }


def attempt_cost(operation: PlannedOperation) -> tuple[int, int]:
    """Provisional traffic and database growth charged before each dispatch."""
    traffic = _TRAFFIC[operation.probe_id]
    if not operation.requested:
        return traffic, _DB_EVENT * 3 // 2
    size = (
        _ROW
        + _ROW_INDEX
        + _DB_EVENT
        + len(operation.retain) * (_METRIC + _METRIC_INDEX)
    )
    return traffic, (3 * size + 1) // 2


INITIAL_DATABASE_BYTES = _DB_FIXED * 3 // 2
