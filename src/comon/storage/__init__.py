"""One synchronous connection to a private, application-owned database."""

import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager, suppress
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timedelta
from itertools import groupby
from pathlib import Path
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from ..configuration import ExecutionMetadata, parse_configuration
from ..interchange import MAX_RECORD_BYTES, decode_observation, encode_observation
from ..observations import (
    Connection,
    Observation,
    Outcome,
    SessionMetadata,
    configuration_hash,
)
from ..probes import REGISTRY
from ..timing import Timing
from ._database import check_space, connection


@dataclass(frozen=True)
class Suppression:
    session: SessionMetadata
    occurred_utc: datetime
    reason: str
    probe_id: str
    target_id: str | None
    family: int | None
    scheduled_ms: int
    count: int = 1
    skipped: Observation | None = None
    retry_of_sequence: int | None = None


class _SuppressionDetails(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)

    reason: str = Field(min_length=1)
    probe_id: str = Field(min_length=1)
    target_id: str | None = Field(min_length=1)
    family: int | None
    scheduled_ms: int = Field(ge=0)
    count: int = Field(gt=0)
    sequence: int | None = Field(default=None, gt=0, le=2**63 - 1)
    retry_of_sequence: int | None = Field(default=None, gt=0, le=2**63 - 1)


@contextmanager
def open_store(directory: Path) -> Iterator["RecordingStore"]:
    """The first open store owns writes. Concurrent stores can inspect recordings."""
    with connection(directory) as (db, owner):
        store = RecordingStore(db, directory, owner)
        if not owner:
            yield store
            return
        store._finish("interrupted")
        try:
            yield store
        except BaseException:
            # If SQLite itself is unavailable, the next owner retries recovery.
            with suppress(sqlite3.Error):
                store._finish("interrupted")
            raise
        else:
            store._finish("completed")


def _session_row(metadata: SessionMetadata) -> dict[str, object]:
    return {
        **asdict(metadata),
        "session_id": str(metadata.session_id),
        "device_id": str(metadata.device_id),
    }


class RecordingStore:
    """Save each attempt and its metrics as a single transaction."""

    def __init__(self, db: sqlite3.Connection, directory: Path, owner: bool) -> None:
        self._db = db
        self._directory = directory
        self._owner = owner
        self._ceiling: int | None = None
        self._retention: dict[UUID, dict[str, tuple[str, ...]]] = {}

    def _database_bytes(self) -> int:
        # Page count includes the current transaction, even before a WAL checkpoint.
        pages, size = self._db.execute(
            "SELECT page_count, page_size FROM pragma_page_count, pragma_page_size"
        ).fetchone()
        return int(pages) * int(size)

    def limit_growth(self, allowance: int) -> None:
        self._ceiling = self._database_bytes() + allowance

    def _check_growth(self) -> None:
        if self._ceiling is not None and self._database_bytes() > self._ceiling:
            raise OSError("Recording exceeds database growth limit")

    def _before_write(self, required: int) -> None:
        if not self._owner:
            raise RuntimeError("Database already has a writer")
        check_space(self._directory, required)

    def _finish(self, status: str) -> None:
        with self._db:
            self._db.execute(
                "UPDATE sessions SET status=? WHERE status='recording'", (status,)
            )

    def session_status(self, session_id: UUID) -> str:
        row = self._db.execute(
            "SELECT status FROM sessions WHERE session_id=?", (str(session_id),)
        ).fetchone()
        if row is None:
            raise KeyError(session_id)
        return str(row[0])

    def create_session(
        self,
        metadata: SessionMetadata,
        config: dict[str, object],
        *,
        execution: tuple[datetime, ExecutionMetadata] | None = None,
    ) -> None:
        if configuration_hash(config) != metadata.config_hash:
            raise ValueError("Configuration differs from session settings")
        settings = json.dumps(config, allow_nan=False)
        # Only versioned local sessions have a retention policy in their snapshot.
        recording = None
        retention = None
        if "schema_version" in config:
            recording = parse_configuration(settings)
            retention = {
                probe.id: tuple(
                    metric.id
                    for metric in REGISTRY[probe.id].metrics
                    if metric.id in probe.retain
                )
                for probe in recording.probes
            }
        event = None
        if execution is not None:
            occurred, policy = execution
            policy = ExecutionMetadata.model_validate(policy)
            if occurred.utcoffset() != timedelta(0):
                raise ValueError("Execution metadata requires UTC")
            if recording is None or not set(policy.control_targets).issubset(
                target.id for target in recording.targets
            ):
                raise ValueError("Invalid execution control targets")
            event = (
                str(metadata.session_id),
                occurred.isoformat().replace("+00:00", "Z"),
                policy.model_dump_json(),
            )
        self._before_write(len(settings) + (sum(map(len, event)) if event else 0))
        with self._db:
            self._insert_session(metadata)
            self._db.execute(
                "INSERT INTO configuration_snapshots VALUES (?,?)",
                (str(metadata.session_id), settings),
            )
            if event is not None:
                self._db.execute(
                    """INSERT INTO events(session_id, occurred_utc, kind, details_json)
                       VALUES (?, ?, 'execution_metadata', ?)""",
                    event,
                )

            self._check_growth()
        if retention is not None:
            self._retention[metadata.session_id] = retention

    def _insert_session(self, metadata: SessionMetadata) -> None:
        self._db.execute(
            """INSERT INTO sessions
                (session_id,device_id,config_hash,synthetic,os_version,preset_version,schema_version,app_version,status)
                VALUES (:session_id,:device_id,:config_hash,:synthetic,:os_version,:preset_version,:schema_version,:app_version,'recording')""",
            _session_row(metadata),
        )

    def execution_metadata(self, session_id: UUID) -> ExecutionMetadata | None:
        """Return None if the session predates recorded scheduling policy."""
        self.session_status(session_id)
        row = self._db.execute(
            """SELECT details_json FROM events
               WHERE session_id=? AND kind='execution_metadata' LIMIT 1""",
            (str(session_id),),
        ).fetchone()
        return None if row is None else ExecutionMetadata.model_validate_json(row[0])

    def configuration(self, session_id: UUID) -> dict[str, object]:
        row = self._db.execute(
            "SELECT config_json FROM configuration_snapshots WHERE session_id=?",
            (str(session_id),),
        ).fetchone()
        if row is None:
            raise KeyError(session_id)
        config: dict[str, object] = json.loads(row[0])
        return config

    def _check_append(self, observation: Observation) -> None:
        key = str(observation.session.session_id)
        session = self._db.execute(
            "SELECT * FROM sessions WHERE session_id=?", (key,)
        ).fetchone()
        if session is None or dict(session) != {
            **_session_row(observation.session),
            "status": "recording",
        }:
            raise ValueError("Unknown or inconsistent session")
        retention = self._retention.get(observation.session.session_id)
        if retention is not None:
            actual = tuple(metric.id for metric in observation.metrics)
            if actual != retention.get(observation.probe_id):
                raise ValueError("Metrics differ from session retention settings")
        if self._db.execute(
            "SELECT 1 FROM attempts WHERE session_id=? AND sequence>=? LIMIT 1",
            (key, observation.sequence),
        ).fetchone():
            raise ValueError("Expected increasing sequence numbers")
        if observation.retry_of_sequence is not None:
            previous = next(self._read(key, observation.retry_of_sequence), None)
            if previous is None:
                raise ValueError("Missing retry parent")
            observation.validate_retry(previous)

    def save(self, observation: Observation) -> None:
        self.save_batch((observation,))

    def save_batch(self, observations: Sequence[Observation | Suppression]) -> None:
        """Commit a batch together or roll back all its attempts on failure."""
        if not observations:
            return
        self._before_write(len(observations) * MAX_RECORD_BYTES)
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            for observation in observations:
                if isinstance(observation, Suppression):
                    self._suppress(observation)
                else:
                    self._insert(observation)
            self._check_growth()

    def _validate_suppression(
        self, session_id: UUID, details: dict[str, object]
    ) -> None:
        event = _SuppressionDetails.model_validate(details)
        if event.family not in (None, 4, 6):
            raise ValueError("Invalid suppression address family")
        if event.sequence is not None and event.retry_of_sequence is not None:
            raise ValueError("Conflicting suppression references")
        sequence = event.sequence or event.retry_of_sequence
        if sequence is None:
            # Setup work and queue overflow summaries can lack individual rows.
            return
        row = self._db.execute(
            """SELECT probe_id, target_id, family, outcome, start_utc FROM attempts
               WHERE session_id=? AND sequence=?""",
            (str(session_id), sequence),
        ).fetchone()
        # Local probes use the probe ID as their observation target.
        target = event.target_id
        if target is None and event.family is None:
            target = event.probe_id
        if (
            row is None
            or row["probe_id"] != event.probe_id
            or row["target_id"] != target
            or row["family"] != event.family
        ):
            raise ValueError("Missing or mismatched suppression reference")
        if event.sequence is not None:
            if row["outcome"] != Outcome.SKIPPED:
                raise ValueError("Suppression must reference a skipped observation")
        elif row["start_utc"] is None or row["outcome"] in (
            Outcome.SUCCESS,
            Outcome.CANCELLED,
            Outcome.UNSUPPORTED,
        ):
            raise ValueError("Suppressed retry requires a failed attempt")

    def _suppress(self, event: Suppression) -> None:
        key = event.session.session_id
        if self.session_status(key) != "recording":
            raise ValueError("Invalid suppression")
        sample = event.skipped
        if sample:
            if sample.session != event.session or sample.outcome != Outcome.SKIPPED:
                raise ValueError("Expected skipped observation in the same session")
            self._insert(sample)
        details: dict[str, object] = {
            "reason": event.reason,
            "retry_of_sequence": event.retry_of_sequence,
            "probe_id": event.probe_id,
            "target_id": event.target_id,
            "family": event.family,
            "scheduled_ms": event.scheduled_ms,
            "count": event.count,
            "sequence": sample.sequence if sample else None,
        }
        self._validate_suppression(key, details)
        self._db.execute(
            "INSERT INTO events(session_id, occurred_utc, kind, details_json) VALUES (?,?,?,?)",
            (
                str(key),
                event.occurred_utc.isoformat().replace("+00:00", "Z"),
                "suppression",
                json.dumps(details),
            ),
        )

    def _insert(self, observation: Observation) -> None:
        data = json.loads(encode_observation(observation))
        key = str(observation.session.session_id)
        metrics = data.pop("metrics")
        data.pop("session")
        data.update(data.pop("connection"))
        data.update(data.pop("timing"))
        data["session_id"] = key
        data["flags"] = json.dumps(data["flags"])
        # Fixed precision keeps UTC text sortable within the same second.
        data["scheduled_utc"] = observation.timing.scheduled_utc.isoformat(
            timespec="microseconds"
        ).replace("+00:00", "Z")
        self._check_append(observation)
        self._db.execute(
            "INSERT INTO targets VALUES (?,?) ON CONFLICT DO NOTHING",
            (key, data["target_id"]),
        )
        self._db.execute(
            """
            INSERT INTO attempts (
                session_id, sequence, target_id, scheduled_utc, probe_id, probe_version,
                attempt, retry_of_sequence, outcome, last_stage, start_utc, finish_utc,
                duration_ms, lateness_ms, flags, arm, selected_ip, family, interface,
                connection_id, reused, idle_ms
            ) VALUES (
                :session_id, :sequence, :target_id, :scheduled_utc, :probe_id, :probe_version,
                :attempt, :retry_of_sequence, :outcome, :last_stage, :start_utc, :finish_utc,
                :duration_ms, :lateness_ms, :flags, :arm, :selected_ip, :family, :interface,
                :connection_id, :reused, :idle_ms
            )""",
            data,
        )
        self._db.executemany(
            "INSERT INTO metric_values VALUES (?,?,?,?,?,?)",
            [
                (key, observation.sequence, i, m["id"], m["unit"], m["value"])
                for i, m in enumerate(metrics)
            ],
        )

    def observations(self, session_id: UUID) -> Iterator[Observation]:
        """Stream a single session in sequence order while the store is open."""
        return self._read(str(session_id))

    def _read(
        self, key: str, sequence: int | None = None, *, cutoff: int | None = None
    ) -> Iterator[Observation]:
        query = """SELECT s.*, a.*, m.metric_id, m.unit, m.value
            FROM attempts a JOIN sessions s USING(session_id)
            LEFT JOIN metric_values m USING(session_id,sequence)
            WHERE a.session_id=?"""
        args: tuple[object, ...] = (key,)
        if sequence is not None:
            query += " AND a.sequence=?"
            args += (sequence,)
        if cutoff is not None:
            query += " AND a.sequence<=?"
            args += (cutoff,)
        query += " ORDER BY a.sequence,m.position"
        with closing(self._db.execute(query, args)) as cursor:
            for _, group in groupby(cursor, lambda r: r["sequence"]):
                yield _restore(list(group))


def _session_metadata(row: sqlite3.Row) -> dict[str, object]:
    session = {f.name: row[f.name] for f in fields(SessionMetadata)}
    session["synthetic"] = bool(session["synthetic"])
    return session


def _restore(rows: list[sqlite3.Row]) -> Observation:
    """Reassemble the nested record and apply the same checks as JSON input."""
    row = rows[0]
    session = _session_metadata(row)
    timing = {f.name: row[f.name] for f in fields(Timing)}
    timing["flags"] = json.loads(timing["flags"])
    timing["scheduled_utc"] = timing["scheduled_utc"].replace(".000000Z", "Z")
    connection = {f.name: row[f.name] for f in fields(Connection)}
    if connection["reused"] is not None:
        connection["reused"] = bool(connection["reused"])
    record = {
        "session": session,
        "timing": timing,
        "connection": connection,
        "sequence": row["sequence"],
        "probe_id": row["probe_id"],
        "probe_version": row["probe_version"],
        "outcome": row["outcome"],
        "last_stage": row["last_stage"],
        "attempt": row["attempt"],
        "retry_of_sequence": row["retry_of_sequence"],
        "metrics": [
            {"id": r["metric_id"], "unit": r["unit"], "value": r["value"]}
            for r in rows
            if r["metric_id"] is not None
        ],
    }
    return decode_observation(
        json.dumps(record, ensure_ascii=False, separators=(",", ":"))
    )
