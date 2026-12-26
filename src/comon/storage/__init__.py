"""One synchronous connection to a private, application-owned database."""

import json
import os
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import asdict, fields
from importlib.resources import files
from itertools import groupby
from pathlib import Path
from uuid import UUID

from ..interchange import decode_observation, encode_observation
from ..observations import Connection, Observation, SessionMetadata, configuration_hash
from ..timing import Timing

_APPLICATION_ID = 0x434F4D4E  # COMN


def _check_private(path: Path) -> None:
    if path.is_symlink():
        raise ValueError("Recording paths must not be symbolic links")
    if os.name == "posix":
        info = path.stat()
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise PermissionError("Use an owner-only recording directory and file")


def _initialize(db: sqlite3.Connection) -> None:
    db.execute("PRAGMA foreign_keys = ON")
    db.execute("PRAGMA trusted_schema = OFF")
    app_id = db.execute("PRAGMA application_id").fetchone()[0]
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if app_id == _APPLICATION_ID and version == 1:
        return
    if (
        app_id
        or version
        or db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone()
    ):
        raise ValueError("Expected a CoMon recording database with schema 1")
    migration = files(__package__).joinpath("001_initial.sql")
    db.executescript(migration.read_text(encoding="utf-8"))


@contextmanager
def open_store(directory: Path) -> Iterator["RecordingStore"]:
    """Open trusted local state on its owning thread, outside the event loop."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    _check_private(directory)
    path = directory / "recordings.sqlite3"
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        if not path.is_file():
            raise ValueError("Expected a regular database file")
    else:
        os.close(fd)
    _check_private(path)
    with closing(sqlite3.connect(path, timeout=1)) as db:
        _initialize(db)
        db.row_factory = sqlite3.Row
        yield RecordingStore(db)


def _session_row(metadata: SessionMetadata) -> dict[str, object]:
    return {
        **asdict(metadata),
        "session_id": str(metadata.session_id),
        "device_id": str(metadata.device_id),
    }


class RecordingStore:
    """Save each attempt and its metrics as a single transaction."""

    def __init__(self, db: sqlite3.Connection) -> None:
        self._db = db

    def create_session(
        self, metadata: SessionMetadata, config: dict[str, object]
    ) -> None:
        if configuration_hash(config) != metadata.config_hash:
            raise ValueError("Configuration differs from session settings")
        with self._db:
            self._db.execute(
                """INSERT INTO sessions
                (session_id,device_id,config_hash,synthetic,os_version,preset_version,schema_version,app_version)
                VALUES (:session_id,:device_id,:config_hash,:synthetic,:os_version,:preset_version,:schema_version,:app_version)""",
                _session_row(metadata),
            )
            self._db.execute(
                "INSERT INTO configuration_snapshots VALUES (?,?)",
                (str(metadata.session_id), json.dumps(config, allow_nan=False)),
            )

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
        if session is None or dict(session) != _session_row(observation.session):
            raise ValueError("Unknown or inconsistent session")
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

    def save_batch(self, observations: Sequence[Observation]) -> None:
        """Commit a batch together or roll back all its attempts on failure."""
        if not observations:
            return
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            for observation in observations:
                self._insert(observation)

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

    def _read(self, key: str, sequence: int | None = None) -> Iterator[Observation]:
        query = """SELECT s.*, a.*, m.metric_id, m.unit, m.value
            FROM attempts a JOIN sessions s USING(session_id)
            LEFT JOIN metric_values m USING(session_id,sequence)
            WHERE a.session_id=?"""
        args: tuple[object, ...] = (key,)
        if sequence is not None:
            query += " AND a.sequence=?"
            args += (sequence,)
        query += " ORDER BY a.sequence,m.position"
        with closing(self._db.execute(query, args)) as cursor:
            for _, group in groupby(cursor, lambda r: r["sequence"]):
                yield _restore(list(group))


def _restore(rows: list[sqlite3.Row]) -> Observation:
    """Reassemble the nested record and apply the same checks as JSON input."""
    row = rows[0]
    session = {f.name: row[f.name] for f in fields(SessionMetadata)}
    session["synthetic"] = bool(session["synthetic"])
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
