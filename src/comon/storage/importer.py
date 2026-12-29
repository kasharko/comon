"""Validate a private session bundle and publish an offline SQLite copy."""

import hashlib
import json
import os
import sqlite3
import stat
from collections.abc import Iterator
from dataclasses import fields
from datetime import datetime
from itertools import batched
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import BinaryIO, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from .._json import unique_object
from ..configuration import ExecutionMetadata
from ..interchange import (
    MAX_RECORD_BYTES,
    _check_version,
    _validate_metadata,
    decode_observation,
)
from ..observations import SessionMetadata
from . import RecordingStore
from ._database import check_space, connection
from .export import EXCLUSIONS, MAX_EXPORT_BYTES, MAX_RECORDS, _publisher

_FILES = {"observations.jsonl", "events.jsonl"}
_MAX_ID = 2**63 - 1


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)


class _File(_Strict):
    records: int = Field(ge=0, le=MAX_RECORDS)
    bytes: int = Field(ge=0, le=MAX_EXPORT_BYTES)
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class _Manifest(_Strict):
    format_version: Literal["1.0"]
    privacy: Literal["private"]
    exporter_version: str = Field(min_length=1)
    session: SessionMetadata
    status: Literal["recording", "completed", "interrupted", "unknown"]
    sequence_cutoff: int = Field(ge=0, le=_MAX_ID)
    units: dict[str, str]
    exclusions: list[str]
    files: dict[str, _File]


class _Event(_Strict):
    event_id: int = Field(gt=0, le=_MAX_ID)
    session_id: str
    occurred_utc: str = Field(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?Z$")
    kind: str = Field(min_length=1)
    details: dict[str, object]


def _open(path: Path) -> BinaryIO:
    if path.is_symlink() or path.is_junction() or not path.is_file():
        raise ValueError("Expected regular recording files")
    fd = os.open(
        path,
        os.O_RDONLY
        | getattr(os, "O_BINARY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0),
    )
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError("Expected a regular file")
    return os.fdopen(fd, "rb")


def _parse(text: str) -> dict[str, object]:
    try:
        data = json.loads(text, object_pairs_hook=unique_object)
    except RecursionError:
        raise ValueError("Excessive JSON nesting") from None
    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object")  # noqa: TRY004 - invalid JSON document
    return data


def _manifest(source: Path) -> _Manifest:
    expected = _FILES | {"manifest.json"}
    for path in source.iterdir():
        if path.name not in expected:
            raise ValueError("Unexpected recording file")
        expected.remove(path.name)
    if expected:
        raise ValueError("Missing recording file")
    with _open(source / "manifest.json") as stream:
        raw = stream.read(MAX_RECORD_BYTES + 2)
    if len(raw.removesuffix(b"\n")) > MAX_RECORD_BYTES:
        raise ValueError("Manifest exceeds 64 KiB")
    text = raw.decode()
    data = _parse(text)
    if data.get("format_version") != "1.0":
        raise ValueError("Unsupported recording format. Expected 1.0")
    _check_version(data)
    manifest = _Manifest.model_validate_json(text, extra="forbid")
    _validate_metadata(manifest.session)
    session = data["session"]
    if not isinstance(session, dict) or set(session) != {
        f.name for f in fields(SessionMetadata)
    }:
        raise ValueError("Incomplete session metadata")
    if set(manifest.files) != _FILES or manifest.exclusions != EXCLUSIONS:
        raise ValueError("Invalid manifest inventory")
    if len(raw) + sum(f.bytes for f in manifest.files.values()) > MAX_EXPORT_BYTES:
        raise ValueError("Recording exceeds size limit")
    return manifest


def _lines(path: Path, expected: _File) -> Iterator[str]:
    digest = hashlib.sha256()
    size = 0
    with _open(path) as stream:
        if os.fstat(stream.fileno()).st_size != expected.bytes:
            raise ValueError("File size mismatch")
        for _ in range(expected.records):
            raw = stream.readline(MAX_RECORD_BYTES + 2)
            size += len(raw)
            if (
                size > expected.bytes
                or len(raw) > MAX_RECORD_BYTES + 1
                or not raw.endswith(b"\n")
            ):
                raise ValueError("Missing or oversized JSON line")
            digest.update(raw)
            yield raw[:-1].decode()
        if (
            stream.read(1)
            or size != expected.bytes
            or digest.hexdigest() != expected.sha256
        ):
            raise ValueError("Record count or SHA-256 mismatch")


def _restore(
    source: Path, directory: Path, db: sqlite3.Connection, manifest: _Manifest
) -> None:
    store = RecordingStore(db, directory, owner=True)
    with db:
        store._insert_session(manifest.session)
    units: dict[str, str] = {}
    retention: dict[str, tuple[str, ...]] = {}
    last = 0
    lines = _lines(source / "observations.jsonl", manifest.files["observations.jsonl"])
    for batch in batched(lines, 32):
        samples = [decode_observation(line) for line in batch]
        for sample in samples:
            if (
                sample.session != manifest.session
                or not last < sample.sequence <= manifest.sequence_cutoff
            ):
                raise ValueError("Inconsistent observation session or sequence")
            retained = tuple(metric.id for metric in sample.metrics)
            if retention.setdefault(sample.probe_id, retained) != retained:
                raise ValueError("Metric retention changed during the session")
            last = sample.sequence
            for metric in sample.metrics:
                units[metric.id] = metric.unit
        store.save_batch(samples)
    if last != manifest.sequence_cutoff or units != manifest.units:
        raise ValueError("Incorrect sequence cutoff or units")
    last = 0
    has_execution = False
    lines = _lines(source / "events.jsonl", manifest.files["events.jsonl"])
    for batch in batched(lines, 32):
        check_space(directory, len(batch) * MAX_RECORD_BYTES)
        with db:
            for line in batch:
                event = _Event.model_validate(_parse(line))
                datetime.fromisoformat(event.occurred_utc)
                if (
                    event.session_id != str(manifest.session.session_id)
                    or event.event_id <= last
                ):
                    raise ValueError("Inconsistent event session or ID")
                last = event.event_id
                if event.kind == "suppression":
                    store._validate_suppression(
                        manifest.session.session_id, event.details
                    )
                elif event.kind == "execution_metadata":
                    if has_execution:
                        raise ValueError("Duplicate execution metadata")
                    ExecutionMetadata.model_validate(event.details)
                    has_execution = True
                db.execute(
                    "INSERT INTO events VALUES (?,?,?,?,?)",
                    (
                        last,
                        event.session_id,
                        event.occurred_utc,
                        event.kind,
                        json.dumps(event.details, allow_nan=False, ensure_ascii=False),
                    ),
                )
    with db:
        db.execute(
            "UPDATE sessions SET status=? WHERE session_id=?",
            (manifest.status, str(manifest.session.session_id)),
        )
        db.execute("CREATE TABLE import_manifest (manifest_json TEXT NOT NULL)")
        db.execute(
            "INSERT INTO import_manifest VALUES (?)", (manifest.model_dump_json(),)
        )


def import_session(source: Path, destination: Path) -> UUID:
    """Rebuild a snapshot in a new private directory outside the event loop."""
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    for path in (source.absolute(), destination.parent.absolute()):
        if any(p.is_symlink() or p.is_junction() for p in (path, *path.parents)):
            raise ValueError("Recording paths must not traverse links")
    if destination.parent.samefile(source):
        raise ValueError("Choose a destination outside the export directory")
    publish = _publisher()
    manifest = _manifest(source)
    check_space(destination.parent, sum(f.bytes for f in manifest.files.values()))
    with TemporaryDirectory(dir=destination.parent, prefix=".comon-import-") as name:
        staged = Path(name)
        with connection(staged) as (db, owner):
            if not owner:
                raise RuntimeError("Import database is busy")
            _restore(source, staged, db, manifest)
        publish(staged, destination)
    return manifest.session.session_id
