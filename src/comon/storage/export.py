"""Export one private recording to a new directory, outside the event loop."""

import hashlib
import json
import os
import sqlite3
import sys
from collections.abc import Callable, Generator, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from .. import __version__
from ..interchange import MAX_RECORD_BYTES, encode_observation
from . import RecordingStore, _session_metadata
from ._database import _check_private, _initialize, check_space

MAX_EXPORT_BYTES = 1024**3
MAX_RECORDS = 2_000_000
EXPORT_CHUNK_BYTES = 1024**2
EXCLUSIONS = ["configuration", "markers", "capabilities", "uncommitted_work"]


def _json(data: object) -> bytes:
    raw = json.dumps(
        data, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode()
    if len(raw) > MAX_RECORD_BYTES:
        raise ValueError("JSON record exceeds 64 KiB")
    return raw + b"\n"


@contextmanager
def _snapshot(directory: Path) -> Iterator[sqlite3.Connection]:
    path = directory / "recordings.sqlite3"
    if not path.is_file():
        raise FileNotFoundError(path)
    _check_private(directory)
    _check_private(path)
    uri = path.absolute().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        _initialize(db, directory, owner=False)
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        yield db


def _events(db: sqlite3.Connection, key: str) -> Generator[bytes, None, None]:
    query = """SELECT event_id, occurred_utc, kind, details_json FROM events
               WHERE session_id=? ORDER BY event_id"""
    with closing(db.execute(query, (key,))) as rows:
        for row in rows:
            if len(row["details_json"]) > MAX_RECORD_BYTES:
                raise ValueError("Event details exceed 64 KiB")
            details = json.loads(row["details_json"])
            if not isinstance(details, dict):
                raise TypeError("Expected event details to be a JSON object")
            yield _json(
                {
                    "event_id": row["event_id"],
                    "session_id": key,
                    "occurred_utc": row["occurred_utc"],
                    "kind": row["kind"],
                    "details": details,
                }
            )


class _Output:
    """Bound the combined output and recheck the destination volume as it grows."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.total = 0
        self.checked_until = 0

    def write(self, name: str, records: Iterator[bytes]) -> dict[str, object]:
        digest = hashlib.sha256()
        count = size = 0
        path = self.directory / name
        with path.open("xb") as stream:
            path.chmod(0o600)
            for record in records:
                self.total += len(record)
                if self.total > MAX_EXPORT_BYTES or count >= MAX_RECORDS:
                    raise ValueError("Session export exceeds size limit")
                if self.total > self.checked_until:
                    stream.flush()
                    check_space(self.directory, EXPORT_CHUNK_BYTES)
                    self.checked_until = self.total - len(record) + EXPORT_CHUNK_BYTES
                stream.write(record)
                digest.update(record)
                count += 1
                size += len(record)
        return {"records": count, "bytes": size, "sha256": digest.hexdigest()}


def _export(db: sqlite3.Connection, source: Path, key: str, output: _Output) -> None:
    row = db.execute("SELECT * FROM sessions WHERE session_id=?", (key,)).fetchone()
    if row is None:
        raise KeyError(key)
    session = _session_metadata(row)
    cutoff = db.execute(
        "SELECT COALESCE(MAX(sequence),0) FROM attempts WHERE session_id=?", (key,)
    ).fetchone()[0]
    units: dict[str, str] = {}
    store = RecordingStore(db, source, owner=False)

    def observations() -> Generator[bytes, None, None]:
        for record in store._read(key, cutoff=cutoff):
            for metric in record.metrics:
                if units.setdefault(metric.id, metric.unit) != metric.unit:
                    raise ValueError("Conflicting units for metric")
            yield encode_observation(record).encode() + b"\n"

    with closing(observations()) as samples, closing(_events(db, key)) as events:
        files = {
            "observations.jsonl": output.write("observations.jsonl", samples),
            "events.jsonl": output.write("events.jsonl", events),
        }
    manifest = {
        "format_version": "1.0",
        "privacy": "private",
        "exporter_version": __version__,
        "session": session,
        "status": row["status"],
        "sequence_cutoff": cutoff,
        "units": units,
        "exclusions": EXCLUSIONS,
        "files": files,
    }
    output.write("manifest.json", iter([_json(manifest)]))


def _publish_linux(staged: Path, destination: Path) -> None:
    import ctypes

    rename = ctypes.CDLL(None, use_errno=True).renameat2
    rename.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    at_fdcwd, no_replace = -100, 1
    if rename(
        at_fdcwd,
        os.fsencode(staged),
        at_fdcwd,
        os.fsencode(destination),
        no_replace,
    ):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), destination)


def _publisher() -> Callable[[Path, Path], object]:
    # POSIX rename can replace a directory created during staging. Windows
    # rename refuses by default, and Linux provides an atomic no-replace flag.
    if sys.platform == "linux":
        return _publish_linux
    if sys.platform == "win32":
        return Path.rename
    raise NotImplementedError("Safe recording transfers require Linux or Windows")


def export_session(directory: Path, session_id: UUID, destination: Path) -> None:
    """Stream a single committed snapshot into a new private directory."""
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    if any(p.is_symlink() or p.is_junction() for p in destination.absolute().parents):
        raise ValueError("Export directory must not traverse links")
    publish = _publisher()
    check_space(destination.parent)
    with TemporaryDirectory(dir=destination.parent, prefix=".comon-") as name:
        staged = Path(name)
        with _snapshot(directory) as db:
            _export(db, directory, str(session_id), _Output(staged))
        publish(staged, destination)
