"""Private SQLite files, writer ownership and schema upgrades."""

import errno
import os
import shutil
import sqlite3
import sys
from collections.abc import Iterator
from contextlib import closing, contextmanager
from importlib.resources import files
from pathlib import Path
from tempfile import mkstemp

_APPLICATION_ID = 0x434F4D4E  # COMN


def _check_private(path: Path) -> None:
    if path.is_symlink():
        raise ValueError("Recording paths must not be symbolic links")
    if sys.platform == "win32":
        return  # Windows uses inherited access controls, not Unix owner IDs.
    if os.name == "posix":
        info = path.stat()
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise PermissionError("Use an owner-only recording directory and file")


def _private_file(path: Path) -> None:
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        if not path.is_file():
            raise ValueError("Expected a regular database file")
    else:
        os.close(fd)
    _check_private(path)


def reserve_bytes(total: int) -> int:
    """Keep 512 MiB or 5% of the volume free, whichever is larger."""
    return max(512 * 1024**2, (total + 19) // 20)


def check_space(directory: Path, required: int = 0) -> None:
    usage = shutil.disk_usage(directory)
    reserve = reserve_bytes(usage.total)
    if usage.free - required <= reserve:
        raise OSError(errno.ENOSPC, "Recording would use reserved disk space")


def _backup(db: sqlite3.Connection, directory: Path) -> None:
    check_space(directory, (directory / "recordings.sqlite3").stat().st_size)
    fd, name = mkstemp(dir=directory, prefix="recordings-v1-", suffix=".tmp")
    os.close(fd)
    temporary = Path(name)
    try:
        with closing(sqlite3.connect(temporary)) as copy:
            db.backup(copy)
            if (
                copy.execute("PRAGMA integrity_check").fetchall() != [("ok",)]
                or copy.execute("PRAGMA foreign_key_check").fetchone() is not None
                or copy.execute("PRAGMA application_id").fetchone()
                != (_APPLICATION_ID,)
                or copy.execute("PRAGMA user_version").fetchone() != (1,)
            ):
                raise ValueError("Recording backup failed verification")
        backup = temporary.with_suffix(".sqlite3")
        # Only the directory owner can publish backups. A previous run may
        # have used this same temporary name before renaming its file.
        if backup.exists() or backup.is_symlink():
            raise FileExistsError(backup)
        temporary.rename(backup)
    finally:
        temporary.unlink(missing_ok=True)


def _initialize(db: sqlite3.Connection, directory: Path, owner: bool) -> None:
    db.execute("PRAGMA foreign_keys = ON")
    db.execute("PRAGMA trusted_schema = OFF")
    app_id = db.execute("PRAGMA application_id").fetchone()[0]
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if app_id == _APPLICATION_ID and version == 2:
        return
    if not owner:
        raise RuntimeError("Database is already being initialized")
    if app_id == _APPLICATION_ID and version == 1:
        _backup(db, directory)
    elif (
        not app_id
        and not version
        and not db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone()
    ):
        check_space(directory)
        db.executescript(
            files(__package__).joinpath("001_initial.sql").read_text(encoding="utf-8")
        )
    else:
        raise ValueError("Expected a supported CoMon recording database")
    db.executescript(
        files(__package__)
        .joinpath("002_session_status.sql")
        .read_text(encoding="utf-8")
    )


def prepare_directory(directory: Path) -> None:
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    _check_private(directory)


@contextmanager
def connection(directory: Path) -> Iterator[tuple[sqlite3.Connection, bool]]:
    prepare_directory(directory)
    path = directory / "recordings.sqlite3"
    lock_path = directory / "writer.lock"
    _private_file(path)
    _private_file(lock_path)
    # A separate SQLite reservation survives commits on the recording database.
    # The OS releases it even when the process exits without running cleanup.
    with closing(sqlite3.connect(lock_path, timeout=0)) as lock:
        try:
            lock.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                raise
            owner = False
        else:
            owner = True
        with closing(sqlite3.connect(path, timeout=1)) as db:
            if not owner:
                db.execute("PRAGMA query_only = ON")
            _initialize(db, directory, owner)
            # Offline copies keep their original status, even for a live snapshot.
            if db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='import_manifest'"
            ).fetchone():
                db.execute("PRAGMA query_only = ON")
                owner = False
            # A snapshot held by an exporter must not block the next commit.
            if owner and db.execute("PRAGMA journal_mode = WAL").fetchone()[0] != "wal":
                raise RuntimeError("Recording requires SQLite write-ahead logging")
            if owner:
                # Spread checkpoint I/O over smaller commits. A pinned snapshot
                # can still keep the WAL growing until its reader releases it.
                db.execute("PRAGMA wal_autocheckpoint = 128")
            db.row_factory = sqlite3.Row
            yield db, owner
