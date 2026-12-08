"""Resolve original paths through rawarchive's append-only move receipts.

Relocated state paths are also looked up under their legacy collection owner.
"""
from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from pathlib import Path

from . import lookup_cache, roots

ARCHIVE = Path("D:/raw")
MOVED = {"renamed", "copied, verified, source deleted", "redundant copy deleted"}
VERIFIED_INTAKE = {"copied, verified, source kept", "redundant copy kept"}
RECHECK_SECONDS = 5.0
BUSY_SECONDS = 0.05
SAMPLE_BYTES = 4096
READ_BATCH_BYTES = 1_000_000
READ_BYTES_PER_SECOND = 50_000_000
_local = threading.local()
_memory_lock = threading.RLock()
_state = {"archive": None, "metadata": None, "checked": 0.0, "index": {}, "sources": {}}
_logger = logging.getLogger(__name__)


def key(path) -> str:
    return os.path.normcase(os.path.normpath(str(path)))


def _log(archive):
    return archive / "manifests" / "moves.jsonl"


def _stamp(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def _sample(stream, offset):
    size = min(offset, SAMPLE_BYTES)
    stream.seek(0)
    head = stream.read(size)
    stream.seek(offset - size)
    return head + stream.read(size)


def _resume(stream, stamp, previous):
    if previous is None:
        return 0
    device, inode, size, mtime, offset, sample = previous
    if stamp[:2] != (device, inode) or stamp[2] < size or (stamp[2] == size and stamp[3] != mtime):
        return 0
    return offset if _sample(stream, offset) == sample else 0


def _rows(stream, offset, size):
    stream.seek(offset)
    start = offset
    started = time.monotonic()
    batch_end = start + READ_BATCH_BYTES
    while offset < size:
        if offset >= batch_end:
            delay = started + (offset - start) / READ_BYTES_PER_SECOND - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            batch_end = offset + READ_BATCH_BYTES
        line = stream.readline(size - offset)
        if not line.endswith(b"\n"):
            stream.seek(offset)  # the incomplete tail belongs to the next update
            break
        offset += len(line)
        try:
            row = json.loads(line.decode("utf-8", errors="replace"))
        except (ValueError, RecursionError):
            continue
        if not isinstance(row, dict) or row.get("dry_run"):
            continue
        outcome = row.get("outcome")
        if not isinstance(outcome, str):
            continue
        if not (outcome in MOVED or row.get("phase") == "PHOMAP E3 1"
                and row.get("verified") is True and outcome in VERIFIED_INTAKE):
            continue
        source, target = row.get("source"), row.get("target")
        if not isinstance(source, str) or not isinstance(target, str):
            continue
        try:
            source.encode("utf-8")
            target.encode("utf-8")
        except UnicodeEncodeError:
            continue
        yield key(source), target, source


def _metadata(stream, stamp):
    offset = stream.tell()
    return (*stamp, offset, _sample(stream, offset))


def _index(archive: Path) -> dict[str, str]:
    """In-memory fallback, incrementally maintained while scratch is unavailable."""
    with _memory_lock:
        now = time.monotonic()
        same_owner = _state["archive"] == archive
        if same_owner and now - _state["checked"] < RECHECK_SECONDS:
            return _state["index"]
        previous = _state["metadata"] if same_owner else None
        try:
            stream = _log(archive).open("rb")
        except FileNotFoundError:
            _state.update(archive=archive, metadata=None, checked=now, index={}, sources={})
            return _state["index"]
        with stream:
            stamp = _stamp(os.fstat(stream.fileno()))
            if previous is not None and previous[:4] == stamp:
                _state["checked"] = now
                return _state["index"]
            offset = _resume(stream, stamp, previous)
            index = _state["index"] if offset else {}
            sources = _state["sources"] if offset else {}
            for normalized, target, source in _rows(stream, offset, stamp[2]):
                index[normalized] = target
                sources[normalized] = source
            _state.update(archive=archive, metadata=_metadata(stream, stamp), checked=now,
                          index=index, sources=sources)
            return index


def _previous(db):
    return db.execute("SELECT device,inode,size,mtime,offset,sample FROM progress WHERE id=1").fetchone()


def _refresh(db, log, stamp):
    previous = _previous(db)
    if previous is not None and previous[:4] == stamp:
        return
    try:
        db.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError as exc:
        if previous is not None and lookup_cache.error_code(exc) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return  # WAL readers can use the last committed generation
        raise
    with db:
        # Another writer may have advanced the index before this transaction began.
        previous = _previous(db)
        with log.open("rb") as stream:
            stamp = _stamp(os.fstat(stream.fileno()))
            if previous is not None and previous[:4] == stamp:
                return
            offset = _resume(stream, stamp, previous)
            if not offset:
                db.execute("DELETE FROM moves")
            db.executemany("INSERT OR REPLACE INTO moves VALUES (?,?,?)", _rows(stream, offset, stamp[2]))
            db.execute("INSERT OR REPLACE INTO progress VALUES (1,?,?,?,?,?,?)", _metadata(stream, stamp))


def _connect(archive):
    db = lookup_cache.connect(roots.lookup_cache_path("raw-moves-v1", archive), BUSY_SECONDS)
    try:
        if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            db.execute("PRAGMA journal_mode=WAL")
        # A reader opening during an update does not need a schema write.
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='progress'").fetchone() is None:
            db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS moves (key TEXT PRIMARY KEY, target TEXT, source TEXT) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS progress (
                    id INTEGER PRIMARY KEY, device INTEGER, inode INTEGER,
                    size INTEGER, mtime INTEGER, offset INTEGER, sample BLOB
                );
                COMMIT;
            """)
        return db
    except BaseException:
        db.close()
        raise


def _database(archive):
    owner = (os.getpid(), key(os.path.abspath(archive)))
    now = time.monotonic()
    if getattr(_local, "owner", None) != owner:
        if getattr(_local, "db", None) is not None:
            _local.db.close()
        _local.owner, _local.checked, _local.db, _local.warned = owner, -float("inf"), None, False
    if now - _local.checked < RECHECK_SECONDS:
        return _local.db
    _local.checked = now
    log = _log(archive)
    try:
        stamp = _stamp(log.stat())
    except FileNotFoundError:
        _discard_database()
        return None
    if _local.db is None:
        _local.db = _connect(archive)
    _refresh(_local.db, log, stamp)
    return _local.db


def _discard_database():
    if _local.db is not None:
        _local.db.close()
        _local.db = None


def _query(archive, read):
    for attempt in range(2):
        try:
            db = _database(archive)
            if db is None:
                break
            # Pin one generation for a chain or folder query.
            db.execute("BEGIN")
            try:
                result = read(db, None, None)
            finally:
                db.rollback()
            _local.warned = False
            return result
        except (OSError, sqlite3.Error) as error:
            _discard_database()
            if attempt == 0:
                # Reopen once after any database or filesystem error. Repair
                # the cache first when SQLite specifically reports corruption.
                _local.checked = -float("inf")
                try:
                    if lookup_cache.corrupt(error):
                        lookup_cache.repair(roots.lookup_cache_path("raw-moves-v1", archive), BUSY_SECONDS)
                except (OSError, sqlite3.Error) as repair_error:
                    error = repair_error
                else:
                    continue
            _local.checked = time.monotonic()
            if not _local.warned:
                _logger.warning("Raw move cache unavailable for %s, using the in-memory index (%s)", archive, error)
                _local.warned = True
    with _memory_lock:
        return read(None, _index(archive), _state["sources"])


def _find(path, archive, db, index):
    def lookup(normalized):
        if db is None:
            return index.get(normalized)
        row = db.execute("SELECT target FROM moves WHERE key=?", (normalized,)).fetchone()
        return row[0] if row else None

    target = lookup(key(path))
    if target is None:
        # A relocated state path was logged under its former collection owner.
        from .data_roots import legacy
        old = legacy(path)
        target = lookup(key(old)) if old is not None else None
    if target is None:
        return None
    for _ in range(16):
        later = lookup(key(target))
        if later is None:
            break
        target = later
    target = Path(target)
    return target if Path(os.path.abspath(target)).is_relative_to(Path(os.path.abspath(archive))) else None


def moved(path, archive: Path | None = None) -> Path | None:
    """Follow recorded relocations of an original to its last place inside the archive."""
    archive = Path(archive or ARCHIVE)
    return _query(archive, lambda db, index, _: _find(path, archive, db, index))


def current(path) -> str:
    """Resolve an original's move history and the current state-root alias."""
    found = moved(path)
    if found is not None:
        return str(found)
    from .data_roots import resolve
    return str(resolve(path))


def _prefixes(folder) -> tuple[str, ...]:
    from .data_roots import legacy
    old = legacy(folder)
    return tuple(key(f).rstrip(os.sep) + os.sep for f in ([folder] + ([old] if old is not None else [])))


def _recorded_sources(db, sources, prefixes):
    if db is None:
        return ((normalized, source) for normalized, source in sources.items() if normalized.startswith(prefixes))
    found = {}
    for prefix in prefixes:
        stop = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        found.update(db.execute("SELECT key,source FROM moves WHERE key>=? AND key<?", (prefix, stop)))
    return found.items()


def _folder_moves(folder, archive, matches):
    prefixes = _prefixes(folder)

    def read(db, index, sources):
        return [(normalized, source, _find(source, archive, db, index))
                for normalized, source in _recorded_sources(db, sources, prefixes)
                if matches(normalized, source)]

    return _query(archive, read)


def moved_from(folder, archive: Path | None = None) -> list[Path]:
    """The archive locations of every original moved out of the folder."""
    return sorted(last for _, _, last in _folder_moves(folder, Path(archive or ARCHIVE), lambda *_: True)
                  if last is not None)


def held(folder, pattern: str = "*", archive: Path | None = None) -> list[Path]:
    """List matching retained originals by their recorded paths, including legacy collection paths.

    Open each through current(). Keeping the recorded paths preserves the names
    under which products derived from those originals were filed.
    """
    import fnmatch

    folder = Path(folder)
    found = {key(path): path for path in folder.rglob(pattern) if path.is_file()} if folder.is_dir() else {}
    def missing(normalized, source):
        return normalized not in found and fnmatch.fnmatch(Path(source).name, pattern)

    for normalized, source, last in _folder_moves(folder, Path(archive or ARCHIVE), missing):
        if last is not None and last.is_file():
            found[normalized] = Path(source)
    return sorted(found.values(), key=key)
