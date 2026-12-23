"""Keep the raw catalogue current from file-system change notifications instead of walking the archive.

User decision 2026-12-09: the catalogue changes only when a file is created, moved or deleted. The former watch walked all
~660,000 files of D:/raw every five minutes; on the D: USB disk that kept the disk busy all the time and stalled the NRT
collectors and the hourly status report.

Watched roots (Windows ReadDirectoryChangesW through watchdog; every data drive holds only raw/, user decision 2026-12-09):

    D:/raw  catalogue paths as they are (sci/, nrt/, map/, series/, ...)
    E:/raw  catalogue paths under f-raw/ (the junction D:/raw/f-raw, requested data)
    F:/raw  catalogue paths under f-nrt/ (the junction D:/raw/f-nrt, new NRT originals and maps, requests too large for E:)

A changed path is applied once it has been quiet for QUIET_SECONDS: a file is (re)described and stored, a vanished path
removes its row and every row below it, a directory that appears (moved in) is walked once. A file already catalogued with
the same size and mtime is never looked at again. Collectors also register what they place (raw_store.put), so a change
the watcher misses while it is down is only one that came from outside the collectors; `catch-up` (a full walk at
background I/O priority) reconciles those, and the watcher runs it by itself only when it was down for longer than
CATCH_UP_AFTER_SECONDS.
"""
from __future__ import annotations

import argparse
import ctypes
import sqlite3
import sys
import threading
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from . import raw_catalog

QUIET_SECONDS = 5.0
FLUSH_SECONDS = 10.0
OVERVIEW_SECONDS = 3600.0  # the overview page aggregates all ~660,000 rows: hourly, in its own thread
HEARTBEAT_SECONDS = 60.0
CATCH_UP_AFTER_SECONDS = 3600.0
# (watched folder, catalogue prefix). D:/raw itself: the junctions f-raw, f-nrt and e-sdo are reparse points the D: watch
# does not follow, so their targets are watched on their own volumes.
ROOTS = ((Path("D:/raw"), ""), (Path("E:/raw"), "f-raw/"), (Path("F:/raw"), "f-nrt/"))
SCHEMA = "CREATE TABLE IF NOT EXISTS watch_state (key TEXT PRIMARY KEY, value REAL)"


def say(line: str) -> None:
    print(datetime.now(UTC).isoformat(timespec="seconds"), line, flush=True)


def background_io() -> None:
    """Lower this process's disk (and CPU) priority to background, so collectors and readers come first."""
    if sys.platform == "win32":
        ctypes.windll.kernel32.SetPriorityClass(ctypes.windll.kernel32.GetCurrentProcess(), 0x00100000)


def catalogue_path(path: Path, roots=ROOTS) -> str | None:
    """Catalogue path of an absolute path under a watched root, None outside the catalogued tops."""
    for folder, prefix in roots:
        try:
            relative = Path(path).relative_to(folder).as_posix()
        except ValueError:
            continue
        if relative in ("", "."):
            return None
        path_text = prefix + relative
        if path_text.split("/", 1)[0] not in raw_catalog.TOPS:
            return None  # manifests/ and other non-archive folders
        if prefix == "" and relative.split("/", 1)[0] in ("f-raw", "f-nrt", "e-sdo"):
            return None  # the junction itself; its target is watched on its own volume
        return path_text
    return None


def apply(changed: set[str], root: Path, db_path: Path | None = None) -> dict:
    """Bring the rows of `changed` catalogue paths in line with the disk: store new or changed files, walk new directories,
    drop vanished paths with everything below them. A file whose size and mtime match its row is left alone, so its SHA-256
    and observation time stay (reading a file raises change notifications too; on 2026-12-10 those re-registrations erased
    the SHA-256 a catalogue enrich had just written)."""
    found, gone = [], []
    for relative in sorted(changed):
        path = root / relative
        try:
            if path.is_file():
                stat = path.stat()
                found.append((relative, stat.st_size, stat.st_mtime))
            elif path.is_dir():
                found.extend(raw_catalog._walk(root, (relative,)))
            else:
                gone.append(relative)
        except OSError:
            continue
    with closing(raw_catalog.connect(db_path or raw_catalog.database(root))) as db, db:
        rows = []
        for relative, size, mtime in found:
            held = db.execute("SELECT bytes, mtime FROM files WHERE path=?", (relative,)).fetchone()
            if held is not None and held[0] == size and held[1] == mtime:
                continue
            row = raw_catalog.describe(root, relative, size, mtime)
            if row is not None:
                rows.append(row)
        if rows:
            db.executemany(f"INSERT OR REPLACE INTO files VALUES ({','.join('?' * 18)})", rows)
        removed = 0
        for relative in gone:
            removed += db.execute("DELETE FROM files WHERE path=? OR path GLOB ?", (relative, relative + "/*")).rowcount
    return {"stored": len(rows), "unchanged": len(found) - len(rows), "removed": removed}


def _state(db_path: Path, key: str, value: float | None = None) -> float | None:
    with closing(sqlite3.connect(db_path, timeout=120)) as db, db:
        db.execute(SCHEMA)
        if value is not None:
            db.execute("INSERT OR REPLACE INTO watch_state VALUES (?,?)", (key, value))
            return value
        row = db.execute("SELECT value FROM watch_state WHERE key=?", (key,)).fetchone()
        return row[0] if row else None


class Pending:
    """Changed catalogue paths and when each last changed; `ready` hands over those quiet for QUIET_SECONDS."""

    def __init__(self, roots=ROOTS, clock=time.monotonic):
        self.roots, self.clock, self.lock, self.paths = roots, clock, threading.Lock(), {}

    def add(self, *absolute: str) -> None:
        for item in absolute:
            relative = catalogue_path(Path(item), self.roots) if item else None
            if relative is not None:
                with self.lock:
                    self.paths[relative] = self.clock()

    def ready(self) -> set[str]:
        now = self.clock()
        with self.lock:
            out = {path for path, when in self.paths.items() if now - when >= QUIET_SECONDS}
            for path in out:
                del self.paths[path]
        return out


def watch(root: Path = raw_catalog.ARCHIVE, roots=ROOTS) -> None:
    from watchdog.events import FileSystemEventHandler
    from watchdog.observers import Observer

    background_io()
    db_path = raw_catalog.database(root)
    raw_catalog.connect(db_path).close()
    pending = Pending(roots)

    class Handler(FileSystemEventHandler):
        def on_any_event(self, event):
            if event.event_type in ("opened", "closed", "closed_no_write"):
                return
            pending.add(event.src_path, getattr(event, "dest_path", "") or "")

    observer = Observer()
    for folder, _ in roots:
        if folder.is_dir():
            observer.schedule(Handler(), str(folder), recursive=True)
            say(f"watching {folder}")
    observer.start()

    last = _state(db_path, "heartbeat")
    if last is None or time.time() - last > CATCH_UP_AFTER_SECONDS:
        say(f"down since {last and datetime.fromtimestamp(last, UTC).isoformat(timespec='seconds')}: catch-up walk")
        say(f"catch-up: {raw_catalog.sync(root, progress=say)}")
    changed_since_overview, next_overview, next_beat, publisher = True, 0.0, 0.0, None
    try:
        while True:
            time.sleep(FLUSH_SECONDS)
            ready = pending.ready()
            if ready:
                try:
                    result = apply(ready, root, db_path)
                    say(f"{len(ready)} changed paths: {result}")
                    changed_since_overview = True
                except (OSError, sqlite3.Error) as exc:
                    say(f"apply failed, retried: {type(exc).__name__}: {exc}")
                    for path in ready:
                        pending.add(str(root / path))
            now = time.monotonic()
            if now >= next_beat:
                try:
                    _state(db_path, "heartbeat", time.time())
                except sqlite3.Error as exc:
                    say(f"heartbeat failed: {exc}")
                next_beat = now + HEARTBEAT_SECONDS
            if changed_since_overview and now >= next_overview and not (publisher and publisher.is_alive()):
                # Its own thread, so a slow aggregation never holds back applying changes.
                publisher = threading.Thread(target=publish, args=(root,), name="overview", daemon=True)
                publisher.start()
                changed_since_overview, next_overview = False, now + OVERVIEW_SECONDS
            if not observer.is_alive():
                raise RuntimeError("file-system watcher stopped")
    finally:
        observer.stop()
        observer.join(10)


def publish(root: Path) -> None:
    """The overview page data and SHA-256 of new files, from the catalogue only (no walk)."""
    from .fits_catalog import index_headers
    from .raw_overview import survey, write

    try:
        write(survey(root, progress=say, pending_tops=[]))
        say(f"daily FITS headers: {index_headers(root, limit=300)}")
        say(f"enrich: {raw_catalog.enrich(root, limit=300, progress=say)}")
    except (OSError, sqlite3.Error) as exc:
        say(f"overview failed: {type(exc).__name__}: {exc}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["watch", "catch-up"])
    parser.add_argument("--root", type=Path, default=raw_catalog.ARCHIVE)
    args = parser.parse_args(argv)
    if args.command == "watch":
        watch(args.root)
    else:
        background_io()
        say(f"catch-up: {raw_catalog.sync(args.root, progress=say)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
