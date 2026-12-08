"""Open and repair disposable lookup databases in the scratch directory."""
import sqlite3
from contextlib import ExitStack, closing, contextmanager

from .locking import waiting_root_lock

OPEN_LOCK_TIMEOUT = 2.0
OPEN_LOCK_POLL_INTERVAL = 0.01


def error_code(error):
    return getattr(error, "sqlite_errorcode", 0) & 0xff


def corrupt(error):
    return error_code(error) in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB)


@contextmanager
def _open_lock(path):
    # Serialize new opens with removal of the database and its sidecars.
    with ExitStack() as stack:
        try:
            stack.enter_context(waiting_root_lock(
                path.parent, path.name, timeout=OPEN_LOCK_TIMEOUT, poll_interval=OPEN_LOCK_POLL_INTERVAL,
            ))
        except RuntimeError as exc:
            raise sqlite3.OperationalError(str(exc)) from exc
        yield


def connect(path, timeout):
    with _open_lock(path):
        return sqlite3.connect(path, timeout=timeout)


def repair(path, timeout):
    """Recheck on a fresh connection before removing a still-corrupt cache."""
    with _open_lock(path):
        if path.exists():
            try:
                with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=timeout)) as db:
                    if db.execute("PRAGMA quick_check").fetchone() == ("ok",):
                        return  # another process already repaired it
            except sqlite3.DatabaseError as exc:
                if not corrupt(exc):
                    raise
            # On Windows, an open database cannot be removed. Leave its
            # sidecars alone if removing the main file fails.
            path.unlink()
        for suffix in ("-wal", "-shm"):
            path.with_name(path.name + suffix).unlink(missing_ok=True)
