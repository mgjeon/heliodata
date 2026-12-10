"""Maintenance of the shared NRT queue while its collectors are stopped (T09 rollout, PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md).

* ``backup``: a consistent copy through the SQLite backup API, checked with ``PRAGMA integrity_check``.
* ``migrate``: install the count tables and triggers once, from a single process, verified before it commits.

Every step that writes holds the queue alone for its whole duration (``exclusive``):

1. every collector's product lock (``manifests/operations/nrt-queue/<product>.lock``), so a running collector is
   reported and one started meanwhile exits at its own lock;
2. no other open handle on the queue, its ``-wal`` or its ``-shm`` file. Windows refuses a handle without sharing
   while any other is open, so this also finds a connection that never ran SQL, a read-only or rollback-journal
   reader, and the viewer's or the hourly report's snapshot, which leaves no ``-wal`` file behind to look for;
3. an EXCLUSIVE SQLite lock (``locking_mode=EXCLUSIVE``) kept until the step ends: a connection opened between 2 and 3
   cannot read or write until then, and one that read in that gap makes 3 fail.
"""
import hashlib
import os
import sqlite3
import time
from contextlib import ExitStack, closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from . import nrt_queue_metrics
from .nrt_queue import (
    RootMissing,
    RootRefused,
    checked_root,
    queue_path,
    refused_location,
)

COLLECTORS = ('phi', 'eui', 'euvi', 'hmi', 'aia', 'hmimap', 'gong', 'adapt')  # heliodata.nrt_products.PRODUCTS


class MaintenanceError(Exception):
    exit_code = 1


class QueueMissing(MaintenanceError):
    exit_code = 2


class QueueOpen(MaintenanceError):
    exit_code = 3


def open_files(path):
    """The queue's WAL and shared-memory files that exist now (a read-only reader leaves them behind when it closes)."""
    path = Path(path)
    return [str(extra) for extra in (path.with_name(path.name+'-wal'), path.with_name(path.name+'-shm')) if extra.exists()]


def existing(root):
    """The queue of the checked NRT root `root` (normalized; E:, legacy spellings and missing roots refused)."""
    try:
        root = checked_root(root, new=True)
    except RootMissing as exc:
        raise QueueMissing(str(exc)) from None
    except RootRefused as exc:
        raise MaintenanceError(str(exc)) from None
    path = queue_path(root)
    for written in queue_files(path):
        refused = refused_location(written)
        if refused:
            raise MaintenanceError(f'{written} resolves to {refused} (a junction or link below the NRT root), which '
                                   'holds only the AISFM training data and checkpoint copy; nothing was written')
    if not path.is_file():
        raise QueueMissing(f'Existing NRT queue is missing: {path}')
    return path


def queue_files(path):
    """Every file a maintenance step opens for writing or locking: the queue, its -wal, -shm and -journal, and the
    collector locks beside it. refused_location resolves each through its nearest existing ancestor, so a queue
    folder (or a file) that is a junction or link to a refused drive is refused although the NRT root is not."""
    path = Path(path)
    return ([path]+[path.with_name(path.name+suffix) for suffix in ('-wal', '-shm', '-journal')]
            + [path.parent/(product+'.lock') for product in COLLECTORS])


def _reader(path):
    """A query-only connection for read-only steps."""
    db = sqlite3.connect(path, timeout=10)
    db.execute('PRAGMA query_only=ON')
    return closing(db)


def busy_files(path):
    """The queue files another handle holds open now (Windows sharing check; elsewhere the WAL files that remain)."""
    files = [Path(path)]+[Path(extra) for extra in open_files(path)]
    if os.name != 'nt':
        return [str(extra) for extra in files[1:]]
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.CreateFileW.restype = wintypes.HANDLE
    kernel.CreateFileW.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                                   wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    invalid = wintypes.HANDLE(-1).value
    busy = []
    for file in files:
        # GENERIC_READ with no sharing, OPEN_EXISTING: refused (ERROR_SHARING_VIOLATION) while any other handle is open.
        handle = kernel.CreateFileW(str(file), 0x80000000, 0, None, 3, 0x80, None)
        if handle in (invalid, None):
            if ctypes.get_last_error() != 2:  # a file removed meanwhile is not open
                busy.append(str(file))
        else:
            kernel.CloseHandle(handle)
    return busy


def _collector_locks(root, stack):
    """Hold every existing collector lock (none is created); QueueOpen names the collectors still running."""
    import msvcrt

    running = []
    for product in COLLECTORS:
        lock = Path(root)/'manifests/operations/nrt-queue'/(product+'.lock')
        try:
            handle = stack.enter_context(lock.open('r+b'))
        except FileNotFoundError:
            continue
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            running.append(product)
            continue

        def release(handle=handle):
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        stack.callback(release)
    if running:
        raise QueueOpen(f'NRT collectors are still running: {", ".join(running)}; disable and stop their scheduled '
                        'tasks first (PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md)')


@contextmanager
def exclusive(root):
    """Yield a connection that holds the queue of `root` alone until the block ends (see the module docstring)."""
    path = existing(root)
    with ExitStack() as stack:
        _collector_locks(path.parents[3], stack)
        busy = busy_files(path)
        if busy:
            raise QueueOpen(f'Other NRT queue connections are still open ({", ".join(busy)}); stop the collectors, '
                            'the viewer and the hourly report first')
        db = stack.enter_context(closing(sqlite3.connect(path, timeout=0, isolation_level=None)))
        try:
            db.execute('PRAGMA locking_mode=EXCLUSIVE')
            db.execute('BEGIN EXCLUSIVE')  # kept after COMMIT in exclusive locking mode
            db.execute('SELECT count(*) FROM sqlite_master').fetchone()
            db.execute('COMMIT')
        except sqlite3.OperationalError as exc:
            raise QueueOpen(f'The NRT queue could not be locked exclusively ({exc}); another connection opened it '
                            'meanwhile') from None
        yield db


def _counts(db):
    return dict(items=db.execute('SELECT count(*) FROM items').fetchone()[0],
                scopes=db.execute('SELECT count(*) FROM scopes').fetchone()[0])


def _destination(destination):
    destination = Path(os.path.abspath(os.fspath(destination)))
    refused = refused_location(destination)
    if refused:
        raise MaintenanceError(f'{destination} is on {refused}, which holds only the AISFM training data and checkpoint '
                               'copy; choose C: tmp/ or F:')
    return destination


def backup(root, destination, *, allow_open=False):
    """Copy the queue into a new file under `destination` and check the copy; a summary with its SHA-256.

    The copy is taken while holding the queue alone, unless `allow_open`: the backup API still copies one
    consistent snapshot then, and the summary says it was not exclusive."""
    path = existing(root)
    destination = _destination(destination)
    with ExitStack() as stack:
        source = stack.enter_context(_reader(path) if allow_open else exclusive(path.parents[3]))
        destination.mkdir(parents=True, exist_ok=True)
        target = destination/f'queue-{datetime.now(UTC):%Y%m%dT%H%M%SZ}.sqlite3'
        if target.exists():
            raise MaintenanceError(f'Backup already exists: {target}')
        started = time.perf_counter()
        with closing(sqlite3.connect(target)) as copy:
            source.backup(copy)
            integrity = [row[0] for row in copy.execute('PRAGMA integrity_check')]
            counts = _counts(copy)
            source_counts = _counts(source)
    if integrity != ['ok'] or counts != source_counts:
        raise MaintenanceError(f'Backup check failed for {target}: integrity {integrity}, counts {counts} != {source_counts}')
    with target.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    return dict(queue=str(path), backup=str(target), bytes=target.stat().st_size, sha256=digest, integrity='ok',
                exclusive=not allow_open, seconds=round(time.perf_counter()-started, 3), **counts)


def migrate(root, *, dry_run=False):
    """Install queue counts and triggers (no-op when present), holding the queue alone; with `dry_run` only read.

    The counts are compared with the items and scopes inside the migration's transaction, so a mismatch commits nothing."""
    path = existing(root)
    if dry_run:
        with _reader(path) as db:
            present = nrt_queue_metrics.has_counts(db)
            counts = _counts(db)
        return dict(queue=str(path), sqlite=sqlite3.sqlite_version, already_migrated=present, dry_run=True,
                    would_migrate=not present, open_files=busy_files(path), **counts)
    with exclusive(path.parents[3]) as db:
        present = nrt_queue_metrics.has_counts(db)
        counts = _counts(db)
        started = time.perf_counter()
        try:
            nrt_queue_metrics.initialize(db)
        except nrt_queue_metrics.CountsMismatch as exc:
            raise MaintenanceError(f'Migration not committed: {exc}') from None
        if present:
            try:
                nrt_queue_metrics.verify(db)  # an earlier migration's counts must still match
            except nrt_queue_metrics.CountsMismatch as exc:
                raise MaintenanceError(f'Installed counts disagree; nothing was changed: {exc}') from None
        seconds = round(time.perf_counter()-started, 3)
        total = db.execute('SELECT coalesce(sum(count), 0) FROM queue_item_counts').fetchone()[0]
    return dict(queue=str(path), sqlite=sqlite3.sqlite_version, already_migrated=present, dry_run=False,
                migrated=not present, seconds=seconds, counted_items=total, **counts)
