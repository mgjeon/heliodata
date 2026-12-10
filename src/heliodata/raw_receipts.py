"""Rawarchive ledger protocol.

Keep <ledger>.lock in place. On Windows lock one byte at offset zero with
LK_NBLCK, retry for up to timeout, and unlock at the same offset. On POSIX
use flock on the sidecar. Under the lock append UTF-8 JSONL with LF terminators
and fsync before unlock. Preserve failed batches in <ledger>.spool and torn
tails in <ledger>.fragments. Readers pin the committed length under this lock.
"""

import errno
import hashlib
import json
import logging
import os
import socket
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import uuid4

# Matches rawarchive.ledger.MOVES_KNOWN_FRAGMENTS at MERONA e27cca58.
MOVES_KNOWN_FRAGMENTS = (
    (355417, 153596701, 36, "ac7f621261d080a109fca894a93275ec080662d1bc66a910c5cac90fd88ec318"),
)
_logger = logging.getLogger(__name__)
DEFAULT_LOCK_TIMEOUT = 600.0
_BUSY_ERRORS = ({errno.EACCES, errno.EAGAIN, errno.EDEADLK} if os.name == "nt"
                else {errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK})


class ReceiptLockTimeout(TimeoutError):
    pass


class LedgerRollbackError(RuntimeError):
    """An interrupted append may have left some or all of its rows in the ledger."""


class ReceiptBatchSpooled(RuntimeError):
    def __init__(self, ledger, saved, count):
        super().__init__(f"{count} receipt row(s) spooled to {saved}, awaiting ledger merge")
        self.details = {"ledger": str(ledger), "path": str(saved), "rows": count}

    def report(self, evidence, stage):
        journal = evidence / "receipt-spool.jsonl"
        report = {"mode": stage, "status": "failed", "receipt_spool": self.details, "spool_journal": str(journal)}
        event = dict(report, time=datetime.now(UTC).isoformat())
        with journal.open("ab", buffering=0) as stream:
            _write_all(stream, _jsonl([event]))
            _sync(stream)
        return report


def require_ledger(path, saved, count):
    if count and saved != path:
        raise ReceiptBatchSpooled(path, saved, count)


def _wait_for_lock(acquire, path, timeout):
    deadline = time.monotonic() + timeout
    delay = 0.05
    while True:
        try:
            acquire()
            return
        except OSError as exc:
            if exc.errno not in _BUSY_ERRORS:
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ReceiptLockTimeout(f"Timed out after {timeout:g}s waiting for receipt lock: {path}") from exc
            if delay == 0.05:
                _logger.warning("Waiting for receipt lock: %s", path)
            time.sleep(min(delay, remaining))
            delay = min(2 * delay, 1.0)


@contextmanager
def _ledger_lock(path, timeout=DEFAULT_LOCK_TIMEOUT):
    # Keep the sidecar in place so simultaneous openers always lock the same file.
    with path.with_name(path.name + ".lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt

            def acquire():
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)

            def release():
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            def acquire():
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

            def release():
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

        _wait_for_lock(acquire, path, timeout)
        try:
            yield
        finally:
            try:
                release()
            except OSError:
                _logger.warning("Receipt lock release failed before closing %s", path, exc_info=True)


def snapshot_size(path, stream):
    with _ledger_lock(path):
        complete, size = _snapshot_bounds(stream)
        if complete != size:
            raise ValueError(f"Unfinished receipt line at byte {complete}: {path}")
        stream.seek(0)
        return size


def _write_all(stream, data):
    rest = memoryview(data)
    while rest:
        written = stream.write(rest)
        if not written:
            raise OSError(errno.EIO, "Receipt write made no progress")
        rest = rest[written:]


def _sync(stream):
    stream.flush()
    os.fsync(stream.fileno())


def _preserve(path, directory, data, suffix):
    folder = path.with_name(f"{path.name}.{directory}")
    folder.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    saved = folder / f"{stamp}-{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}{suffix}"
    staged = saved.with_suffix(saved.suffix + ".part")
    with staged.open("xb", buffering=0) as stream:
        _write_all(stream, data)
        _sync(stream)
    os.replace(staged, saved)
    return saved


def _snapshot_bounds(stream):
    end = stream.seek(0, os.SEEK_END)
    if not end:
        return 0, 0
    stream.seek(end - 1)
    if stream.read(1) == b"\n":
        return end, end
    boundary = end - 1
    while boundary:
        start = max(0, boundary - 65536)
        stream.seek(start)
        newline = stream.read(boundary - start).rfind(b"\n")
        if newline >= 0:
            return start + newline + 1, end
        boundary = start
    return 0, end


def _preserve_torn_tail(path):
    try:
        stream = path.open("r+b")
    except FileNotFoundError:
        return
    with stream:
        start, end = _snapshot_bounds(stream)
        if start == end:
            return
        stream.seek(start)
        saved = _preserve(path, "fragments", stream.read(), ".bin")
        stream.truncate(start)
        _sync(stream)
        _logger.warning("Preserved torn receipt tail from %s at byte %d in %s", path, start, saved)


def _append_locked(path, payload):
    _preserve_torn_tail(path)
    with path.open("ab", buffering=0) as stream:
        start = stream.seek(0, os.SEEK_END)
        try:
            _write_all(stream, payload)
            _sync(stream)
        except OSError:
            try:
                stream.truncate(start)
                _sync(stream)
            except OSError as rollback:
                try:
                    size = os.fstat(stream.fileno()).st_size
                except OSError:
                    size = "unknown"
                raise LedgerRollbackError(
                    f"Could not roll back receipt append to {path} at byte {start}. "
                    f"Ledger size: {size} bytes. Attempted batch size: {len(payload)} bytes"
                ) from rollback
            raise


def _jsonl(rows):
    return "".join(json.dumps(row) + "\n" for row in rows).encode("utf-8")


def spool_receipts(path, rows):
    """Save a batch without trying the ledger lock."""
    return _preserve(path, "spool", _jsonl(rows), ".jsonl")


def write_receipts(path, rows, *, timeout=DEFAULT_LOCK_TIMEOUT, on_lock_timeout=None):
    """Return the durable ledger or spool path, or the ledger path for an empty batch."""
    payload = _jsonl(rows)
    if not payload:
        return path
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with _ledger_lock(path, timeout):
            _append_locked(path, payload)
    except OSError as exc:
        saved = _preserve(path, "spool", payload, ".jsonl")
        _logger.warning("Spooled receipt batch for %s to %s after append failure: %s", path, saved, exc)
        if on_lock_timeout is not None and isinstance(exc, ReceiptLockTimeout):
            on_lock_timeout()
        return saved
    return path


def receipt_rows(path, blocks, *, allowed_fragments=None):
    """Allow the pinned malformed line, and reject other corruption and unfinished tails."""
    if allowed_fragments is None:
        allowed_fragments = MOVES_KNOWN_FRAGMENTS if path.name == "moves.jsonl" else ()
    allowed_fragments = frozenset(allowed_fragments)
    tail = b""
    line_number = offset = skipped = 0
    try:
        for block in blocks:
            *lines, tail = (tail + block).split(b"\n")
            for line in lines:
                line_number += 1
                length = len(line) + 1
                location = offset
                offset += length
                if not line.strip():
                    continue
                try:
                    row = json.loads(line.decode("utf-8"))
                except (ValueError, RecursionError) as exc:
                    fingerprint = line_number, location, length, hashlib.sha256(line + b"\n").hexdigest()
                    if fingerprint not in allowed_fragments:
                        raise ValueError(f"Unexpected malformed receipt line {line_number} at {location}: {path}") from exc
                    skipped += 1
                    continue
                if not isinstance(row, dict):
                    raise ValueError(f"Unexpected non-object receipt line {line_number} at {location}: {path}")  # noqa: TRY004 (malformed receipt line)
                yield row
        if tail:
            raise ValueError(f"Unfinished receipt line: {path}")
    finally:
        if skipped:
            _logger.warning("Skipped %d known malformed receipt line(s) in %s", skipped, path)
