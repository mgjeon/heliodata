"""Shared JSONL receipt ledger for rawarchive and PHOMAP writers."""

from __future__ import annotations

import errno
import hashlib
import io
import json
import logging
import os
import socket
import time
from collections import Counter
from collections.abc import Iterable, Iterator
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import BinaryIO
from uuid import uuid4

_logger = logging.getLogger(__name__)
_LOCK_TIMEOUT = 600.0
_BLOCK_SIZE = 64 * 1024
_STALE_PART_SECONDS = 3600

# PHOMAP M7 q3b preflight verified this damaged moves.jsonl line and its byte range.
MOVES_KNOWN_FRAGMENTS = (
    (355417, 153596701, 36, "ac7f621261d080a109fca894a93275ec080662d1bc66a910c5cac90fd88ec318"),
)


class LedgerRollbackError(RuntimeError):
    """An interrupted append may have left some or all of its rows in the ledger."""


def _sidecar(path: Path, suffix: str) -> Path:
    return path.with_name(path.name + suffix)


@contextmanager
def _append_lock(path: Path, timeout: float) -> Iterator[None]:
    if os.name == "nt":
        import msvcrt

        lock_region = msvcrt.locking
        acquire, release = msvcrt.LK_NBLCK, msvcrt.LK_UNLCK
        argument = (1,)
        busy_errors = {errno.EACCES, errno.EAGAIN, errno.EDEADLK}
    else:
        import fcntl

        lock_region = fcntl.flock
        acquire, release = fcntl.LOCK_EX | fcntl.LOCK_NB, fcntl.LOCK_UN
        argument = ()
        busy_errors = {errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK}

    deadline = time.monotonic() + timeout
    delay = 0.05
    with _sidecar(path, ".lock").open("a+b") as lock:
        lock.seek(0)
        while True:
            try:
                lock_region(lock.fileno(), acquire, *argument)
                break
            except OSError as exc:
                if exc.errno not in busy_errors:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"Timed out acquiring receipt ledger lock: {path}") from exc
                time.sleep(min(delay, remaining))
                delay = min(delay * 2, 1.0)
        try:
            yield
        finally:
            try:
                lock.seek(0)
                lock_region(lock.fileno(), release, *argument)
            except OSError:
                # Closing the handle releases the lock even if explicit unlock fails.
                _logger.warning("Could not explicitly unlock receipt ledger %s", path, exc_info=True)


def _encode_rows(rows: Iterable[dict]) -> bytes:
    return "".join(json.dumps(row) + "\n" for row in rows).encode("utf-8")


def _write_all(stream: BinaryIO, payload: bytes) -> None:
    pending = memoryview(payload)
    while pending:
        count = stream.write(pending)
        if not count:
            raise OSError(errno.EIO, "Receipt write made no progress")
        pending = pending[count:]


def _sync(stream: BinaryIO) -> None:
    stream.flush()
    os.fsync(stream.fileno())


def _save_sidecar(directory: Path, extension: str, payload: bytes) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    name = f"{stamp}-{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"
    destination = directory / (name + extension)
    temporary = destination.with_suffix(extension + ".part")
    with temporary.open("xb", buffering=0) as stream:
        _write_all(stream, payload)
        _sync(stream)
    os.replace(temporary, destination)
    return destination


def _after_last_lf(stream: BinaryIO, stop: int) -> int:
    while stop > 0:
        start = max(0, stop - _BLOCK_SIZE)
        stream.seek(start)
        found = stream.read(stop - start).rfind(b"\n")
        if found >= 0:
            return start + found + 1
        stop = start
    return 0


def _snapshot_bounds(stream: BinaryIO) -> tuple[int, int]:
    """Return the end of the recoverable prefix and the physical file size under lock."""
    end = stream.seek(0, os.SEEK_END)
    if end:
        stream.seek(end - 1)
        if stream.read(1) != b"\n":
            return _after_last_lf(stream, end - 1), end
    return end, end


def _repair_tail(path: Path) -> None:
    try:
        stream = path.open("r+b")
    except FileNotFoundError:
        return
    with stream:
        start, end = _snapshot_bounds(stream)
        if start == end:
            return
        stream.seek(start)
        fragment = _save_sidecar(_sidecar(path, ".fragments"), ".bin", stream.read())
        stream.truncate(start)
        _sync(stream)
        _logger.warning("Preserved unfinished receipt tail from %s at byte %d in %s", path, start, fragment)


def _append_payload(path: Path, payload: bytes) -> None:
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


def append_rows(path: str | Path, rows: Iterable[dict], timeout: float = _LOCK_TIMEOUT) -> Path:
    """Append a batch and return its durable location, or return path for an empty batch."""
    path = Path(path)
    payload = _encode_rows(rows)
    if not payload:
        return path
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with _append_lock(path, timeout):
            _repair_tail(path)
            _append_payload(path, payload)
    except OSError as exc:
        spool = _save_sidecar(_sidecar(path, ".spool"), ".jsonl", payload)
        _logger.warning("Could not append receipts to %s (%s). Saved batch in %s", path, exc, spool)
        return spool
    return path


def _spool_files(path: Path) -> list[Path]:
    return sorted(_sidecar(path, ".spool").glob("*.jsonl"))


def _parse_rows(path: Path, lines: Iterable[bytes], allowed_fragments=frozenset()) -> Iterator[dict]:
    offset = 0
    for line_number, line in enumerate(lines, 1):
        start = offset
        offset += len(line)
        if not line.endswith(b"\n"):
            raise ValueError(f"Unfinished receipt line {line_number} at byte {start}: {path}")
        if not line.strip():
            continue
        try:
            row = json.loads(line.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            location = f"line {line_number} at byte {start}: {path}"
            if (line_number, start, len(line), hashlib.sha256(line).hexdigest()) not in allowed_fragments:
                raise ValueError(f"Malformed receipt {location}") from exc
            _logger.warning("Skipped known malformed receipt %s", location)
            continue
        if not isinstance(row, dict):
            raise ValueError(f"Non-object receipt line {line_number} at byte {start}: {path}")  # noqa: TRY004
        yield row


def _snapshot_lines(path: Path, stream: BinaryIO, complete: int, physical: int) -> Iterator[bytes]:
    remaining = complete
    while remaining:
        line = stream.readline(remaining)
        if not line:
            raise ValueError(f"Receipt ledger shortened during snapshot read at byte {complete - remaining}: {path}")
        remaining -= len(line)
        yield line
    if physical != complete:
        yield b""  # The parser reports the physical line number and start of the detected torn tail.


def read_rows(
    ledger: str | Path,
    include_spool: bool = False,
    allowed_fragments: Iterable[tuple[int, int, int, str]] = (),
    timeout: float = _LOCK_TIMEOUT,
) -> Iterator[dict]:
    """Stream a fixed ledger prefix and optionally read its captured spool batches."""
    path = Path(ledger)
    if not path.parent.exists():
        return
    with ExitStack() as opened:
        with _append_lock(path, timeout):
            try:
                stream = opened.enter_context(path.open("rb"))
            except FileNotFoundError:
                stream = None
            if stream is not None:
                complete, physical = _snapshot_bounds(stream)
                stream.seek(0)
            spools = [(spool, spool.read_bytes()) for spool in _spool_files(path)] if include_spool else []
        # Writer rollback and torn-tail repair can only truncate at or beyond complete.
        if stream is not None:
            yield from _parse_rows(path, _snapshot_lines(path, stream, complete, physical), frozenset(allowed_fragments))
        for spool, payload in spools:
            yield from _parse_rows(spool, io.BytesIO(payload))


def _recorded_time(row: dict) -> datetime | None:
    value = row.get("time")
    if value is None:  # Historical receipts did not always carry a time.
        return None
    recorded = datetime.fromisoformat(value)
    if recorded.tzinfo is None:
        raise ValueError(f"Receipt time needs a UTC offset: {value}")
    return recorded


def prefer_receipt(candidate: dict, previous: dict) -> bool:
    """Prefer the newer time when known, breaking ties in favor of the later file row."""
    new_time, old_time = _recorded_time(candidate), _recorded_time(previous)
    return new_time is None or old_time is None or new_time >= old_time


def _spool_row_key(row: dict) -> str:
    return json.dumps({key: value for key, value in row.items() if key not in {"merged_from_spool", "merged_late"}}, sort_keys=True)


def merge_spool(path: str | Path) -> int:
    """Merge pending batches in filename order and remove each after a durable append."""
    path = Path(path)
    if not path.parent.exists():
        return 0
    merged = 0
    with _append_lock(path, _LOCK_TIMEOUT):
        _repair_tail(path)
        for part in _sidecar(path, ".spool").glob("*.jsonl.part"):
            try:
                modified = part.stat().st_mtime
            except FileNotFoundError:  # A lock-free writer just published it.
                continue
            if time.time() - modified > _STALE_PART_SECONDS:
                _logger.warning("Unpublished receipt spool file older than one hour: %s", part)
        spools = _spool_files(path)
        if not spools:
            return 0
        committed = {spool.name: Counter() for spool in spools}
        last_row = None
        if path.exists():
            with path.open("rb") as stream:
                for row in _parse_rows(path, stream, frozenset(MOVES_KNOWN_FRAGMENTS)):
                    source = row.get("merged_from_spool")
                    if isinstance(source, str) and source in committed:
                        committed[source][_spool_row_key(row)] += 1
                    else:
                        last_row = row
        last_time = _recorded_time(last_row) if last_row is not None else None
        for spool in spools:
            rows = []
            early = 0
            with spool.open("rb") as stream:
                for row in _parse_rows(spool, stream):
                    key = _spool_row_key(row)
                    if committed[spool.name][key]:
                        committed[spool.name][key] -= 1
                        continue
                    row["merged_from_spool"] = spool.name
                    recorded = _recorded_time(row)
                    if last_time is not None and recorded is not None and recorded < last_time:
                        row["merged_late"] = True
                        early += 1
                    rows.append(row)
            # Even a fully replayed batch must be durable before removing the spool.
            _append_payload(path, _encode_rows(rows))
            spool.unlink()
            merged += len(rows)
            if early:
                _logger.warning("Merged %d receipt row(s) older than the ledger's last recorded time from %s", early, spool)
    return merged
