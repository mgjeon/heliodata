"""Carry out a plan made by plan.py, one file at a time, gently enough to share a disk with live collectors.

A run can be repeated: a step whose source is gone and whose target exists counts as already done. Each step's source is re-hashed and must still match the planned SHA-256; then rawarchive.move.adopt renames or copies it into place and
writes the receipt. A copy runs at a bounded rate. During the quiet minutes of each hour (by default :00-:10, when hourly NRT jobs run)
no step starts. Redundant copies are deleted only with `delete_redundant`, and only once the target holds the verified bytes.
"""
from __future__ import annotations

import time
from datetime import UTC, datetime
from pathlib import Path

from .ledger import MOVES_KNOWN_FRAGMENTS, LedgerRollbackError, read_rows
from .move import adopt, write_receipts


def wait_outside(quiet: tuple[int, int], clock=datetime.now, sleep=time.sleep) -> None:
    start, stop = quiet
    while start <= clock().minute < stop:
        sleep(30)


def disk_queue(disk: str) -> float | None:
    """Current queue length of a Windows physical disk named like "3 D:" or ending in "D:" (PerfDisk counters); None when unreadable."""
    import subprocess

    command = ("Get-CimInstance Win32_PerfFormattedData_PerfDisk_PhysicalDisk | Where-Object { $_.Name -like '*" + disk + "' } | "
               "Select-Object -First 1 -ExpandProperty CurrentDiskQueueLength")
    try:
        output = subprocess.run(["powershell", "-NoProfile", "-Command", command], capture_output=True, text=True, timeout=30).stdout
        return float(output.strip().splitlines()[-1])
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return None


def wait_for_disk(busy, sleep=None, samples: int = 3) -> None:
    """Wait until `busy()` is False for `samples` readings in a row, a few seconds apart (a single quiet reading is often a gap)."""
    sleep = sleep or time.sleep
    calm = 0
    while calm < samples:
        if busy():
            calm = 0
            sleep(30)
        else:
            calm += 1
            if calm < samples:
                sleep(2)


def _receipted(receipts: Path) -> set[str]:
    return {row["source"] for row in read_rows(receipts, include_spool=True, allowed_fragments=MOVES_KNOWN_FRAGMENTS)}


def apply(plan: dict, receipts: Path, actions: set[str], rate_bytes: float | None, delete_redundant: bool = False,
          quiet: tuple[int, int] = (0, 10), progress=print, limit: int | None = None, trust_renames: bool = False,
          batch: int = 1, batch_seconds: float = 60.0, busy=None, check_every: int = 200, variants: bool = False) -> dict:
    """With `batch` > 1 receipts are held and appended together every `batch` steps or `batch_seconds`, and before the quiet minutes,
    so processes that re-read the receipt log when it changes do so rarely. A run cut off in between leaves moved files without
    receipts; the next run finds them (source gone, target present, no receipt) and records them as recovered renames.
    With `busy` (a callable, e.g. the disk queue above a limit), the run waits before its first step and every `check_every` steps
    until the disk has been calm for a few readings."""
    tally: dict[str, int] = {}
    done = 0
    pending: list[dict] = []
    flushed = time.monotonic()
    known = _receipted(receipts)

    def flush():
        nonlocal flushed
        try:
            write_receipts(receipts, pending)
        except LedgerRollbackError:
            pending.clear()  # The final flush must not retry a possibly committed batch.
            raise
        pending.clear()
        flushed = time.monotonic()

    def count(outcome):
        tally[outcome] = tally.get(outcome, 0) + 1

    try:
        for step in plan["steps"]:
            if step["action"] not in actions:
                continue
            if limit is not None and done >= limit:
                break
            source, target = Path(step["from"]), Path(step["target"])
            if not source.exists():
                if not target.exists():
                    count("source missing")
                elif str(source) in known:
                    count("already done")
                else:
                    pending.append({"time": datetime.now(UTC).isoformat(timespec="seconds"), "source": str(source),
                                    "target": str(target), "sha256": step["sha256"], "outcome": "renamed", "dry_run": False,
                                    "verified": False, "note": "receipt recovered: moved by a run cut off before writing it"})
                    count("renamed (receipt recovered)")
                continue
            if pending and quiet[0] <= datetime.now().minute < quiet[1]:
                flush()
            wait_outside(quiet)
            if busy is not None and done % check_every == 0:
                if pending:
                    flush()
                wait_for_disk(busy)
                wait_outside(quiet)
            # With delete_redundant a source whose target already holds its verified bytes is itself a redundant copy and is deleted.
            row = adopt(source, target, None, step["sha256"], delete_redundant=delete_redundant, rate_bytes=rate_bytes,
                        trust_rename=trust_renames, variant_on_conflict=variants)
            pending.append(row)
            count(row["outcome"])
            if delete_redundant and row["outcome"] in {"renamed", "copied, verified, source deleted", "redundant copy kept"}:
                for other in step["redundant"]:
                    if Path(other).exists():
                        extra = adopt(Path(other), target, None, step["sha256"], delete_redundant=True)
                        pending.append(extra)
                        count(extra["outcome"])
            done += 1
            if len(pending) >= batch or time.monotonic() - flushed >= batch_seconds:
                flush()
            if done % 200 == 0:
                progress(f"{datetime.now():%H:%M:%S} {done} steps {tally}")
    finally:
        flush()
    return tally
