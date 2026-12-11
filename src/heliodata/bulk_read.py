"""One bulk read of a raw drive at a time on this PC, whichever project reads: a machine-wide lock per drive, held while a
command runs (or a `with` block in a process that imports heliodata). A second reader of the same drive waits and is told who
holds it. HELIODATA is a library, not a service: there is no HELIODATA session to notify; this lock is the coordination.

A bulk read is more than 100 MB or more than 100 files at once (docs/USAGE.md). The reader keeps it at or below 50 MB/s, and on
D: (a USB hard disk) at most four files open at a time with no bursts of random reads; `throttle` paces a Python reader.

    uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.bulk_read --by PROJECT D: -- python scripts/scan.py
    uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.bulk_read status

    from heliodata.bulk_read import bulk_read
    with bulk_read("D:", by="PROJECT") as pace:
        for path in paths:
            data = path.read_bytes()
            pace(len(data))
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from contextlib import contextmanager

from .collect import LOCKS, one_at_a_time

DRIVES = ("D:", "E:", "F:")
MAX_MB_S = 50.0


def drive_of(text: str) -> str:
    drive = text.strip().upper().rstrip("/\\")[:2]
    if drive not in DRIVES:
        raise ValueError(f"bulk reads are coordinated for {', '.join(DRIVES)}, not {text}")
    return drive


class Throttle:
    """Sleeps so the bytes passed to it average at most `mb_s` since the first call."""

    def __init__(self, mb_s: float = MAX_MB_S, clock=time.monotonic, sleep=time.sleep):
        self.rate, self.clock, self.sleep = min(mb_s, MAX_MB_S) * 1e6, clock, sleep
        self.started, self.bytes = None, 0

    def __call__(self, size: int) -> None:
        now = self.clock()
        if self.started is None:
            self.started = now
        self.bytes += size
        ahead = self.bytes / self.rate - (now - self.started)
        if ahead > 0:
            self.sleep(ahead)


@contextmanager
def bulk_read(drive: str, by: str, mb_s: float = MAX_MB_S, progress=print):
    """Hold the bulk-read lock of `drive` (waiting for another reader to finish) and yield a Throttle."""
    with one_at_a_time(f"bulk-read-{drive_of(drive)[0]}", by, progress):
        yield Throttle(mb_s)


def status() -> dict:
    out = {}
    for drive in DRIVES:
        holder = LOCKS / f"bulk-read-{drive[0]}.holder.json"
        lock = LOCKS / f"bulk-read-{drive[0]}.lock"
        busy = False
        if lock.exists():
            import msvcrt

            with open(lock, "r+b") as stream:
                try:
                    msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    busy = True
        out[drive] = json.loads(holder.read_text(encoding="utf-8")) if busy and holder.exists() else None
    return out


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv[:1] == ["status"]:
        print(json.dumps(status(), indent=1))
        return 0
    command = argv[argv.index("--") + 1:] if "--" in argv else []
    parser = argparse.ArgumentParser(prog="python -m heliodata.bulk_read", description=__doc__.split("\n", 1)[0])
    parser.add_argument("--by", required=True, help="the project reading")
    parser.add_argument("drive", help="D:, E: or F:")
    args = parser.parse_args(argv[:argv.index("--")] if "--" in argv else argv)
    if not command:
        parser.error("give the command to run after --")
    with bulk_read(args.drive, args.by):
        return subprocess.run(command).returncode


if __name__ == "__main__":
    raise SystemExit(main())
