"""Move the old NRT originals and maps from D:/raw/{nrt,map} to F:/raw/{nrt,map} (catalogue f-nrt/...), then drop F:/hot.

User decision 2026-12-09/10: F: holds NRT (new NRT already lands there through D:/raw/f-nrt); docs/STABILITY.md (d).
Per file under D:/raw/<top>:
- its SHA-256 is read from D: (at most --mbps), the only D: read;
- the copy F:/hot/<top>/<rel> made on 2026-12-09 (copied.tsv holds its SHA-256) is renamed into F:/raw when it matches, else
  the file is copied from D: (same rate) and checked;
- a file already at F:/raw/<top>/<rel> with the same SHA-256 counts as moved; with other bytes it is left on D: and listed
  in conflicts.tsv;
- after the F: copy matches, the D: file is deleted and a receipt ("copied, verified, source deleted") is appended to
  D:/raw/manifests/moves.jsonl, so collectors that recorded the D: path find the F: one.
Rerunnable: a file already moved is gone from D: and is not seen again.

    python scripts/move_nrt_to_f.py --out H:/heliodata/move-nrt-to-f-20261210 [--limit N] [--mbps 50]
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from heliodata.raw_receipts import write_receipts

D, F, HOT = Path("D:/raw"), Path("F:/raw"), Path("F:/hot")
LEDGER = D / "manifests" / "moves.jsonl"
TOPS = ("nrt", "map")


class Rate:
    def __init__(self, mbps: float):
        self.rate, self.start, self.done = mbps * 1e6, time.perf_counter(), 0

    def took(self, size: int) -> None:
        self.done += size
        wait = self.done / self.rate - (time.perf_counter() - self.start)
        if wait > 0:
            time.sleep(wait)


def sha256(path: Path, rate: Rate | None = None) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        while chunk := stream.read(8 << 20):
            digest.update(chunk)
            if rate:
                rate.took(len(chunk))
    return digest.hexdigest()


def copy(source: Path, target: Path, rate: Rate) -> str:
    digest = hashlib.sha256()
    partial = target.with_name(target.name + ".part")
    target.parent.mkdir(parents=True, exist_ok=True)
    with open(source, "rb") as reader, open(partial, "wb") as writer:
        while chunk := reader.read(8 << 20):
            writer.write(chunk)
            digest.update(chunk)
            rate.took(len(chunk))
    os.replace(partial, target)
    os.utime(target, ns=(source.stat().st_atime_ns, source.stat().st_mtime_ns))
    return digest.hexdigest()


BATCH = 200


def finish(batch: list, write) -> None:
    """Receipts first (one append to the shared ledger per batch), then the D: deletions, then the log rows."""
    if not batch:
        return
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    write_receipts(LEDGER, [{"time": stamp, "source": str(source), "target": str(D / "f-nrt" / relative), "sha256": digest,
                             "outcome": "copied, verified, source deleted", "dry_run": False}
                            for source, relative, _, digest, _ in batch])
    for source, relative, size, digest, how in batch:
        os.remove(source)
        write.writerow((relative, size, digest, how))
    batch.clear()


def hot_index() -> dict[str, tuple[int, str]]:
    log = HOT / ".move-20261209" / "copied.tsv"
    if not log.exists():
        return {}
    return {row[0]: (int(row[1]), row[3]) for row in csv.reader(open(log, encoding="utf-8"), delimiter="\t") if len(row) >= 4}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--mbps", type=float, default=1000.0)  # the 50 MB/s cap is lifted while stabilizing (user, 2026-12-10)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    rate, hot, moved, started = Rate(args.mbps), hot_index(), 0, time.monotonic()
    log = open(args.out / "moved.tsv", "a", newline="", encoding="utf-8")
    conflicts = open(args.out / "conflicts.tsv", "a", newline="", encoding="utf-8")
    write, clash = csv.writer(log, delimiter="\t"), csv.writer(conflicts, delimiter="\t")
    batch: list = []
    for top in TOPS:
        for folder, _, names in os.walk(D / top):
            for name in sorted(names):
                if args.limit is not None and moved >= args.limit:
                    break
                source = Path(folder, name)
                if name.endswith((".part", ".tmp")):
                    continue
                relative = source.relative_to(D).as_posix()
                target, staged = F / relative, HOT / relative
                size = source.stat().st_size
                # One D: read per file: the copy hashes what it reads; the F: copy is then hashed on its own (SSD).
                if target.exists() or staged.exists() and hot.get(relative, (None,))[0] == size:
                    digest = sha256(source, rate)
                    if target.exists():
                        if target.stat().st_size != size or sha256(target) != digest:
                            clash.writerow((relative, size, digest))
                            continue
                        how = "already on F:"
                    elif hot[relative][1] == digest and sha256(staged) == digest:
                        target.parent.mkdir(parents=True, exist_ok=True)
                        os.replace(staged, target)
                        how = "renamed from F:/hot"
                    else:
                        if copy(source, target, Rate(10_000)) != digest:
                            target.unlink()
                            clash.writerow((relative, size, digest, "copy mismatch"))
                            continue
                        how = "copied from D:"
                else:
                    digest = copy(source, target, rate)
                    if sha256(target) != digest:
                        target.unlink()
                        clash.writerow((relative, size, digest, "copy mismatch"))
                        continue
                    how = "copied from D:"
                batch.append((source, relative, size, digest, how))
                moved += 1
                if len(batch) >= BATCH:
                    finish(batch, write)
                if moved % 1000 == 0:
                    log.flush()
                    print(f"{moved} moved, {rate.done / 1e9:.1f} GB read, {time.monotonic() - started:.0f} s", flush=True)
    finish(batch, write)
    log.close()
    conflicts.close()
    print(f"done: {moved} moved, {rate.done / 1e9:.1f} GB read, {time.monotonic() - started:.0f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
