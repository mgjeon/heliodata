"""Fill the SHA-256 of the NRT originals and maps moved from D:/raw/{nrt,map} to F:/raw from the move's own record.

scripts/move_nrt_to_f.py moved 148,157 files on 2026-12-10 and wrote, per file, the SHA-256 of the F: copy it had verified
against the D: read (H:/heliodata/move-nrt-to-f-20261210/moved.tsv); for files whose header was replaced on F:
afterwards, the SHA-256 after replacement from that job's journal (when its before value equals the move's). The catalogue watcher (heliodata.raw_watch) was down
during the first run, so the old nrt/ and map/ rows stayed until it walked the folders again at 15:37 KST; it then dropped
those rows and registered the F: files as new f-nrt/ rows without SHA-256. This writes the recorded SHA-256 into an f-nrt/
row whose SHA-256 is empty and whose size equals the recorded size; a row with another SHA-256 or size is only reported.
Before writing, --check N files picked across the list are hashed again on F: and must all match.

    python scripts/repath_moved_nrt.py [--check 300] [--apply]   (without --apply: counts only)
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sqlite3
import sys
from collections import Counter
from contextlib import closing
from pathlib import Path

F = Path("F:/raw")
CATALOGUE = Path("E:/raw/manifests/raw-catalog.sqlite3")
MOVED = Path("H:/heliodata/move-nrt-to-f-20261210/moved.tsv")
# The F: header replacement (scripts/reheader_jsoc.py, 13:57-14:40 KST) rewrote 8,156 of the moved HMI NRT files after the
# move; its journal holds each file's SHA-256 before and after, and the length did not change.
REHEADER = Path("H:/heliodata/reheader-F-20261210/journal.jsonl")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        while chunk := stream.read(8 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", type=int, default=300)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    moved = {row[0]: (int(row[1]), row[2]) for row in csv.reader(open(MOVED, encoding="utf-8"), delimiter="\t")}
    for line in open(REHEADER, encoding="utf-8"):
        entry = json.loads(line)
        relative = entry["file"].replace("\\", "/").removeprefix("D:/raw/f-nrt/")
        if relative in moved:
            size, digest = moved[relative]
            if digest != entry["sha256_before"]:
                print(f"reheader before differs from the move: {relative}")
                return 1
            moved[relative] = (size, entry["sha256_after"])
    keys = sorted(moved)
    sample = keys[:: max(1, len(keys) // args.check)] if args.check else []
    bad = [k for k in sample if sha256(F / k) != moved[k][1]]
    print(f"re-hashed {len(sample)} on F:, {len(bad)} differ")
    if bad:
        print("\n".join(bad[:20]))
        return 1
    outcome: Counter = Counter()
    with closing(sqlite3.connect(CATALOGUE, timeout=120)) as db:
        updates = []
        for relative, (size, digest) in moved.items():
            row = db.execute("SELECT bytes, sha256 FROM files WHERE path=?", ("f-nrt/" + relative,)).fetchone()
            if row is None:
                outcome["no f-nrt row"] += 1
            elif row[0] != size:
                outcome["other size"] += 1
            elif row[1] is None:
                outcome["filled"] += 1
                updates.append((digest, "f-nrt/" + relative))
            elif row[1] == digest:
                outcome["already same"] += 1
            else:
                outcome["other SHA-256"] += 1
                print(f"other SHA-256: f-nrt/{relative}")
        if args.apply and updates:
            with db:
                db.executemany("UPDATE files SET sha256=? WHERE path=? AND sha256 IS NULL", updates)
    print(f"{len(moved)} moved: {dict(outcome)}{'' if args.apply else ' (counts only; --apply to write)'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
