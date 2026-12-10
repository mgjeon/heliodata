"""Live progress of the HELIODATA stabilization (2026-12-10), read only from the job logs and the catalogue.

    uv run --locked --no-sync python scripts/stability_progress.py [--every 30]

Each line: stage, done/total, percent, rate over the last refresh, expected finish. Nothing is written.
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

MOVE = Path("H:/heliodata/move-nrt-to-f-20261210")
REHEADER = {"D: 헤더 교체": (Path("H:/heliodata/reheader-D-20261210"), Path("H:/heliodata/reheader-D-list.txt")),
            "F: 헤더 교체": (Path("H:/heliodata/reheader-F-20261210"), Path("H:/heliodata/reheader-F-list.txt"))}
CATALOGUE = Path("E:/raw/manifests/raw-catalog.sqlite3")
DRIVES = {"E:": "f-raw/*", "F:": "f-nrt/*", "D:": "[!f]*"}


def lines(path: Path) -> int:
    if not path.exists():
        return 0
    with open(path, "rb") as stream:
        return sum(chunk.count(b"\n") for chunk in iter(lambda: stream.read(1 << 20), b""))


def stages() -> list[tuple[str, int, int]]:
    out = []
    with closing(sqlite3.connect(CATALOGUE.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
        left = db.execute("SELECT count(*) FROM files WHERE path GLOB 'nrt/*' OR path GLOB 'map/*'").fetchone()[0]
        moved = lines(MOVE / "moved.tsv")
        out.append(("D:→F: 이동", moved, moved + left))
        for label, (folder, listed) in REHEADER.items():
            out.append((label, lines(folder / "done.tsv"), lines(listed)))
        for drive, glob in DRIVES.items():
            total, sha, observed = db.execute(
                "SELECT count(*), count(sha256), count(observed) FROM files WHERE kind='observation' AND status='current' "
                "AND path GLOB ?", (glob,)).fetchone()
            out.append((f"{drive} SHA-256", sha, total))
            out.append((f"{drive} 관측 시각", observed, total))
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--every", type=float, default=30.0)
    args = parser.parse_args()
    before: dict[str, tuple[float, int]] = {}
    while True:
        now = time.time()
        rows = stages()
        os.system("cls" if os.name == "nt" else "clear")
        print(f"HELIODATA 안정화 진행  {datetime.now():%m-%d %H:%M:%S}  (목표: 12/11 오전)\n")
        print(f"{'단계':<14}{'완료/전체':>22}{'%':>7}{'속도(/분)':>11}  예상 완료")
        for label, done, total in rows:
            percent = 100 * done / total if total else 0.0
            rate, eta = "", ""
            if label in before:
                then, earlier = before[label]
                per_minute = (done - earlier) / max((now - then) / 60, 1e-9)
                if per_minute > 0:
                    rate = f"{per_minute:,.0f}"
                    eta = f"{datetime.now() + timedelta(minutes=(total - done) / per_minute):%H:%M}" if done < total else "완료"
            if done >= total and total:
                eta = "완료"
            print(f"{label:<14}{f'{done:,}/{total:,}':>22}{percent:>6.1f}%{rate:>11}  {eta}")
            if label not in before or now - before[label][0] > 600:  # rates over about ten minutes
                before[label] = (now, done)
        time.sleep(args.every)


if __name__ == "__main__":
    raise SystemExit(main())
