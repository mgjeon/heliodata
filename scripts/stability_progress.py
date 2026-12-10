"""Overall progress and expected finish of the HELIODATA stabilization (2026-12-10), for a terminal.

    uv run --locked --no-sync python scripts/stability_progress.py [--every 30]

The overall percent weighs each part by its expected hours (WEIGHTS). Measured parts are read from the job logs and the
catalogue; the rest from H:/heliodata/stability-manual.json ({"part": fraction}), which the main session updates. The
expected finish extrapolates the overall rate of about the last half hour. Nothing else is written.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from collections import deque
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

MOVE = Path("H:/heliodata/move-nrt-to-f-20261210")
MANUAL = Path("H:/heliodata/stability-manual.json")
CATALOGUE = Path("E:/raw/manifests/raw-catalog.sqlite3")
# Expected hours of each part; the measured ones first.
WEIGHTS = {"move": 7.0, "reheader-D": 7.0, "reheader-F": 0.5, "catalogue-F": 0.5, "catalogue-D": 1.0,
           "cleanup": 2.0, "reconcile": 1.0}


def lines(path: Path) -> int:
    if not path.exists():
        return 0
    with open(path, "rb") as stream:
        return sum(chunk.count(b"\n") for chunk in iter(lambda: stream.read(1 << 20), b""))


def fraction(done: int, total: int) -> float:
    return min(1.0, done / total) if total else 0.0


def parts() -> dict[str, float]:
    out = {name: 0.0 for name in WEIGHTS}
    if MANUAL.exists():
        out.update({k: float(v) for k, v in json.loads(MANUAL.read_text(encoding="utf-8")).items() if k in out})
    with closing(sqlite3.connect(CATALOGUE.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
        left = db.execute("SELECT count(*) FROM files WHERE path GLOB 'nrt/*' OR path GLOB 'map/*'").fetchone()[0]
        moved = lines(MOVE / "moved.tsv")
        out["move"] = max(out["move"], fraction(moved, moved + left))
        for drive, folder in (("D", "reheader-D-20261210"), ("F", "reheader-F-20261210")):
            listed = lines(Path(f"H:/heliodata/reheader-{drive}-list.txt"))
            out[f"reheader-{drive}"] = max(out[f"reheader-{drive}"], fraction(lines(Path("H:/heliodata") / folder / "done.tsv"), listed))
        total, sha = db.execute("SELECT count(*), count(sha256) FROM files WHERE kind='observation' AND status='current' "
                                "AND path GLOB 'f-nrt/*'").fetchone()
        out["catalogue-F"] = max(out["catalogue-F"], fraction(sha, total))
    return out


def overall(state: dict[str, float]) -> float:
    return sum(WEIGHTS[name] * state[name] for name in WEIGHTS) / sum(WEIGHTS.values())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--every", type=float, default=30.0)
    args = parser.parse_args()
    history: deque[tuple[float, float]] = deque()
    while True:
        now = time.time()
        try:
            value = overall(parts())
        except (OSError, sqlite3.Error, ValueError) as exc:
            print(f"읽기 실패, 다시 시도: {exc}")
            time.sleep(args.every)
            continue
        history.append((now, value))
        while len(history) > 2 and now - history[0][0] > 1800:
            history.popleft()
        then, earlier = history[0]
        rate = (value - earlier) / (now - then) if now > then else 0.0
        if value >= 1.0:
            finish = "완료"
        elif rate > 0:
            finish = f"{datetime.now() + timedelta(seconds=(1.0 - value) / rate):%m-%d %H:%M}"
        else:
            finish = "계산 중"
        os.system("cls" if os.name == "nt" else "clear")
        print(f"\n  HELIODATA 안정화\n\n  전체 진행률   {value * 100:5.1f} %\n  예상 완료     {finish}\n\n"
              f"  ({datetime.now():%H:%M:%S} 갱신, 목표 12/11 오전)")
        time.sleep(args.every)


if __name__ == "__main__":
    raise SystemExit(main())
