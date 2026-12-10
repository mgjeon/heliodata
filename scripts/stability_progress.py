"""Overall progress and expected finish of the HELIODATA stabilization (2026-12-10), for a terminal.

    uv run --locked --no-sync python scripts/stability_progress.py [--every 30]

The overall percent weighs each part by its expected hours (WEIGHTS). Measured parts are read from the job logs and the
catalogue; the rest from H:/heliodata/stability-manual.json ({"part": fraction}), which the main session updates. The
expected finish adds the hours left along the D: critical path. Nothing else is written.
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
WEIGHTS = {"move": 7.0, "reheader-D": 4.5, "reheader-F": 0.5, "catalogue-F": 0.5, "catalogue-D": 1.0,
           "cleanup": 2.0, "reconcile": 1.0}
# The D: disk is the critical path: these run one after another there; the F: parts and the code cleanup run beside them.
CRITICAL = ("reheader-D", "catalogue-D", "reconcile")
D_READ_MB_S = 45.0  # measured D: read rate of the move on 2026-12-10
# The D: header replacement's hours left come from its own rate over the last RATE_WINDOW seconds (AIA files wait on JSOC,
# HMI files do not, so the rate changes along the list); WEIGHTS only until two readings exist.
RATE_WINDOW = 1800.0


def lines(path: Path) -> int:
    if not path.exists():
        return 0
    with open(path, "rb") as stream:
        return sum(chunk.count(b"\n") for chunk in iter(lambda: stream.read(1 << 20), b""))


def fraction(done: int, total: int) -> float:
    return min(1.0, done / total) if total else 0.0


def parts() -> dict[str, float]:
    out: dict[str, float] = {name: 0.0 for name in WEIGHTS}
    if MANUAL.exists():
        out.update({k: float(v) for k, v in json.loads(MANUAL.read_text(encoding="utf-8")).items() if k in out})
    with closing(sqlite3.connect(CATALOGUE.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
        left, left_bytes = db.execute("SELECT count(*), coalesce(sum(bytes), 0) FROM files "
                                      "WHERE path GLOB 'nrt/*' OR path GLOB 'map/*'").fetchone()
        out["move_hours_left"] = left_bytes / (D_READ_MB_S * 1e6) / 3600
        moved = lines(MOVE / "moved.tsv")
        out["move"] = max(out["move"], fraction(moved, moved + left))
        for drive, folder in (("D", "reheader-D-20261210"), ("F", "reheader-F-20261210")):
            listed = lines(Path(f"H:/heliodata/reheader-{drive}-list.txt"))
            done = lines(Path("H:/heliodata") / folder / "done.tsv")
            out[f"reheader-{drive}"] = max(out[f"reheader-{drive}"], fraction(done, listed))
            out[f"reheader-{drive}-left"] = max(0, listed - done)
        total, sha = db.execute("SELECT count(*), count(sha256) FROM files WHERE kind='observation' AND status='current' "
                                "AND path GLOB 'f-nrt/*'").fetchone()
        out["catalogue-F"] = max(out["catalogue-F"], fraction(sha, total))
    return out


def hours_left(state: dict[str, float], per_hour: float | None = None) -> float:
    """Hours along the D: critical path: the move's bytes at the measured rate, the D: header replacement's files at its
    measured rate (per_hour files), then the remaining share of the rest."""
    hours = state.get("move_hours_left", 0.0) + sum(WEIGHTS[name] * (1 - state[name]) for name in CRITICAL)
    if per_hour:
        hours += state["reheader-D-left"] / per_hour - WEIGHTS["reheader-D"] * (1 - state["reheader-D"])
    return hours


def overall(state: dict[str, float]) -> float:
    return sum(WEIGHTS[name] * state[name] for name in WEIGHTS) / sum(WEIGHTS.values())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--every", type=float, default=30.0)
    args = parser.parse_args()
    seen: deque[tuple[float, float]] = deque()
    while True:
        now = time.time()
        try:
            state = parts()
            seen.append((now, state["reheader-D-left"]))
            while now - seen[0][0] > RATE_WINDOW:
                seen.popleft()
            span, gone = now - seen[0][0], seen[0][1] - seen[-1][1]
            per_hour = gone / span * 3600 if span > 0 and gone > 0 else None
            value, left = overall(state), hours_left(state, per_hour)
        except (OSError, sqlite3.Error, ValueError) as exc:
            print(f"읽기 실패, 다시 시도: {exc}")
            time.sleep(args.every)
            continue
        finish = "완료" if value >= 1.0 else f"{datetime.now() + timedelta(hours=left):%m-%d %H:%M}"
        os.system("cls" if os.name == "nt" else "clear")
        print(f"\n  HELIODATA 안정화\n\n  전체 진행률   {value * 100:5.1f} %\n  예상 완료     {finish}\n\n"
              f"  D: 헤더 교체 {state['reheader-D-left']:,.0f}개 남음"
              f"{f', 시간당 {per_hour:,.0f}개' if per_hour else ''}\n\n"
              f"  ({datetime.now():%H:%M:%S} 갱신, 목표 12/11 오전)")
        time.sleep(args.every)


if __name__ == "__main__":
    raise SystemExit(main())
