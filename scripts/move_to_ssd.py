"""Mirror D:/raw/<top> into F:/hot/<top> before the hot tops (nrt, map, manifests) move to the SSD (user approval 2026-12-09).

    uv run --locked --no-sync python scripts/move_to_ssd.py copy  --tops map nrt manifests   # while NRT runs; repeatable
    uv run --locked --no-sync python scripts/move_to_ssd.py final --tops map nrt manifests   # NRT and the catalogue stopped

Each file is copied by throttled_copy.copy_one (C:/Users/mgjeon/.agents/scripts): at most --mbps, the source and the copy
SHA-256 compared. A copy whose size and modification time match its source is skipped, so a run can be repeated. `final`
also removes copies whose source is gone, so F:/hot/<top> is then an exact mirror. Nothing under D: is changed here; the
switch (D:/raw/<top> renamed, a junction to F:/hot/<top> in its place) is a separate step. One TSV row per copied file in
<log>/copied.tsv and the running totals in <log>/progress.json. The process runs at below-normal priority.
"""
from __future__ import annotations

import argparse
import ctypes
import importlib.util
import json
import os
import time
from pathlib import Path

SOURCE, TARGET = Path("D:/raw"), Path("F:/hot")
TOOL = Path("C:/Users/mgjeon/.agents/scripts/throttled_copy.py")


def copier():
    spec = importlib.util.spec_from_file_location("throttled_copy", TOOL)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.copy_one


def below_normal() -> None:
    if os.name == "nt":
        ctypes.windll.kernel32.SetPriorityClass(ctypes.windll.kernel32.GetCurrentProcess(), 0x4000)


def walk(root: Path):
    """(relative posix path, size, mtime_ns) of every file under root, not following junctions."""
    stack = [root]
    while stack:
        folder = stack.pop()
        try:
            entries = list(os.scandir(folder))
        except OSError:
            continue
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                stack.append(Path(entry.path))
            elif entry.is_file(follow_symlinks=False):
                try:
                    stat = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                yield Path(entry.path).relative_to(root).as_posix(), stat.st_size, stat.st_mtime_ns


def wait_outside_hour_turn() -> None:
    """No copy runs from :58 to :10, when the hourly NRT status report reads D: (it timed out at 09:00 UTC 2026-12-09)."""
    while time.localtime().tm_min >= 58 or time.localtime().tm_min < 10:
        time.sleep(20)


def same(target: Path, size: int, mtime_ns: int) -> bool:
    try:
        stat = target.stat()
    except OSError:
        return False
    return stat.st_size == size and stat.st_mtime_ns == mtime_ns


def mirror(top: str, final: bool, rate: float, log: Path, copy_one, totals: dict) -> None:
    source_root, target_root = SOURCE / top, TARGET / top
    if source_root.is_junction() or source_root.is_symlink():
        raise SystemExit(f"{source_root} is already a link; nothing to mirror")
    files = list(walk(source_root))
    totals[top] = {"files": len(files), "bytes": sum(size for _, size, _ in files), "done_files": 0, "done_bytes": 0,
                   "copied": 0, "skipped": 0, "changed": 0, "vanished": 0, "removed": 0}
    state = totals[top]
    last = 0.0
    with open(log / "copied.tsv", "a", encoding="utf-8") as rows:
        for relative, size, mtime_ns in files:
            source, target = source_root / relative, target_root / relative
            if same(target, size, mtime_ns):
                state["skipped"] += 1
            else:
                if not final:
                    wait_outside_hour_turn()
                try:
                    if target.exists():
                        target.unlink()  # an older copy of ours; the source changed since
                    moved, seconds, digest = copy_one(source, target, rate)
                    os.utime(target, ns=(mtime_ns, mtime_ns))
                    if not same(target, size, mtime_ns):  # written to while copied: the next run copies it again
                        state["changed"] += 1
                    else:
                        state["copied"] += 1
                    rows.write(f"{top}/{relative}\t{moved}\t{seconds:.2f}\t{digest}\n")
                except FileNotFoundError:
                    state["vanished"] += 1
                except OSError:  # includes a SHA mismatch from a file written during the copy
                    state["changed"] += 1
            state["done_files"] += 1
            state["done_bytes"] += size
            if time.monotonic() - last > 30:
                (log / "progress.json").write_text(json.dumps(totals, indent=1), encoding="utf-8")
                last = time.monotonic()
    if final:
        present = {relative for relative, _, _ in files}
        for relative, _, _ in list(walk(target_root)):
            if relative not in present:
                (target_root / relative).unlink()
                state["removed"] += 1
    (log / "progress.json").write_text(json.dumps(totals, indent=1), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("phase", choices=["copy", "final"])
    parser.add_argument("--tops", nargs="+", default=["map", "nrt", "manifests"])
    parser.add_argument("--mbps", type=float, default=50.0)
    parser.add_argument("--log", type=Path, default=TARGET / ".move-20261209")
    args = parser.parse_args()
    below_normal()
    args.log.mkdir(parents=True, exist_ok=True)
    totals: dict = {"phase": args.phase, "started": time.strftime("%Y-%m-%dT%H:%M:%S")}
    copy_one = copier()
    for top in args.tops:
        mirror(top, args.phase == "final", args.mbps * 1e6, args.log, copy_one, totals)
    totals["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    (args.log / "progress.json").write_text(json.dumps(totals, indent=1), encoding="utf-8")
    print(json.dumps(totals))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
