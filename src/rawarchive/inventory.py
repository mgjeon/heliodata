"""Find every byte-identical copy of an observation file across the archive roots on this machine.

Walking is cheap; hashing terabytes is not. Files are grouped by size, then by a fingerprint of their first and last 64 KiB (a FITS
header, with its observation time and identifiers, sits in the first block). A survey stops there and reports probable duplicates;
`full=True` confirms each group with a full SHA-256, which a move does anyway before it deletes anything. Paths that are hard links of one
file (same volume and file index) are one copy, not a duplicate. The result says, per root and per top folder, how many files and bytes there are and how many bytes a single copy would free.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

SUFFIXES = (".fits", ".fits.gz", ".fts", ".fts.gz", ".fit", ".fz")
EDGE = 1 << 16


@dataclass(frozen=True)
class Entry:
    path: str
    size: int
    file_id: tuple[int, int]


def observation_file(name: str) -> bool:
    lowered = name.lower()
    return lowered.endswith(SUFFIXES) and not lowered.endswith((".part", ".incomplete"))


def walk(root: Path, skip: tuple[str, ...] = ()) -> list[Entry]:
    found, stack = [], [str(root)]
    while stack:
        folder = stack.pop()
        try:
            listing = list(os.scandir(folder))
        except OSError:
            continue
        for item in listing:
            if item.is_dir(follow_symlinks=False):
                if item.name not in skip and not item.is_junction():
                    stack.append(item.path)
            elif item.is_file(follow_symlinks=False) and observation_file(item.name):
                info = item.stat(follow_symlinks=False)
                # os.scandir leaves st_ino at 0 on Windows; os.stat fills it.
                if not info.st_ino:
                    info = os.stat(item.path, follow_symlinks=False)
                found.append(Entry(item.path, info.st_size, (info.st_dev, info.st_ino)))
    return found


def fingerprint(path: str, size: int) -> str:
    digest = hashlib.sha256(str(size).encode())
    with open(path, "rb") as stream:
        digest.update(stream.read(EDGE))
        if size > 2 * EDGE:
            stream.seek(-EDGE, os.SEEK_END)
            digest.update(stream.read(EDGE))
    return digest.hexdigest()


def sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def duplicates(entries: list[Entry], full: bool = False, progress=None) -> list[list[Entry]]:
    """Groups of distinct files (not hard links of one another) with the same size and edge fingerprint (with `full`, the same SHA-256);
    each group has at least two files."""
    unique = {}
    for entry in entries:
        unique.setdefault(entry.file_id, entry)
    by_size = defaultdict(list)
    for entry in unique.values():
        by_size[entry.size].append(entry)
    groups, done, todo = [], 0, sum(len(group) for group in by_size.values() if len(group) > 1)
    for same_size in by_size.values():
        if len(same_size) < 2:
            continue
        by_edge = defaultdict(list)
        for entry in same_size:
            try:
                by_edge[fingerprint(entry.path, entry.size)].append(entry)
            except OSError:
                continue
            done += 1
            if progress and done % 5000 == 0:
                progress(f"fingerprinted {done:,} / {todo:,}")
        for candidates in by_edge.values():
            if len(candidates) < 2:
                continue
            if not full:
                groups.append(candidates)
                continue
            by_hash = defaultdict(list)
            for entry in candidates:
                by_hash[sha256(entry.path)].append(entry)
            groups.extend(group for group in by_hash.values() if len(group) > 1)
    return groups


def top_folder(path: str, roots: list[Path], depth: int) -> str:
    for root in roots:
        try:
            relative = Path(path).relative_to(root)
        except ValueError:
            continue
        return str(root / Path(*relative.parts[:depth])) if len(relative.parts) > depth else str(root)
    return str(Path(path).parent)


def say(line: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {line}", file=sys.stderr, flush=True)


def survey(roots: list[Path], depth: int = 2, skip: tuple[str, ...] = (), full: bool = False, progress=say) -> dict:
    entries = []
    for root in roots:
        if root.is_dir():
            entries.extend(walk(root, skip))
            progress(f"walked {root}: {len(entries):,} files so far")
    groups = duplicates(entries, full, progress)
    links = len(entries) - len({entry.file_id for entry in entries})
    folders = defaultdict(lambda: {"files": 0, "bytes": 0, "duplicate_files": 0, "duplicate_bytes": 0})
    seen = set()
    for entry in entries:
        if entry.file_id in seen:
            continue
        seen.add(entry.file_id)
        row = folders[top_folder(entry.path, roots, depth)]
        row["files"] += 1
        row["bytes"] += entry.size
    # Within a group every copy past the first is redundant; which one is kept is a migration decision, so the cost is shared out to
    # every folder that holds a copy.
    for group in groups:
        for entry in group:
            row = folders[top_folder(entry.path, roots, depth)]
            row["duplicate_files"] += 1
            row["duplicate_bytes"] += entry.size
    redundant = sum(group[0].size * (len(group) - 1) for group in groups)
    return {"roots": [str(root) for root in roots], "confirmed_by_sha256": full, "files": len(seen), "hard_link_paths": links,
            "bytes": sum(row["bytes"] for row in folders.values()), "duplicate_groups": len(groups), "redundant_bytes": redundant,
            "folders": dict(sorted(folders.items())),
            "groups": [[entry.path for entry in group] for group in sorted(groups, key=lambda g: -g[0].size * len(g))]}


def write(report: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=1), encoding="utf-8")
