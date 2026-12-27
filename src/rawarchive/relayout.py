"""Re-file archived originals whose path an earlier layout rule got wrong.

The move receipts record every original's current place. An archived EUI original whose relative path differs from what
rawarchive.layout gives today (for example a PHOMAP variant name `<official>__<sha256 prefix>.fits` once read as part of the version)
gets a rename step to the right place, with the SHA-256 its receipt recorded. Steps have the plan format, so `apply` carries them out
and appends receipts; PHOMAP's raw_moves follows a chain of moves to the last place.
"""
from __future__ import annotations

from pathlib import Path, PurePosixPath

from .layout import EUI, eui, place
from .ledger import MOVES_KNOWN_FRAGMENTS, prefer_receipt, read_rows

MOVED = {"renamed", "copied, verified, source deleted"}


def current_places(receipts: Path) -> dict[str, dict]:
    """The latest receipt row of every target that is still a file, keyed by target."""
    by_source: dict[str, dict] = {}
    for row in read_rows(receipts, include_spool=True, allowed_fragments=MOVES_KNOWN_FRAGMENTS):
        if row.get("dry_run") or row.get("outcome") not in MOVED:
            continue
        source = row["source"]
        previous = by_source.get(source)
        if previous is None or prefer_receipt(row, previous):
            by_source.pop(source, None)  # Keep selected rows in file order for shared targets.
            by_source[source] = row
    return {row["target"]: row for row in by_source.values()
            if row["target"] not in by_source and Path(row["target"]).is_file()}


def expected(archive: Path, target: Path) -> Path | None:
    """Where layout files an archived EUI original today, or None for anything it does not re-derive."""
    try:
        relative = PurePosixPath(Path(target).relative_to(archive).as_posix())
    except ValueError:
        return None
    parts = relative.parts
    if len(parts) < 7 or parts[1:3] != ("so", "eui") or not EUI.match(relative.name):
        return None
    if "variants" in parts:
        return None  # already a variant beside its official file
    provider = parts[5].split("-", 1)[0]
    return place(archive, eui(relative.name, parts[0], provider))


def plan_relayout(archive: Path, receipts: Path) -> dict:
    steps = []
    for target, row in sorted(current_places(receipts).items()):
        right = expected(archive, Path(target))
        if right is not None and Path(right) != Path(target):
            steps.append({"action": "rename", "from": target, "target": str(right), "sha256": row["sha256"], "redundant": [],
                          "origin": "relayout"})
    return {"archive": str(archive), "files": len(steps), "count": {"rename": len(steps)}, "conflicts": [], "variants": [],
            "steps": steps}
