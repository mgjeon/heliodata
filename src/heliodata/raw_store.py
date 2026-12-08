"""One way to place an original into the canonical raw archive (D:/raw), for SCI and NRT collectors alike.

`put(incoming, target)` puts the file `incoming` (a finished download) at its layout path `target`:

- no file at `target`: the incoming file goes there;
- the same bytes at `target`: the incoming copy is dropped (already held);
- other bytes at `target` (a provider re-issued the same name): the later delivery, by FITS header DATE (the file's own
  creation time), takes `target`; the other one is kept under superseded/<same folder>/variants/<sha256[:12]>/<name>, so we
  preserve every version a provider ever delivered (user decision 2026-11-24). Without a DATE in either file the incoming
  one counts as later.

Every placement appends a receipt row to manifests/moves.jsonl (the rawarchive receipt log) and refreshes the rows of the
touched paths in the raw catalogue (heliodata.raw_catalog), so "already held" is one catalogue lookup for every collector.
"""
from __future__ import annotations

import logging
import os
import shutil
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from time import monotonic

from .files import sha256_file
from .raw_receipts import spool_receipts, write_receipts

ARCHIVE = Path("D:/raw")
_receipt_lock = Lock()
_receipt_failures = {}
_receipt_cooldown = 300
_logger = logging.getLogger(__name__)


def _root(root=None) -> Path:
    """The archive root: `root`, else heliodata.raw_moves.ARCHIVE read at call time (tests point it at a temporary folder)."""
    from . import raw_moves

    return Path(root) if root is not None else Path(raw_moves.ARCHIVE)


def header_date(path: Path) -> str:
    """The FITS DATE (file creation time) of the last HDU that has one, '' when unreadable or absent."""
    from astropy.io import fits

    try:
        with fits.open(path) as hdus:
            hdus.readall()  # a lazily opened list knows only the primary HDU until read
            return str(next((h.header.get("DATE") for h in reversed(hdus) if h.header.get("DATE")), ""))
    except (OSError, ValueError):
        return ""


def superseded_path(target: Path, digest: str, root: Path | None = None) -> Path:
    """Where a set-aside version of `target` with SHA-256 `digest` is kept."""
    root = _root(root)
    relative = target.resolve().relative_to(root.resolve())
    return root / "superseded" / relative.parent / "variants" / digest[:12] / relative.name


def _receipt(root: Path, source: Path | None, target: Path, digest: str, outcome: str) -> None:
    ledger = root / "manifests/moves.jsonl"
    rows = [{
        "time": datetime.now(UTC).isoformat(timespec="seconds"), "source": str(source) if source else None,
        "target": str(target), "sha256": digest, "outcome": outcome, "dry_run": False}]
    with _receipt_lock:
        _, bypass_until = _receipt_failures.get(ledger, (0, 0))
        bypass = monotonic() < bypass_until
    if bypass:
        spool_receipts(ledger, rows)
        return

    timed_out = False

    def record_timeout():
        nonlocal timed_out
        timed_out = True

    write_receipts(ledger, rows, timeout=60, on_lock_timeout=record_timeout)
    with _receipt_lock:
        now = monotonic()
        failures, bypass_until = _receipt_failures.get(ledger, (0, 0))
        if now < bypass_until:
            return
        if not timed_out:
            _receipt_failures.pop(ledger, None)
        elif failures:
            _receipt_failures[ledger] = (0, now + _receipt_cooldown)
            _logger.warning("Spooling receipts directly for %ss after consecutive lock timeouts: %s",
                            _receipt_cooldown, ledger)
        else:
            _receipt_failures[ledger] = (1, 0)


def _move(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.replace(source, target)
    except OSError:  # another volume: copy, then drop the source
        partial = target.with_name(target.name + ".part")
        shutil.copyfile(source, partial)
        os.replace(partial, target)
        source.unlink()


def make_room(incoming: Path, target: Path, root: Path | None = None, *, incoming_digest: str | None = None) -> tuple[Path, dict]:
    """Decide where `incoming` belongs when `target` may already hold a file; moves the held file aside when `incoming` is the
    later delivery. Returns (where incoming goes, facts) without moving `incoming` itself."""
    root = _root(root)
    digest = incoming_digest or sha256_file(incoming)
    if not target.exists():
        return target, {"outcome": "placed", "sha256": digest}
    held = sha256_file(target)
    if held == digest:
        return target, {"outcome": "already held", "sha256": digest}
    if header_date(incoming) >= header_date(target):
        aside = superseded_path(target, held, root)
        if not aside.exists():
            _move(target, aside)
            _receipt(root, target, aside, held, "earlier delivery set aside")
        else:
            target.unlink()  # the same bytes are already kept there
        return target, {"outcome": "later delivery placed", "sha256": digest, "replaced": str(aside), "replaced_sha256": held}
    return superseded_path(target, digest, root), {"outcome": "earlier delivery kept aside", "sha256": digest}


def put(incoming: Path, target: Path, root: Path | None = None, *, source: str | None = None, keep_incoming: bool = False) -> dict:
    """Place the finished download `incoming` at `target` (see the module docstring); returns the facts of what happened,
    with `path`, where the incoming bytes now are. With `keep_incoming` the incoming file is copied, not moved."""
    root = _root(root)
    from .raw_catalog import register

    incoming, target = Path(incoming), Path(target)
    where, facts = make_room(incoming, target, root)
    if facts["outcome"] == "already held":
        if not keep_incoming:
            incoming.unlink()
    elif not where.exists():
        where.parent.mkdir(parents=True, exist_ok=True)
        if keep_incoming:
            shutil.copyfile(incoming, where)
        else:
            _move(incoming, where)
        _receipt(root, incoming, where, facts["sha256"], facts["outcome"])
    elif not keep_incoming:
        incoming.unlink()
    touched = [where] + ([Path(facts["replaced"])] if "replaced" in facts else [])
    try:
        register(touched, root, source=source, sha256=facts["sha256"])
    except Exception:  # noqa: BLE001, S110  the 5-minute catalogue sync catches up; a placement never fails on the catalogue
        pass
    return facts | {"path": str(where)}
