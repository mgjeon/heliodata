"""Move one original into the canonical archive and leave a receipt (README.md, principle 5).

On one volume the file is renamed: no byte is copied. Across volumes it is copied to `<target>.part`, its SHA-256 is compared with the
source's, the copy is renamed into place, and only then is the source deleted. A target that already holds the same bytes makes the
source a redundant copy; with `delete_redundant` it is deleted, otherwise left. A target holding different bytes is never overwritten.
Every outcome is appended to the receipt log (JSON lines) with both paths and the SHA-256, so an old path can always be found again.
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from pathlib import Path

from .inventory import sha256
from .ledger import MOVES_KNOWN_FRAGMENTS, append_rows, prefer_receipt, read_rows


def copy_limited(source: Path, target: Path, rate_bytes: float | None = None, block: int = 1 << 22) -> None:
    """Copy at no more than `rate_bytes` per second (no limit when None), so a long copy leaves a shared disk usable."""
    started, sent = time.monotonic(), 0
    with open(source, "rb") as reader, open(target, "wb") as writer:
        while chunk := reader.read(block):
            writer.write(chunk)
            sent += len(chunk)
            if rate_bytes:
                ahead = sent / rate_bytes - (time.monotonic() - started)
                if ahead > 0:
                    time.sleep(ahead)


def same_volume(a: Path, b: Path) -> bool:
    return os.path.splitdrive(str(a.resolve()))[0].upper() == os.path.splitdrive(str(b.resolve()))[0].upper()


def write_receipts(receipts: Path, rows: list[dict]) -> None:
    """Record a batch using the shared ledger protocol."""
    append_rows(receipts, rows)


def adopt(source: Path, target: Path, receipts: Path | None, expected_sha256: str | None = None, delete_redundant: bool = False,
          dry_run: bool = False, rate_bytes: float | None = None, trust_rename: bool = False, variant_on_conflict: bool = False) -> dict:
    """With `receipts` None the row is returned, not written (the caller writes it with write_receipts).
    With `trust_rename`, a same-volume rename to a free target skips re-hashing the source: a rename moves no byte, so the receipt
    records the expected SHA-256 with "verified": false.
    With `variant_on_conflict`, a target that holds other bytes sends the source to variants/<sha256[:12]>/ beside it (same name)."""
    if trust_rename and expected_sha256 and not dry_run and source.exists() and not target.exists() \
            and os.path.splitdrive(str(source.resolve()))[0].upper() == os.path.splitdrive(str(target.resolve()))[0].upper():
        target.parent.mkdir(parents=True, exist_ok=True)
        os.rename(source, target)
        row = {"time": datetime.now(timezone.utc).isoformat(timespec="seconds"), "source": str(source), "target": str(target),
               "sha256": expected_sha256.lower(), "outcome": "renamed", "dry_run": False, "verified": False}
        if receipts is not None:
            write_receipts(receipts, [row])
        return row
    if os.path.normcase(os.path.abspath(source)) == os.path.normcase(os.path.abspath(target)):
        raise ValueError(f"source and target are one file: {source}")  # never delete the only copy as its own redundant copy
    digest = sha256(str(source))
    if expected_sha256 and digest != expected_sha256.lower():
        outcome = "source does not match its recorded SHA-256"
    elif target.exists():
        if sha256(str(target)) != digest and variant_on_conflict and not dry_run:
            variant = target.parent / "variants" / digest[:12] / target.name
            if variant.exists():
                return adopt(source, variant, receipts, expected_sha256, delete_redundant, dry_run, rate_bytes)
            return adopt(source, variant, receipts, expected_sha256, delete_redundant, dry_run, rate_bytes, trust_rename)
        if sha256(str(target)) != digest:
            outcome = "conflict: target holds other bytes"
        elif delete_redundant and not dry_run:
            source.unlink()
            outcome = "redundant copy deleted"
        else:
            outcome = "redundant copy kept"
    elif dry_run:
        outcome = "would rename" if same_volume(source, target) else "would copy"
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        if same_volume(source, target.parent):
            os.rename(source, target)
            outcome = "renamed"
        else:
            partial = target.with_name(target.name + ".part")
            copy_limited(source, partial, rate_bytes)
            if sha256(str(partial)) != digest:
                partial.unlink()
                outcome = "copy failed its SHA-256 check; source kept"
            else:
                partial.replace(target)
                source.unlink()
                outcome = "copied, verified, source deleted"
    row = {"time": datetime.now(timezone.utc).isoformat(timespec="seconds"), "source": str(source), "target": str(target),
           "sha256": digest, "outcome": outcome, "dry_run": dry_run}
    if not dry_run and receipts is not None:
        write_receipts(receipts, [row])
    return row


def former_location(receipts: Path, old_path: str) -> str | None:
    """Where a file that once sat at `old_path` is now, from the receipt log."""
    found = None
    for row in read_rows(receipts, include_spool=True, allowed_fragments=MOVES_KNOWN_FRAGMENTS):
        if row["source"] == old_path and row["outcome"] in {"renamed", "copied, verified, source deleted", "redundant copy deleted"}:
            if found is None or prefer_receipt(row, found):
                found = row
    return found["target"] if found is not None else None
