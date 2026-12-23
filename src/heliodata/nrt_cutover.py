"""Where newly received NRT originals go in the canonical raw archive (MERONA packages/rawarchive, D:/raw), and whether one is held.

The NRT cutover was done on 2026-11-11 (PHOMAP 935ed7c1^:docs/NRT_CUTOVER.md); since 2026-11-24 it is the only behaviour, with no switch:
- PHI LL02, EUI-FSI and EUVI beacon originals are published by ObservationStore at their rawarchive.layout path
  (nrt/so/phi/LL02/..., nrt/so/eui/L2/.../sidc-V<v>/..., nrt/sta/euvi/L0/...). The NRT catalog records that absolute path.
- HMI, AIA and map originals (HMI, GONG, ADAPT) are written to their layout path. Their PHOMAP receipt (`<file>.json`, with the
  original's location in `file`) lives under the NRT state root, separate from the original.
- An original is held when it is at its old path, where rawarchive moved it (raw_moves receipts), or where its receipt says.
A file the layout has no rule for keeps its old path, so a download never fails for want of a rule.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path, PurePosixPath

from . import raw_moves


def archive() -> Path:
    return Path(raw_moves.ARCHIVE)


# New NRT originals and maps go to F: (user decision 2026-12-09, so collection never competes with work on D: and E:). F_NRT is
# a junction under the archive to F:/raw, the same layout below it. An original already on D: stays there and is found there;
# only one not on D: is placed (and looked for) under F_NRT. Requests too large for E: also go there (collect --drive F).
F_NRT = "f-nrt"
NRT_TOPS = ("nrt", "map")


def place(relative: PurePosixPath) -> Path:
    relative = PurePosixPath(relative)
    on_d = Path(archive(), *relative.parts)
    f_nrt = archive() / F_NRT
    if relative.parts[0] not in NRT_TOPS or on_d.exists() or not f_nrt.is_dir():
        return on_d
    return Path(f_nrt, *relative.parts)


def observation(source: str, channel: str, name: str) -> Path | None:
    """Layout path of a catalogued NRT original (PHI, EUI, EUVI) while the switch is on; None when off or when no rule places it."""
    from rawarchive.layout import eui, euvi, phi

    source = str(source).upper()
    try:
        if source == "PHI":
            return place(phi(name))
        if source == "EUI":
            return place(eui(name, "nrt", "sidc"))
        if source == "EUVI":
            return place(euvi(name, int(channel), "nrt"))
    except ValueError:
        return None
    return None


def aia(name: str) -> Path | None:
    from rawarchive.layout import aia_synoptic

    try:
        return place(aia_synoptic(name, "nrt"))
    except ValueError:
        return None


def jsoc_record(drms_id: str, t_rec: str, *, rotation: int | None = None, segment_map: bool = False) -> Path | None:
    """Layout path of a downloaded JSOC record, from its own header identity. HMI magnetograms go under nrt/sdo/hmi/...; maps
    under map/hmi/<series>/<CR or day>/. None when the switch is off or the header lacks the identity."""
    from rawarchive.layout import jsoc, jsoc_name, map_file

    try:
        if not segment_map:
            return place(jsoc(drms_id, t_rec, stream="nrt"))
        series = drms_id.split(":")[0]
        product = series.split(".", 1)[1]
        if rotation is not None:
            return place(map_file("hmi", product, jsoc_name(drms_id), rotation=int(rotation)))
        from .jsoc import _parse_jsoc_tai_utc

        day = _parse_jsoc_tai_utc(str(t_rec))
        if day is None:
            return None
        return place(map_file("hmi", product, jsoc_name(drms_id), day=day))
    except (ValueError, IndexError):
        return None


def map_product(source: str, product: str, name: str, day: datetime) -> Path | None:
    """Layout path of a GONG or ADAPT map file while the switch is on."""
    from rawarchive.layout import map_file

    try:
        return place(map_file(source, product, name, day=day))
    except ValueError:
        return None


def header_identity(path: Path) -> dict:
    """DRMS_ID and T_REC of a JSOC FITS file, read from its header blocks only."""
    from rawarchive.identify import headers

    return headers(Path(path))


def held(legacy: Path, receipt: Path | None = None, canonical: Path | None = None) -> bool:
    """Whether the original recorded at `legacy` is held: there, where rawarchive moved it, at its known `canonical` path, or where
    its receipt's `file` says. The receipt is read only when the original is at none of the others (HMI, whose canonical name needs a
    JSOC lookup)."""
    legacy = Path(legacy)
    if legacy.exists() or Path(raw_moves.current(legacy)).exists() or (canonical is not None and Path(canonical).exists()):
        return True
    if receipt is None or not receipt.is_file():
        return False
    try:
        recorded = json.loads(receipt.read_text(encoding="utf-8")).get("file")
    except (OSError, ValueError):
        return False
    return bool(recorded) and Path(raw_moves.current(recorded)).exists()


def original(receipt: Path, item: dict | None = None) -> Path:
    """Where the original that a PHOMAP receipt (`<file>.json`) describes is now: beside the receipt as always, where rawarchive moved
    it, or at the receipt's `file` (an original written to its layout path while the switch was on). When it is at none of them the
    old path beside the receipt is returned, so `.is_file()` is False as before. `item` is the receipt's content when already read."""
    receipt = Path(receipt)
    legacy = receipt.with_suffix("")
    if legacy.is_file():
        return legacy
    moved = raw_moves.moved(legacy)
    if moved is not None and moved.is_file():
        return moved
    if item is None:
        try:
            item = json.loads(receipt.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            item = {}
    recorded = item.get("file") if isinstance(item, dict) else None
    if recorded:
        found = Path(raw_moves.current(recorded))
        if found.is_file():
            return found
    return legacy
