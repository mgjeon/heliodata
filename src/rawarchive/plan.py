"""Plan how the PHI-FDT originals held on this machine become one copy each in the canonical archive.

Every held file is an entry: its path, its SHA-256 and the MPS data release it was filed under, if any. Entries with the same bytes are one
file. Its target comes from rawarchive.layout and the release any copy of it carries. One copy goes to the target: one already on the
archive's volume is renamed (no bytes copied), otherwise one is copied across. Every other copy is redundant and is deleted only after the
target holds the verified bytes. Different bytes under one official name are both kept: the later one goes to a
variants/<sha256[:12]>/ folder beside the target. One file filed under two releases is a conflict and stays where it is.
"""
from __future__ import annotations

import os
import sqlite3
from collections import defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path, PurePosixPath

from .inventory import sha256
from .layout import PHI, phi, place


@dataclass(frozen=True)
class Held:
    path: str
    sha256: str
    release: str | None
    origin: str
    name: str = ""  # the official name, when the file on disk was renamed
    relative: str = ""  # the canonical relative path, when the caller already knows it (any instrument)

    @property
    def official(self) -> str:
        return self.name or Path(self.path).name


def header_filename(path: Path) -> str | None:
    """The FILENAME card of a FITS file's primary header, read without astropy; None when there is none."""
    with open(path, "rb") as stream:
        while block := stream.read(2880):
            for start in range(0, len(block), 80):
                card = block[start:start + 80].decode("ascii", "replace")
                if card.startswith("FILENAME="):
                    return card[10:].split("/")[0].strip().strip("'").strip()
                if card.startswith("END "):
                    return None
    return None


def same(path: str) -> str:
    """One spelling of a path, so forward and backward slashes and letter case compare equal."""
    return os.path.normcase(os.path.normpath(path))


def volume(path: str) -> str:
    return os.path.splitdrive(path)[0].upper()


def archived_release_copy(archive: Path, relative: PurePosixPath, digest: str) -> str | None:
    """An archived copy of these bytes under the same official name in an MPS release folder (R1..R5), for a copy whose release is
    unknown: a renamed or catalogued file can match one already in the archive that no entry of this plan lists. Only same-named
    files are hashed."""
    parts = relative.parts
    if len(parts) < 9 or parts[:4] != ("sci", "so", "phi", "L2") or not parts[5].startswith("soar-V"):
        return None
    product = place(archive, PurePosixPath(*parts[:5]))
    for candidate in sorted(product.glob("R*/" + "/".join(parts[6:]))):
        if sha256(str(candidate)) == digest:
            return str(candidate)
    return None


def plan(entries: list[Held], archive: Path) -> dict:
    by_bytes = defaultdict(list)
    for entry in entries:
        by_bytes[entry.sha256].append(entry)
    steps, claimed, conflicts, variants = [], {}, [], []
    for digest, copies in sorted(by_bytes.items()):
        releases = sorted({entry.release for entry in copies if entry.release})
        if len(releases) > 1:
            conflicts.append({"sha256": digest, "reason": f"one file filed under several releases {releases}", "paths": [c.path for c in copies]})
            continue
        known = next((c.relative for c in copies if c.relative), "")
        relative = PurePosixPath(known) if known else phi(copies[0].official, releases[0] if releases else None)
        target = str(place(archive, relative))
        if not releases:
            target = archived_release_copy(archive, relative, digest) or target
        if all(same(c.path) == same(target) for c in copies):
            continue  # already in place, nothing to do
        if target in claimed and claimed[target] != digest:
            # Same official name, other bytes (a provider re-issued the file): both are kept, the later one in a variants folder.
            target = str(Path(target).parent / "variants" / digest[:12] / Path(target).name)
            variants.append({"sha256": digest, "target": target, "paths": [c.path for c in copies]})
        claimed[target] = digest
        local = [c for c in copies if volume(c.path) == volume(target)]
        keeper = (local or copies)[0]
        steps.append({"sha256": digest, "target": target, "action": "rename" if local else "copy", "from": keeper.path, "origin": keeper.origin,
                      "redundant": [c.path for c in copies if c is not keeper]})
    count = defaultdict(int)
    for step in steps:
        count[step["action"]] += 1
        count["redundant"] += len(step["redundant"])
    count["variant"] = len(variants)
    return {"archive": str(archive), "files": len(steps), "count": dict(count), "conflicts": conflicts, "variants": variants, "steps": steps}


def from_catalog(catalog: Path, root: Path, origin: str) -> list[Held]:
    """PHI files a PHOMAP catalog already recorded with their SHA-256; nothing on disk is read."""
    with sqlite3.connect(f"file:{catalog.as_posix()}?mode=ro", uri=True) as db:
        rows = db.execute("select file, sha256 from observation_records where file like '%phi-fdt%'").fetchall()
    return [Held(str(root / file), digest, None, origin) for file, digest in rows if PHI.match(Path(file).name)]


def hashed(folder: Path, release: str | None, origin: str, known: set[str] = frozenset()) -> list[Held]:
    """FITS files under `folder` that are not in `known`, hashed now. A file whose name is not an official PHI-FDT name takes the name in
    its FILENAME header card; one with neither is left out and listed in `unnamed`."""
    found, known = [], {same(path) for path in known}
    for path in sorted(folder.rglob("*.fits")) if folder.is_dir() else []:
        if same(str(path)) in known or "provenance" in path.parts:
            continue
        name = path.name if PHI.match(path.name) else (header_filename(path) or "")
        if PHI.match(name):
            found.append(Held(str(path), sha256(str(path)), release, origin, "" if name == path.name else name))
        else:
            unnamed.append(str(path))
    return found


unnamed: list[str] = []


def as_rows(entries: list[Held]) -> list[dict]:
    return [asdict(entry) for entry in entries]


def from_phomap_catalog(catalog: Path, root: Path, sources: set[str]) -> tuple[list[Held], list[str]]:
    """Every original a PHOMAP catalog recorded for the given instruments, placed from what the catalog already knows (JSOC recnum and
    T_REC, EUVI name and wavelength) so the originals themselves are not read; only a renamed file without an official name has its
    header read. Returns the entries and the files that could not be placed."""
    import json
    import re

    from .identify import canonical
    from .layout import EUI as EUI_NAME, eui, euvi, jsoc

    series = {"HMI": ("hmi.M_720s", "magnetogram"), "AIA": ("aia.lev1_euv_12s", "image")}
    entries, unplaced = [], []
    with sqlite3.connect(f"file:{catalog.as_posix()}?mode=ro", uri=True) as db:
        rows = db.execute("select source, channel, file, sha256, payload from observation_records").fetchall()
    for source, channel, file, digest, payload in rows:
        if source not in sources or channel == "synoptic":
            continue
        path = root / file
        try:
            if source in series:
                recnum = re.search(r'"\*recnum\*":\s*"?(\d+)', payload)
                t_rec = re.search(r'"T_REC":\s*"([^"]+)"', payload)
                name, segment = series[source]
                if recnum and t_rec:
                    relative = jsoc(f"{name}:{recnum[1]}:{segment}", t_rec[1], int(channel) if source == "AIA" else None)
                else:
                    relative = canonical(path)  # the catalog row lacks the JSOC identity; the file's header has it
            elif source == "EUVI":
                relative = euvi(json.loads(payload)["original_filename"], int(channel))
            elif source == "EUI" and EUI_NAME.match(Path(file).name):
                relative = eui(Path(file).name)
            else:
                relative = canonical(path)
        except (TypeError, ValueError, KeyError, OSError):
            unplaced.append(str(path))
            continue
        entries.append(Held(str(path), digest, None, f"PHOMAP SCI catalog {source}", "", str(relative)))
    return entries, unplaced


def from_phomap_nrt_catalog(catalog: Path, root: Path, sources: set[str]) -> tuple[list[Held], list[str]]:
    """Every original a PHOMAP NRT catalog recorded, placed under nrt/ from its name: AIA synoptic (AIAyyyymmdd_hhmmss_wave), EUI from
    SIDC, EUVI beacon, PHI LL02, and HMI NRT magnetograms whose catalog payload kept the JSOC recnum (their names and headers lack it):
    those take the JSOC record name, dated like new collector files by T_REC in TAI (the catalog's t_rec_utc plus 37 s). An HMI row
    without a recnum is listed as unplaced."""
    import json
    from datetime import datetime, timedelta

    from .layout import EUI as EUI_NAME, aia_synoptic, eui, euvi, jsoc

    entries, unplaced = [], []
    with sqlite3.connect(f"file:{catalog.as_posix()}?mode=ro", uri=True) as db:
        rows = db.execute("select source, channel, file, sha256, payload from observation_records").fetchall()
    for source, channel, file, digest, payload in rows:
        if source not in sources:
            continue
        path, name = root / file, Path(file).name
        try:
            if source == "AIA":
                relative = aia_synoptic(name)
            elif source == "EUI" and EUI_NAME.match(name):
                relative = eui(name, "nrt", "sidc")
            elif source == "EUVI":
                relative = euvi(json.loads(payload).get("original_filename") or name, int(channel), "nrt")
            elif source == "PHI" and PHI.match(name):
                relative = phi(name)
            elif source == "HMI":
                record = json.loads(payload)
                recnum, series = record.get("recnum"), record.get("series") or "hmi.M_720s_nrt"
                if not recnum:
                    raise ValueError("no recnum")
                segment = Path(str((record.get("urls") or [record.get("url") or "magnetogram.fits"])[0])).stem
                tai = datetime.fromisoformat(record["t_rec_utc"]) + timedelta(seconds=37)
                relative = jsoc(f"{series}:{int(recnum)}:{segment}", f"{tai:%Y.%m.%d}", None, "nrt")
            else:
                raise ValueError("no name rule")
        except (TypeError, ValueError, KeyError):
            unplaced.append(str(path))
            continue
        entries.append(Held(str(path), digest, None, f"PHOMAP NRT catalog {source}", "", str(relative)))
    return entries, unplaced
