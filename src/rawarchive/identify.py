"""Tell where any held original belongs in the canonical archive, from its name or, for a renamed file, from its own FITS headers.

Uncompressed FITS HDUs are parsed in 2880-byte blocks and their data is skipped by size. For gzip FITS only the primary
header is read, since seeking past compressed pixel data would decompress it.
"""
from __future__ import annotations

import gzip
import json
import re
import tarfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from . import layout

KEYS = (
    "DRMS_ID", "T_REC", "WAVELNTH", "FILENAME", "TELESCOP", "DETECTOR", "OBSRVTRY",
    "INSTRUME", "DATE-OBS", "DATE_OBS", "CAR_ROT", "LVL_NUM", "MODEL", "MAPDATA", "MAPTIME",
    "ZIMAGE", "CTYPE1", "ORIGIN", "BUNIT", "CALFAC",
)
RENAMED_DOWNLOAD = re.compile(r"(?P<name>.+\.(?:fits|fts))_[0-9a-f]{12}\.fits", re.IGNORECASE)
CONTACT_EUI = re.compile(r"contact-(?:4junmu|4mingyu|V00)", re.IGNORECASE)
GOES_ALIASES = re.compile(r"(?:g\d{2}-\d{8}|goes\d{2}-xrs)\.nc")
SHARP_CEA_FOLDERS = {"sharp_validation", "sharp_cea_720s"}


def _value(card: str):
    text = card[10:].strip()
    if text.startswith("'"):
        quoted = re.match(r"'((?:[^']|'')*)'", text)
        return quoted[1].replace("''", "'").strip() if quoted else text
    text = text.split(" /", 1)[0].strip()
    try:
        return int(text)
    except ValueError:
        try:
            return float(text)
        except ValueError:
            return text


def headers(path: Path, limit: int = 4) -> dict:
    """The first value of each identity key across the first `limit` HDUs."""
    found: dict = {}
    compressed = Path(path).suffix.lower() == ".gz"
    opener = gzip.open if compressed else open
    with opener(path, "rb") as stream:
        for index in range(min(limit, 1) if compressed else limit):
            hdu = _header(stream, b"SIMPLE  " if index == 0 else b"XTENSION")
            if hdu is None:
                break
            cards, _ = hdu
            for key in KEYS:
                if key in cards and key not in found and cards[key] != "":
                    found[key] = cards[key]
            if not compressed:
                stream.seek(_data_length(cards), 1)
    return found


def _header(stream, first_card: bytes) -> tuple[dict, int] | None:
    cards: dict = {}
    blocks = 0
    previous = ""
    while block := stream.read(2880):
        if len(block) != 2880 or (blocks == 0 and not block.startswith(first_card)):
            return None
        blocks += 1
        for start in range(0, 2880, 80):
            card = block[start:start + 80].decode("ascii", "replace")
            key = card[:8].strip()
            if key == "END":
                return cards, blocks * 2880
            if key == "CONTINUE" and isinstance(cards.get(previous), str) and cards[previous].endswith("&"):
                cards[previous] = cards[previous][:-1] + _value(card)
                continue
            if card[8:10] == "= ":
                cards[key] = _value(card)
            previous = key
    return None


def _data_length(cards: dict) -> int:
    axes = int(cards.get("NAXIS", 0))
    size = 1 if axes else 0
    for axis in range(1, axes + 1):
        size *= int(cards.get(f"NAXIS{axis}", 0))
    size += int(cards.get("PCOUNT", 0))
    size *= abs(int(cards.get("BITPIX", 8))) // 8 * int(cards.get("GCOUNT", 1))
    return (size + 2879) // 2880 * 2880


def _eui_provider(path: Path, name: str) -> str:
    if layout.EUI.fullmatch(name)["version"] == "00" and any(CONTACT_EUI.fullmatch(part) for part in path.parts[:-1]):
        return "contact"
    return "soar"


def _sharp_cea(path: Path, cards: dict) -> bool:
    match = layout.SHARP_CEA.fullmatch(path.name)
    if match is None:
        return False
    if str(cards.get("CTYPE1", "")).endswith("-CEA"):
        return True
    # Bare JSOC SUMS segments lack record metadata. Vector names distinguish CEA;
    # shared segments such as bitmap need the originating CEA collection.
    cea_vector = match["segment"].removesuffix("_err") in {"Br", "Bt", "Bp"}
    folders = path.parts[:-1]
    cea_collection = (
        SHARP_CEA_FOLDERS.intersection(folders)
        or folders[-3:] == ("sharp", "static", "fits")
        or folders[-2:] == ("poc_v1", "images")
    )
    if cards.get("ZIMAGE") == "T":
        return cea_vector or bool(cea_collection)
    length = declared_length(path) if cea_collection else None
    return length is not None and path.stat().st_size >= length


def _adapt_alias(path: Path, cards: dict) -> str:
    """Recover the producer filename from the acquisition receipt and check the map epoch."""
    receipt = path.parent.parent / "provenance.source.json"
    try:
        record = json.loads(receipt.read_text(encoding="utf-8"))
        name = record["selection"]["source_filename"]
        url = record["selection"]["source_url"]
        match = layout.ADAPT_GONG.fullmatch(name)
        date_key = re.sub(r"[-:T]", "", str(cards.get("MAPTIME", "")))[:12]
        if (
            record["contract_id"] == "adapt-gong-exact-carrington-v1"
            and match and f"_{date_key}_" in name
            and url == f"https://gong.nso.edu/adapt/maps/gong/{match['date'][:4]}/{name}"
            and cards.get("MODEL") == "ADAPT" and cards.get("MAPDATA") == "GONG"
            and record["raw_product"]["byte_count"] == path.stat().st_size
        ):
            return name
    except (OSError, ValueError, TypeError, KeyError):
        pass
    raise ValueError(f"cannot establish the official ADAPT-GONG filename for {path}")


def _check_adapt_hmi_headers(path: Path, epoch: str) -> None:
    try:
        cards = headers(path)
    except FileNotFoundError:
        return
    for key, expected in (("MODEL", "ADAPT"), ("MAPDATA", "HMI")):
        if key in cards and cards[key] != expected:
            raise ValueError(f"ADAPT-HMI {key} disagrees with the filename: {path}")
    if "MAPTIME" in cards:
        try:
            map_time = datetime.fromisoformat(str(cards["MAPTIME"]))
        except ValueError as exc:
            raise ValueError(f"invalid ADAPT-HMI MAPTIME: {path}") from exc
        if map_time.tzinfo is not None:
            map_time = map_time.astimezone(timezone.utc)
        if map_time.strftime("%Y%m%d%H%M") != epoch:
            raise ValueError(f"ADAPT-HMI MAPTIME disagrees with the filename: {path}")


def _goes_alias(path: Path) -> str:
    try:
        from netCDF4 import Dataset
    except ImportError as exc:
        raise ValueError(f"netCDF4 is required to read the original GOES name from {path}") from exc
    with Dataset(path, mode="r") as data:
        for key in ("dataset_name", "id"):
            name = data.getncattr(key) if key in data.ncattrs() else ""
            if layout.GOES.fullmatch(str(name)):
                return str(name)
    raise ValueError(f"cannot establish the official GOES filename for {path}")


def canonical(path: Path, stream: str = "sci", release: str | None = None) -> PurePosixPath:
    """Canonical relative path of one original. Raises ValueError when neither its name nor its headers identify it."""
    name = path.name
    if layout.PHI.match(name):
        return layout.phi(name, release)
    if layout.EUI.match(name):
        return layout.eui(name, stream, _eui_provider(path, name))
    if layout.AIA_SYNOPTIC.fullmatch(name):
        return layout.aia_synoptic(name, stream)
    if layout.GONG_MAP.fullmatch(name):
        return layout.gong_map(name)
    if layout.ADAPT_GONG.fullmatch(name):
        return layout.adapt_gong(name)
    if match := layout.ADAPT_HMI.fullmatch(name):
        _check_adapt_hmi_headers(path, match["epoch"])
        return layout.adapt_hmi(name)
    if layout.PSP.fullmatch(name):
        return layout.psp(name, stream)
    if layout.GOES.fullmatch(name):
        return layout.goes(name, stream)
    if GOES_ALIASES.fullmatch(name):
        return layout.goes(_goes_alias(path), stream)
    if name in layout.ZENODO_RECORDS:
        return layout.zenodo(layout.ZENODO_RECORDS[name], name)
    if layout.MDI_EXPORT.fullmatch(name):
        with tarfile.open(path, "r:") as archive:
            member = archive.next()
            if member is not None and member.isfile():
                return layout.mdi_continuum(name, member.name, stream)
        raise ValueError(f"no SOHO MDI FITS member in {path}")
    cards = headers(path)
    official = str(cards.get("FILENAME", ""))
    if (layout.EUVI.match(name) or layout.EUVI.match(official)) and cards.get("BUNIT") == "PhotonFlux" and "CALFAC" in cards:
        raise ValueError(f"calibrated EUVI is not the original archive image: {path}")
    if layout.EUVI.match(name) and "WAVELNTH" in cards:
        return layout.euvi(name, int(cards["WAVELNTH"]), stream)
    if layout.PHI.match(official):
        return layout.phi(official, release)
    if layout.EUI.match(official):
        return layout.eui(official, stream, _eui_provider(path, official))
    if layout.EUVI.match(official) and "WAVELNTH" in cards:
        return layout.euvi(official, int(cards["WAVELNTH"]), stream)
    if layout.AIA_SYNOPTIC.fullmatch(official):
        return layout.aia_synoptic(official, stream)

    drms_id = str(cards.get("DRMS_ID", ""))
    series = drms_id.partition(":")[0]
    if series in layout.SYNOPTIC_SEGMENTS and "CAR_ROT" in cards:
        return layout.synoptic_magnetogram(drms_id, int(cards["CAR_ROT"]))
    if match := layout.HMI_POLFIL.fullmatch(name):
        identity = f"hmi.synoptic_mr_polfil_720s:{match['recnum']}:Mr_polfil"
        return layout.synoptic_magnetogram(identity, int(match["rotation"]))
    if name == "adapt.fits.gz":
        return layout.adapt_gong(_adapt_alias(path, cards))
    if drms_id and "T_REC" in cards:
        wavelength = cards.get("WAVELNTH") if series.lower().startswith("aia.") else None
        return layout.jsoc(drms_id, str(cards["T_REC"]), wavelength, stream)
    if _sharp_cea(path, cards):
        return layout.sharp_cea(name, stream)
    if cards.get("TELESCOP") == "SOHO" and cards.get("DETECTOR") in {"C2", "C3"}:
        if name.startswith("idoc_level1_") and name == f"idoc_level1_{official}.gz":
            return layout.lasco(f"{official}.gz", str(cards["DETECTOR"]), _observation_date(cards), stream, provider="idoc")
        if layout.LASCO.fullmatch(name):
            return layout.lasco(name, str(cards["DETECTOR"]), _observation_date(cards), stream)

    if renamed := RENAMED_DOWNLOAD.fullmatch(name):
        name = renamed["name"]
    if layout.SXI.fullmatch(name) and str(cards.get("INSTRUME", "")).startswith("SXI"):
        return layout.sxi(name, stream)
    if layout.SXI_INDEX.fullmatch(name) and cards.get("ORIGIN") == "NGDC":
        return layout.sxi(name, stream)
    if layout.TRACE.fullmatch(name) and cards.get("TELESCOP") == "TRACE":
        return layout.trace_mosaic(name, stream)
    if layout.XRT.fullmatch(name) and cards.get("INSTRUME") == "XRT":
        if truncated(path):
            raise ValueError(f"partial Hinode XRT FITS: {path}")
        return layout.xrt(name, stream)
    if layout.MDI_CONTINUUM.fullmatch(name) and cards.get("INSTRUME") == "MDI":
        return layout.mdi_continuum(name, stream=stream)
    raise ValueError(f"cannot identify {path}")


def _observation_date(cards: dict) -> str:
    return str(cards.get("DATE-OBS") or cards.get("DATE_OBS") or "")


def declared_length(path: Path, limit: int = 64) -> int | None:
    """The file length its own FITS headers declare (every HDU's header blocks plus its padded data), or None when it is not FITS.
    A file shorter than this was cut off, for example by an interrupted download."""
    total = 0
    with open(path, "rb") as stream:
        for index in range(limit):
            hdu = _header(stream, b"SIMPLE  " if index == 0 else b"XTENSION")
            if hdu is None:
                return total or None
            cards, header_size = hdu
            padded = _data_length(cards)
            total += header_size + padded
            stream.seek(padded, 1)
            if not stream.read(1):
                return total
            stream.seek(-1, 1)
    return total


def truncated(path: Path) -> bool:
    """True when the file is shorter than its headers declare."""
    length = declared_length(path)
    return length is not None and Path(path).stat().st_size < length


FITS_SUFFIXES = (".fits", ".fts", ".fit")


def cut_off(roots, sizes: set[int] | None = None) -> list[dict]:
    """Every FITS file under the roots that is shorter than its headers declare. With `sizes`, only files of those lengths are opened."""
    import os

    found = []
    for root in roots:
        for folder, _, names in os.walk(root):
            for name in names:
                if not name.lower().endswith(FITS_SUFFIXES):
                    continue
                path = Path(folder) / name
                size = path.stat().st_size
                if sizes is not None and size not in sizes:
                    continue
                length = declared_length(path)
                if length is not None and size < length:
                    found.append({"path": str(path), "size": size, "declared": length})
    return found
