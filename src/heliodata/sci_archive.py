"""Science (SCI) holdings from 2024-01-01 onward in the canonical raw archive (D:/raw): the full listing, its expected size, and what
is already held. PHOMAP 935ed7c1^:docs/SCI_ARCHIVE.md describes the products; this module only lists and measures, it downloads nothing.

Every NRT product has one science counterpart (2026-11-12 user decision):

    HMI                 hmi.M_720s magnetogram at each whole TAI hour, QUALITY == 0 only
    AIA304/193/171      aia.lev1_euv_12s image nearest (T_OBS, within 12 s) to each of those HMI records, QUALITY == 0
    PHI                 every SOAR PHI-FDT L2 blos file, all releases and versions
    EUI174/EUI304       every SOAR EUI-FSI L2 image file, all versions (image-short excluded); the hourly choice (304 anchor,
                        174 nearest it, every version of a chosen observation), ±1 day, ±3 h and ±30 min of PHI are compared on the page
    EUVI304/195/171     every STEREO-A EUVI science image without missing blocks; download keeps the hourly choice
                        (mark_hourly: the 304 nearest each whole UTC hour within ±30 min, the 171 and 195 nearest that 304)
    daily, polfil       hmi.mrdailysynframe_720s, hmi.mrdailysynframe_polfil_720s
    synoptic(-polfil)   hmi.Synoptic_Mr_720s, hmi.synoptic_mr_polfil_720s, every rotation that overlaps the period
    gong-zqs, gong-nqs  NSO GONG QR archive (hourly mrzqs, rotation mrnqs)
    adapt-gong/-hmi     NSO ADAPT gong/ and hmi-los/, Carrington frame
    adapt-hmi-phi       NSO ADAPT special/fdt_preliminary_runs/v3/hmi_fdt/ (the definitive counterpart of NRT hmi-fdtl)

Two NRT map series are listed beside their science counterparts because the archive comparison maps (sci_map_figures) use the
latest map of either at each hour (2026-11-23 user decision): the science daily map is one per day and arrives weeks late, the
science ADAPT-HMI-PHI is one per day and ends 2026-08-15.

    polfil-nrt          hmi.mrdailysynframe_polfil_720s_nrt (hourly), the same targets the NRT hmimap collector writes
    adapt-hmi-phi-nrt   NSO ADAPT hmi-fdtl/ (twice a day), the same targets the NRT adapt collector writes

Each listed file is one row of `<archive>/manifests/sci-archive/sci-archive.sqlite3` with its rawarchive.layout target path, its
size (exact from SOAR, otherwise estimated from held files of the same product) and whether that target already holds it.
JSOC requests go through heliodata.jsoc and its guard.
"""
from __future__ import annotations

import bisect
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from math import ceil
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

UTC = timezone.utc
START = datetime(2024, 1, 1, tzinfo=UTC)
TAI_UTC = timedelta(seconds=37)
AIA_MATCH_SECONDS = 12.0
AIA_SHIFTS = (-24, -12, 0)  # seconds; AIA T_REC slots that bracket an HMI T_OBS, about 45 s before the whole TAI hour (UTC)
AIA_WAVES = (304, 193, 171)
EUVI_WAVES = (304, 195, 171)
DAILY = {"daily": ("hmi.mrdailysynframe_720s", "data"), "polfil": ("hmi.mrdailysynframe_polfil_720s", "Mr_polfil")}
SYNOPTIC = {"synoptic": ("hmi.Synoptic_Mr_720s", "synopMr"), "synoptic-polfil": ("hmi.synoptic_mr_polfil_720s", "Mr_polfil")}
ADAPT_BASE = "https://gong.nso.edu/adapt/maps/"
DAILY_NRT = {"polfil-nrt": ("hmi.mrdailysynframe_polfil_720s_nrt", "Mr_polfil")}
ADAPT_FOLDERS = {"adapt-gong": ("gong", True), "adapt-hmi": ("hmi-los", True),
                 "adapt-hmi-phi": ("special/fdt_preliminary_runs/v3/hmi_fdt", False),
                 "adapt-hmi-phi-nrt": ("hmi-fdtl", False)}  # (folder, has year subfolders)
ADAPT_LAYOUT = {"adapt-hmi-phi-nrt": "hmi-phi-nrt"}  # the NRT hmi-fdtl run beside the science v3 run in "hmi-phi"  # rawarchive product folder when it is not the key without "adapt-"
ADAPT_NAME = re.compile(r"adapt4(?P<frame>[01])\w*_(?P<time>\d{12})_.*\.fts(?:\.gz)?")
GONG_NAME = re.compile(r"mr(?P<kind>zqs|nqs)(?P<t>\d{6}t\d{4})c(?P<cr>\d{4})_\d{3}\.fits\.gz")
SOLO_TIME = re.compile(r"_(\d{8}T\d{6})")
# (group, key, label, spacecraft class), in the order of the NRT report page.
PRODUCTS = (("Disk", "HMI", "SDO · HMI LOS", "sdo"), ("Disk", "AIA304", "SDO · AIA 304", "sdo"), ("Disk", "AIA193", "SDO · AIA 193", "sdo"),
            ("Disk", "AIA171", "SDO · AIA 171", "sdo"), ("Disk", "EUVI304", "STA · EUVI 304", "sta"),
            ("Disk", "EUVI195", "STA · EUVI 195", "sta"), ("Disk", "EUVI171", "STA · EUVI 171", "sta"),
            ("Disk", "PHI", "SO · PHI-FDT LOS", "so"), ("Disk", "EUI304", "SO · EUI-FSI 304", "so"), ("Disk", "EUI174", "SO · EUI-FSI 174", "so"),
            ("Map", "daily", "HMI daily (mr)", "map"), ("Map", "polfil", "HMI daily (mr, polfil)", "map"),
            ("Map", "gong-zqs", "GONG hourly (mrzqs)", "map"), ("Map", "adapt-gong", "ADAPT-GONG", "map"),
            ("Map", "adapt-hmi", "ADAPT-HMI", "map"), ("Map", "adapt-hmi-phi", "ADAPT-HMI-PHI (v3 hmi_fdt)", "map"),
            ("Map", "polfil-nrt", "HMI daily (mr, polfil, NRT)", "map"),
            ("Map", "adapt-hmi-phi-nrt", "ADAPT-HMI-PHI (NRT hmi-fdtl)", "map"),
            ("CR Map", "synoptic", "HMI synoptic (mr)", "map"), ("CR Map", "synoptic-polfil", "HMI synoptic (mr, polfil)", "map"),
            ("CR Map", "gong-nqs", "GONG synoptic (mrnqs)", "map"))
KEYS = tuple(key for _, key, _, _ in PRODUCTS)
# Where held files of a product with no held science file yet show its typical size (the NRT counterpart has the same format).
SIZE_FALLBACK = {"daily": "map/hmi/mrdailysynframe_720s_nrt", "polfil": "map/hmi/mrdailysynframe_polfil_720s_nrt",
                 "adapt-hmi-phi": "map/adapt/hmi-phi", "adapt-hmi-phi-nrt": "map/adapt/hmi-phi-nrt",
                 "polfil-nrt": "map/hmi/mrdailysynframe_polfil_720s_nrt", "EUVI195": "sci/sta/euvi/L0/195/ssc", "AIA193": "sci/sdo/aia/lev1_euv_12s/193/jsoc",
                 "AIA171": "sci/sdo/aia/lev1_euv_12s/171/jsoc"}
SCHEMA = """
CREATE TABLE IF NOT EXISTS items (key TEXT NOT NULL, name TEXT NOT NULL, observed REAL NOT NULL, bytes INTEGER, exact INTEGER NOT NULL,
  target TEXT NOT NULL, source TEXT NOT NULL, scope TEXT NOT NULL, held INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'listed',
  error TEXT, updated REAL NOT NULL, tries INTEGER NOT NULL DEFAULT 0, hourly INTEGER, offset_s REAL, PRIMARY KEY (key, name));
CREATE INDEX IF NOT EXISTS items_observed ON items (key, observed);
CREATE TABLE IF NOT EXISTS scopes (scope TEXT PRIMARY KEY, listed REAL, count INTEGER, note TEXT, error TEXT);
"""


def archive() -> Path:
    from .raw_moves import ARCHIVE

    return Path(ARCHIVE)


def database(root: Path | None = None) -> Path:
    return (root or archive()) / "manifests" / "sci-archive" / "sci-archive.sqlite3"


def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=60)
    db.executescript(SCHEMA)
    columns = {row[1] for row in db.execute("PRAGMA table_info(items)")}
    for name, kind in (("tries", "INTEGER NOT NULL DEFAULT 0"), ("hourly", "INTEGER"), ("offset_s", "REAL")):
        if name not in columns:
            db.execute(f"ALTER TABLE items ADD COLUMN {name} {kind}")
    return db


def months(start: datetime, stop: datetime) -> list[tuple[datetime, datetime]]:
    """[first, next) of every UTC calendar month overlapping [start, stop), the last cut at stop."""
    out, first = [], start.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    while first < stop:
        following = (first + timedelta(days=32)).replace(day=1)
        out.append((max(first, start), min(following, stop)))
        first = following
    return out


def _tai(moment: datetime) -> str:
    return (moment.astimezone(UTC) + TAI_UTC).strftime("%Y.%m.%d_%H:%M:%S_TAI")


def _hours(first: datetime, stop: datetime) -> tuple[datetime, datetime] | None:
    """First and last whole hour in [first, stop)."""
    hour = first.replace(minute=0, second=0, microsecond=0)
    hour += timedelta(hours=1) if hour < first else timedelta()
    last = (stop - timedelta(microseconds=1)).replace(minute=0, second=0, microsecond=0)
    return (hour, last) if hour <= last else None


def _rows(ds: str, key: str) -> list[dict]:
    from . import jsoc

    payload = jsoc._jsoc_info({"op": "rs_list", "ds": ds, "key": key})
    if int(payload.get("status", 0)):
        raise RuntimeError(f"JSOC list failed for {ds}: {payload.get('error', payload)}")
    return [jsoc._keyword_map(row) for row in jsoc._record_rows_from_payload(payload)]


def _jsoc_item(key: str, series: str, recnum: str, segment: str, t_rec: str, observed: datetime, scope: str, *,
               wavelength: int | None = None, rotation: int | None = None, day: datetime | None = None) -> dict:
    from rawarchive.layout import jsoc, jsoc_name, map_file

    drms = f"{series}:{recnum}:{segment}"
    if rotation is not None or day is not None:
        target = map_file("hmi", series.split(".", 1)[1], jsoc_name(drms), day=day.date() if day else None, rotation=rotation)
    else:
        target = jsoc(drms, t_rec, wavelength)
    return {"key": key, "name": jsoc_name(drms), "observed": observed.timestamp(), "bytes": None, "exact": 0, "target": str(target),
            "source": {"kind": "jsoc", "series": series, "recnum": recnum, "segment": segment, "t_rec": t_rec}, "scope": scope}


def _aia_time(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def list_sdo(first: datetime, stop: datetime, scope: str, aia: bool = True) -> tuple[list[dict], str]:
    """HMI LOS at every whole TAI hour of [first, stop) with QUALITY == 0, and (with `aia`) the AIA 304/193/171 nearest to each."""
    from . import jsoc

    hours = _hours(first, stop)
    if hours is None:
        return [], "no whole hour"
    rows = _rows(f"hmi.M_720s[{hours[0]:%Y.%m.%d_%H:%M:%S}_TAI-{hours[1]:%Y.%m.%d_%H:%M:%S}_TAI@1h]", "T_REC,T_OBS,QUALITY,*recnum*")
    items, hmi, rejected = [], [], 0
    for row in rows:
        observed = jsoc._parse_jsoc_tai_utc(row.get("T_OBS", ""))
        if observed is None or not jsoc.hmi_quality_allowed(row.get("QUALITY"), allowed_bits=0):
            rejected += 1
            continue
        hmi.append(observed)
        items.append(_jsoc_item("HMI", "hmi.M_720s", row["*recnum*"], "magnetogram", row["T_REC"], observed, scope))
    if not aia:
        return items, f"HMI {len(hmi)} kept, {rejected} QUALITY != 0; AIA not listed"
    candidates: dict[int, list[tuple[datetime, dict]]] = {wave: [] for wave in AIA_WAVES}
    for shift in AIA_SHIFTS:
        begin, end = (hour - TAI_UTC + timedelta(seconds=shift) for hour in hours)
        for row in _rows(f"aia.lev1_euv_12s[{begin:%Y-%m-%dT%H:%M:%S}Z-{end:%Y-%m-%dT%H:%M:%S}Z@1h][{','.join(map(str, AIA_WAVES))}]",
                         "T_REC,T_OBS,QUALITY,WAVELNTH,*recnum*"):
            if jsoc.hmi_quality_allowed(row.get("QUALITY"), allowed_bits=0) and row.get("T_OBS"):
                candidates[int(row["WAVELNTH"])].append((_aia_time(row["T_OBS"]), row))
    missing = 0
    for wave, found in candidates.items():
        found.sort(key=lambda pair: pair[0])
        times = [moment for moment, _ in found]
        for observed in hmi:
            index = bisect.bisect_left(times, observed)
            near = [found[i] for i in (index - 1, index) if 0 <= i < len(found)]
            best = min(near, key=lambda pair: abs((pair[0] - observed).total_seconds()), default=None)
            if best is None or abs((best[0] - observed).total_seconds()) > AIA_MATCH_SECONDS:
                missing += 1
                continue
            row = best[1]
            items.append(_jsoc_item(f"AIA{wave}", "aia.lev1_euv_12s", row["*recnum*"], "image", row["T_REC"], best[0], scope, wavelength=wave))
    return items, f"HMI {len(hmi)} kept, {rejected} QUALITY != 0; AIA without a match within {AIA_MATCH_SECONDS:g} s: {missing}"


def phi_release(name: str) -> str | None:
    """MPS PHI-FDT L2 data release of a file from its observation year and version (MPS release notes): 2024 V01 is R3, 2024-2025
    V03 is R4, 2026 V03 is R5. Others stay with an unknown release (rawarchive files them under soar-V<version>)."""
    match = re.search(r"_(\d{4})\d{4}T\d{6}_V(\d+)", name)
    if match is None:
        return None
    year, version = int(match[1]), int(match[2])
    if version == 1 and year == 2024:
        return "R3"
    if version == 3 and year in (2024, 2025):
        return "R4"
    if version == 3 and year == 2026:
        return "R5"
    return None


def phi_target(name: str, root: Path) -> PurePosixPath:
    """The archived copy under any release folder if there is one, else the release the rule gives."""
    from rawarchive.layout import phi

    relative = phi(name, phi_release(name))
    product = root.joinpath(*relative.parts[:5])
    for held in product.glob("*/" + "/".join(relative.parts[6:])):
        return PurePosixPath(held.relative_to(root).as_posix())
    return relative


def list_phi_held(first: datetime, stop: datetime, scope: str, root: Path) -> tuple[list[dict], str]:
    """PHI-FDT L2 blos files of [first, stop) already in the archive (every release folder), for when SOAR cannot be listed: the
    EUI rules read only their observation times (2026-11-14, SOAR down)."""
    items = []
    for path in sorted((root / "sci" / "so" / "phi" / "L2" / "blos").glob(f"R*/{first:%Y}/**/solo_L2_phi-fdt-blos_*")):
        stamp = datetime.strptime(SOLO_TIME.search(path.name)[1], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
        if first <= stamp < stop:
            items.append({"key": "PHI", "name": path.name, "observed": stamp.timestamp(), "bytes": path.stat().st_size, "exact": 1,
                          "target": path.relative_to(root).as_posix(), "source": {"kind": "held"}, "scope": scope})
    return items, f"{len(items)} held PHI L2 files"


def _tap(query):
    """Rows of one SOAR TAP ADQL query and the query URL."""
    from urllib.parse import urlencode
    from .network_retry import retry_network
    from .remote_products import SOAR_TAP, _read_json
    url = SOAR_TAP + '?' + urlencode({'REQUEST': 'doQuery', 'LANG': 'ADQL',
                                     'FORMAT': 'json', 'QUERY': query, 'MAXREC': 100000})
    payload = retry_network(lambda: _read_json(url), attempts=2)
    if not isinstance(payload.get('metadata'), list) or not isinstance(payload.get('data'), list):
        raise ValueError('Invalid SOAR response table')  # noqa: TRY004 -- invalid remote content
    names = [c['name'] for c in payload['metadata']]
    return [dict(zip(names, row, strict=True)) for row in payload['data']], url


def list_soar(instrument: str, first: datetime, stop: datetime, scope: str, root: Path) -> tuple[list[dict], str]:
    """SOAR's PHI-FDT L2 blos files of [first, stop). Only PHI is listed from SOAR (EUI comes from the SIDC only)."""
    from .remote_products import soar_filename_url

    if instrument != "PHI":
        raise ValueError("Only PHI is listed from SOAR; EUI comes from the SIDC (list_sidc_eui)")
    prefixes = (("PHI", "phi-fdt-blos"),)
    items, notes = [], []
    for key, prefix in prefixes:
        where = f"instrument='{instrument}' AND processing_level='L2' AND file_name LIKE 'solo_L2_{prefix}_{first:%Y%m}%'"
        expected = int(_tap(f"SELECT count(*) AS n FROM v_public_files WHERE {where}")[0][0]["n"])
        rows, url = _tap(f"SELECT file_name,file_size FROM v_public_files WHERE {where}")
        if len(rows) != expected:
            raise ValueError(f"SOAR truncated {prefix} {first:%Y-%m}: expected {expected}, got {len(rows)}")
        for row in rows:
            name = row["file_name"]
            stamp = datetime.strptime(SOLO_TIME.search(name)[1], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
            if not first <= stamp < stop:
                continue
            target = phi_target(name, root)
            items.append({"key": key, "name": name, "observed": stamp.timestamp(), "bytes": int(row["file_size"]), "exact": 1,
                          "target": str(target), "source": {"kind": "soar", "url": soar_filename_url(name)}, "scope": scope})
        notes.append(f"{prefix} {expected}")
    return items, ", ".join(notes)


# EUI L2 is listed from the SIDC, the EUI team's archive (EUI Data Release 7.0, DOI 10.24414/djgv-ff95, and the data appended to
# it; 2026-11-13 user decision): its catalogue (https://www.sidc.be/EUI/data/metadata.zip, unpacked to SIDC_CATALOG) up to its
# last observation, the SIDC day folders after it. EUI is kept from the SIDC only (user decision 2026-11-23): the SOAR EUI
# listing and the SOAR copies are gone, every EUI target is a sidc-V<version> folder.
SIDC_L2 = "https://data.observatory.be/science/solo/eui/L2/"  # where https://www.sidc.be/EUI/data/L2/ redirects
SIDC_PRODUCTS = (("EUI304", "eui-fsi304-image"), ("EUI174", "eui-fsi174-image"))
SIDC_NAME = re.compile(r"solo_L2_eui-fsi(?:304|174)-image_\d{8}T\d{6,9}_V\d+\.fits")


def sidc_catalog(root: Path | None = None) -> Path:
    return (root or archive()) / "manifests" / "sidc-eui" / "metadata.db"


def sidc_url(name: str) -> str | None:
    """The SIDC address of an EUI L2 file (its observation day is in the name), None for another name."""
    found = re.match(r"solo_L2_eui-[a-z0-9]+-[a-z-]+_(\d{4})(\d{2})(\d{2})T", name)
    return f"{SIDC_L2}{found[1]}/{found[2]}/{found[3]}/{name}" if found else None


def _sidc_day(day: datetime) -> list[str]:
    """Names of the regular FSI 304/174 L2 images in one SIDC day folder."""
    from urllib.request import Request, urlopen

    request = Request(f"{SIDC_L2}{day:%Y/%m/%d}/", headers={"User-Agent": "PHOMAP/0.4"})
    try:
        with urlopen(request, timeout=60) as response:
            page = response.read().decode("utf-8", "replace")
    except OSError as exc:
        if getattr(exc, "code", None) == 404:
            return []
        raise
    return sorted(set(SIDC_NAME.findall(page)))


def list_sidc_eui(first: datetime, stop: datetime, scope: str, root: Path, catalog: Path | None = None, day_listing=None
                  ) -> tuple[list[dict], str]:
    """Every regular FSI 304 and 174 L2 image of [first, stop) the SIDC keeps, with the catalogue's CHECKSUM and DATASUM of its
    image (ZHECKSUM, ZDATASUM in the file) where the catalogue reaches; mark_hourly then marks the choice."""
    from rawarchive.layout import eui

    catalog = catalog or sidc_catalog(root)
    day_listing = day_listing or _sidc_day
    found: dict[str, tuple[str | None, str | None]] = {}
    with closing(sqlite3.connect(f"file:{catalog.as_posix()}?mode=ro", uri=True)) as cat:
        end = cat.execute("SELECT MAX(\"date-beg\") FROM fits_file WHERE level='L2'").fetchone()[0]
        covered = datetime.fromisoformat(end[:10]).replace(tzinfo=UTC)  # days before this one are complete in the catalogue
        for _, prefix in SIDC_PRODUCTS:
            for name, checksum, datasum in cat.execute("SELECT filename, checksum, datasum FROM fits_file WHERE filename GLOB ?",
                                                       (f"solo_L2_{prefix}_{first:%Y%m}*",)):
                found[name] = (checksum, datasum)
    day = max(first, covered)
    days = 0
    while day < stop:
        for name in day_listing(day):
            found.setdefault(name, (None, None))
        day, days = day + timedelta(days=1), days + 1
    items = []
    for name, (checksum, datasum) in found.items():
        stamp = datetime.strptime(SOLO_TIME.search(name)[1], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
        if not first <= stamp < stop:
            continue
        key = "EUI304" if "fsi304" in name else "EUI174"
        target = eui(name, "sci", "sidc")
        items.append({"key": key, "name": name, "observed": stamp.timestamp(), "bytes": None, "exact": 0, "target": str(target),
                      "source": {"kind": "sidc", "url": sidc_url(name), "checksum": checksum, "datasum": datasum}, "scope": scope})
    return items, f"{len(items)} FSI images (catalogue to {end[:10]}, {days} day folders after it)"




HOURLY = {"EUVI": ("EUVI304", ("EUVI195", "EUVI171")), "EUI": ("EUI304", ("EUI174",))}  # family: (anchor, others)


def hourly_choice(times: dict[str, list[float]], first: float, stop: float, anchor: str, others: tuple[str, ...]
                  ) -> tuple[dict[str, dict[float, float]], int]:
    """At each whole UTC hour H of [first, stop): the `anchor` observation nearest H in [H - 30 min, H + 30 min), then for each of
    `others` the observation nearest that anchor in the same window (2026-11-12 user rule). `times` holds each product's sorted
    observation times (unix seconds). Returns product -> {chosen time: offset in seconds} (the anchor's offset from H, the others'
    from their anchor) and the number of hours without an anchor."""

    def nearest(key, moment, low, high):
        found = times.get(key, [])
        index = bisect.bisect_left(found, moment)
        near = [found[i] for i in (index - 1, index) if 0 <= i < len(found) and low <= found[i] < high]
        return min(near, key=lambda t: abs(t - moment), default=None)

    chosen: dict[str, dict[float, float]] = {key: {} for key in (anchor, *others)}
    empty, hour = 0, float(-(-first // 3600) * 3600)
    while hour < stop:
        low, high = hour - 1800, hour + 1800
        center = nearest(anchor, hour, low, high)
        if center is None:
            empty += 1
        else:
            chosen[anchor][center] = center - hour
            for key in others:
                match = nearest(key, center, low, high)
                if match is not None:
                    chosen[key][match] = match - center
        hour += 3600
    return chosen, empty


def mark_hourly(path: Path, start: datetime | None = None, stop: datetime | None = None) -> dict:
    """Mark the rows the hourly rule keeps (`hourly` = 1, with `offset_s`) for EUVI and EUI; every version of a chosen EUI
    observation is kept. Other rows of those products get `hourly` = 0. The hours run from `start` (default: the earlier of
    START and the first listed observation, so a period listed before START, 2022-2023 since 2026-11-14, keeps its choice)."""
    stop = stop or datetime.now(UTC)
    if start is None:
        with closing(connect(path)) as db:
            first = db.execute("SELECT MIN(observed) FROM items WHERE key IN ('EUVI304','EUVI195','EUVI171','EUI304','EUI174')"
                               ).fetchone()[0]
        start = min(START, datetime.fromtimestamp(first // 86400 * 86400, UTC)) if first is not None else START  # its UTC day
    out = {}
    with closing(connect(path)) as db, db:
        for family, (anchor, others) in HOURLY.items():
            keys = (anchor, *others)
            rows = db.execute(f"SELECT key, observed FROM items WHERE key IN ({','.join('?' * len(keys))})", keys).fetchall()
            times = {key: sorted({t for k, t in rows if k == key}) for key in keys}
            chosen, empty = hourly_choice(times, start.timestamp(), stop.timestamp(), anchor, others)
            db.execute(f"UPDATE items SET hourly=0, offset_s=NULL WHERE key IN ({','.join('?' * len(keys))})", keys)
            for key, picks in chosen.items():
                db.executemany("UPDATE items SET hourly=1, offset_s=? WHERE key=? AND observed=?",
                               [(offset, key, moment) for moment, offset in picks.items()])
            out[family] = {"hours_without_anchor": empty, **{key: len(picks) for key, picks in chosen.items()}}
    return out


def local_euvi304(path: Path, root: Path, start: datetime, stop: datetime) -> dict:
    """Summarize completed local Science files in [start, stop) and their UTC hourly coverage."""
    from rawarchive.layout import EUVI, euvi

    if start.tzinfo is None or stop.tzinfo is None or start >= stop:
        raise ValueError("Use timezone-aware start and stop times in increasing order")
    start, stop = start.astimezone(UTC), stop.astimezone(UTC)
    first, last = start.timestamp(), stop.timestamp()
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        catalog = {name: (observed, state) for name, observed, state in
                   db.execute("SELECT name, observed, state FROM items WHERE key='EUVI304'")}

    folder = root / euvi("20240101_000000_n4euA.fts", 304).parents[3]
    if not folder.is_dir():
        raise FileNotFoundError(folder)
    records = []
    for directory, _, _ in os.walk(folder):
        with os.scandir(directory) as entries:
            for entry in entries:
                match = EUVI.fullmatch(entry.name)
                if not match or match["sc"] != "A" or match["kind"] == "n7" or not entry.is_file():
                    continue
                if entry.name in catalog:
                    observed = catalog[entry.name][0]
                else:
                    observed = datetime.strptime(entry.name[:15], "%Y%m%d_%H%M%S").replace(tzinfo=UTC).timestamp()
                if first <= observed < last:
                    size = entry.stat().st_size
                    if size:
                        records.append((observed, size, entry.name not in catalog))
    records.sort()
    times = [t for t, _, _ in records]
    chosen, empty = hourly_choice({"304": sorted(set(times))}, first, last, "304", ())
    hours = sorted(t - offset for t, offset in chosen["304"].items())
    monthly = []
    for begin, end in months(start, stop):
        lo, hi = begin.timestamp(), end.timestamp()
        selected = records[bisect.bisect_left(times, lo):bisect.bisect_left(times, hi)]
        expected = ceil(hi / 3600) - ceil(lo / 3600)
        filled = bisect.bisect_left(hours, hi) - bisect.bisect_left(hours, lo)
        monthly.append(dict(month=begin.strftime("%Y-%m"), files=len(selected), bytes=sum(x[1] for x in selected),
                            hourly_slots=expected, filled_slots=filled, empty_slots=expected-filled))

    def utc_stamp(epoch):
        return datetime.fromtimestamp(epoch, UTC).isoformat()

    candidates = {}
    for name, (observed, state) in catalog.items():
        if first <= observed < last:
            hour = int((observed + 1800) // 3600) * 3600
            candidate = (abs(observed - hour), observed, name, state)
            if hour not in candidates or candidate < candidates[hour]:
                candidates[hour] = candidate
    covered = set(hours)
    gaps = []
    for hour in range(ceil(first / 3600) * 3600, ceil(last / 3600) * 3600, 3600):
        if hour in covered:
            continue
        gap = {"hour_utc": utc_stamp(hour)}
        if hour in candidates:
            _, observed, name, state = candidates[hour]
            gap.update(catalog_file=name, catalog_observed_utc=utc_stamp(observed), catalog_state=state)
        gaps.append(gap)

    return dict(start_utc=start.isoformat(), stop_utc_exclusive=stop.isoformat(), folder=str(folder),
                files=len(records), bytes=sum(size for _, size, _ in records), filename_times=sum(r[2] for r in records),
                first_observation=utc_stamp(times[0]) if times else None, last_observation=utc_stamp(times[-1]) if times else None,
                hourly_slots=len(hours)+empty, filled_slots=len(hours), empty_slots=empty, monthly=monthly, gaps=gaps)


def verify_euvi304_gaps(report: dict) -> None:
    """Classify local gaps against the official SSC Science summaries."""
    from .beacon_catalog import CatalogError
    from .stereo_catalog import discover_euvi

    start = datetime.fromisoformat(report["start_utc"])
    stop = datetime.fromisoformat(report["stop_utc_exclusive"])
    pending = {datetime.fromisoformat(gap["hour_utc"]).timestamp(): gap for gap in report["gaps"]}
    observations = {}
    checked, failures = [], []
    for begin, end in months(start, stop):
        if not any(begin.timestamp() < hour + 1800 and end.timestamp() > hour - 1800 for hour in pending):
            continue
        try:
            result = discover_euvi(begin, end, "science", timeout=15)
        except (OSError, CatalogError, ValueError) as error:
            failures.append({"start_utc": begin.isoformat(), "stop_utc": end.isoformat(), "error": str(error)})
            continue
        checked.extend({key: item[key] for key in ("url", "sha256", "last_modified")} for item in result["catalogs"])
        for row in (*result["records"], *result["excluded"]):
            if row["wavelength"] != 304:
                continue
            epoch = datetime.fromisoformat(row["observed_at"]).timestamp()
            hour = int((epoch + 1800) // 3600) * 3600
            if hour in pending:
                observations.setdefault(hour, []).append(row)
    for hour, gap in pending.items():
        rows = observations.get(hour, [])
        eligible = [row for row in rows if row["supported_filename"] and not row["missing_blocks_catalog"]]
        failed_window = any(datetime.fromisoformat(f["start_utc"]).timestamp() < hour + 1800
                            and datetime.fromisoformat(f["stop_utc"]).timestamp() > hour - 1800 for f in failures)
        if eligible:
            status = "eligible_science"
            closest = min(eligible, key=lambda row: (abs(datetime.fromisoformat(row["observed_at"]).timestamp()-hour),
                                                     row["observed_at"], row["filename"]))
            gap["provider_file"] = closest["filename"]
        elif failed_window:
            status = "unverified"
        elif rows:
            status = "excluded_science"
        else:
            status = "no_science_in_summary"
        gap.update(provider_status=status, provider_eligible=len(eligible),
                   provider_with_missing_blocks=sum(bool(row["missing_blocks_catalog"]) for row in rows),
                   provider_unsupported_name=sum(not row["supported_filename"] for row in rows))
    report["provider_check"] = {"summaries": checked, "failures": failures}


def list_euvi(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """Every STEREO-A EUVI science image 304/195/171 without missing blocks; mark_hourly then marks the hourly choice."""
    from rawarchive.layout import euvi

    from .stereo_catalog import discover_euvi

    found = discover_euvi(first, stop, "science")
    items, gaps = [], 0
    for row in found["records"]:
        wave = int(row["wavelength"])
        if wave not in EUVI_WAVES:
            continue
        if int(row.get("missing_blocks_catalog", 0)):
            gaps += 1
            continue
        observed = datetime.fromisoformat(row["observed_at"]).astimezone(UTC)
        items.append({"key": f"EUVI{wave}", "name": row["filename"], "observed": observed.timestamp(), "bytes": None, "exact": 0,
                      "target": str(euvi(row["filename"], wave)), "source": {"kind": "http", "url": row["url"]}, "scope": scope})
    return items, f"{len(items)} images, {gaps} with missing blocks left out, {len(found['excluded'])} unsupported names"


def list_daily(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    from . import jsoc

    items = []
    for key, (series, segment) in DAILY.items():
        for row in _rows(f"{series}[{_tai(first)}-{_tai(stop - timedelta(seconds=1))}]", "T_REC,*recnum*"):
            observed = jsoc._parse_jsoc_tai_utc(row["T_REC"])
            items.append(_jsoc_item(key, series, row["*recnum*"], segment, row["T_REC"], observed, scope, day=observed))
    return items, f"{len(items)} daily maps"


def list_daily_nrt(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """The hourly NRT daily synchronic frames (DAILY_NRT) in [first, stop), at the targets of the NRT hmimap collector."""
    from . import jsoc

    items = []
    for key, (series, segment) in DAILY_NRT.items():
        for row in _rows(f"{series}[{_tai(first)}-{_tai(stop - timedelta(seconds=1))}]", "T_REC,*recnum*"):
            observed = jsoc._parse_jsoc_tai_utc(row["T_REC"])
            items.append(_jsoc_item(key, series, row["*recnum*"], segment, row["T_REC"], observed, scope, day=observed))
    return items, f"{len(items)} NRT daily maps"


def rotation_span(cr: int) -> tuple[datetime, datetime]:
    from sunpy.coordinates.sun import carrington_rotation_time

    edges = carrington_rotation_time([cr, cr + 1])
    return edges[0].to_datetime(timezone=UTC), edges[1].to_datetime(timezone=UTC)


def list_synoptic(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    from sunpy.coordinates.sun import carrington_rotation_number

    low, high = int(carrington_rotation_number(first)), int(carrington_rotation_number(stop))
    items = []
    for key, (series, segment) in SYNOPTIC.items():
        for row in _rows(f"{series}[{low}-{high}]", "CAR_ROT,*recnum*"):
            cr = int(row["CAR_ROT"])
            items.append(_jsoc_item(key, series, row["*recnum*"], segment, str(cr), rotation_span(cr)[0], scope, rotation=cr))
    return items, f"CR {low}-{high}: {len(items)} maps"


def _links(url: str) -> list[str]:
    from .network_retry import retry_network
    from .remote_products import _archive_links

    return retry_network(lambda: _archive_links(url))


def _missing(exc: Exception) -> bool:
    return getattr(exc, "code", None) == 404


def list_gong(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    from rawarchive.layout import map_file

    from .remote_products import GONG_QR_ROOT

    urls = []
    day = first.replace(hour=0, minute=0, second=0, microsecond=0)
    while day < stop:
        try:
            urls += _links(f"{GONG_QR_ROOT}/zqs/{day:%Y%m}/mrzqs{day:%y%m%d}/")
        except Exception as exc:  # noqa: BLE001  a day without maps has no folder
            if not _missing(exc):
                raise
        day += timedelta(days=1)
    try:
        for sub in _links(f"{GONG_QR_ROOT}/nqs/{first:%Y%m}/"):
            if sub.endswith("/") and Path(urlparse(sub).path.rstrip("/")).name.startswith("mrnqs"):
                urls += _links(sub)
    except Exception as exc:  # noqa: BLE001
        if not _missing(exc):
            raise
    items = []
    for url in dict.fromkeys(urls):
        name = Path(urlparse(url).path).name
        match = GONG_NAME.fullmatch(name)
        if not match:
            continue
        stamp = datetime.strptime(match["t"], "%y%m%dt%H%M").replace(tzinfo=UTC)
        if not first <= stamp < stop:
            continue
        items.append({"key": f"gong-{match['kind']}", "name": name, "observed": stamp.timestamp(), "bytes": None, "exact": 0,
                      "target": str(map_file("gong", "mr" + match["kind"], name, day=stamp.date())), "source": {"kind": "http", "url": url},
                      "scope": scope})
    return items, f"{len(items)} GONG maps"


def list_adapt(key: str, first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """One ADAPT product's Carrington-frame maps (adapt40...) in [first, stop); the central-meridian frame repeats them."""
    from rawarchive.layout import map_file

    folder, yearly = ADAPT_FOLDERS[key]
    base = f"{ADAPT_BASE}{folder}/"
    urls = []
    for url in ([base + f"{first:%Y}/", base] if yearly else [base]):
        try:
            urls += _links(url)
        except Exception as exc:  # noqa: BLE001  the current year may still sit at the product root
            if not _missing(exc):
                raise
    items = []
    for url in dict.fromkeys(urls):
        name = Path(urlparse(url).path).name
        match = ADAPT_NAME.fullmatch(name)
        if not match or match["frame"] != "0":
            continue
        stamp = datetime.strptime(match["time"], "%Y%m%d%H%M").replace(tzinfo=UTC)
        if first <= stamp < stop:
            items.append({"key": key, "name": name, "observed": stamp.timestamp(), "bytes": None, "exact": 0,
                          "target": str(map_file("adapt", ADAPT_LAYOUT.get(key, key[len("adapt-"):]), name, day=stamp.date())),
                          "source": {"kind": "http", "url": url}, "scope": scope})
    return items, f"{len(items)} maps"


def scopes(start: datetime, stop: datetime, root: Path, only: set[str] | None = None, aia: bool = True) -> list[tuple[str, object]]:
    """(scope id, lister) of every listing that covers [start, stop). A finished month is listed once; the current one each run.
    `only` keeps the scopes of these families (the part before ':', e.g. {"sdo", "eui-sidc", "euvi"}); `aia` False lists SDO
    without AIA."""
    out = []
    for first, last in months(start, stop):
        tag = f"{first:%Y-%m}"
        out += [(f"sdo:{tag}", lambda f=first, l=last, s=f"sdo:{tag}": list_sdo(f, l, s, aia)),
                (f"phi:{tag}", lambda f=first, l=last, s=f"phi:{tag}": list_soar("PHI", f, l, s, root)),
                (f"eui-sidc:{tag}", lambda f=first, l=last, s=f"eui-sidc:{tag}": list_sidc_eui(f, l, s, root)),
                (f"euvi:{tag}", lambda f=first, l=last, s=f"euvi:{tag}": list_euvi(f, l, s)),
                (f"phi-held:{tag}", lambda f=first, l=last, s=f"phi-held:{tag}": list_phi_held(f, l, s, root)),
                (f"daily:{tag}", lambda f=first, l=last, s=f"daily:{tag}": list_daily(f, l, s)),
                (f"daily-nrt:{tag}", lambda f=first, l=last, s=f"daily-nrt:{tag}": list_daily_nrt(f, l, s)),
                (f"gong:{tag}", lambda f=first, l=last, s=f"gong:{tag}": list_gong(f, l, s))]
    for year in range(start.year, stop.year + 1):
        first, last = max(start, datetime(year, 1, 1, tzinfo=UTC)), min(stop, datetime(year + 1, 1, 1, tzinfo=UTC))
        for key in ("adapt-gong", "adapt-hmi"):
            out.append((f"{key}:{year}", lambda k=key, f=first, l=last, s=f"{key}:{year}": list_adapt(k, f, l, s)))
    out.append(("adapt-hmi-phi:all", lambda: list_adapt("adapt-hmi-phi", start, stop, "adapt-hmi-phi:all")))
    out.append(("adapt-hmi-phi-nrt:all", lambda: list_adapt("adapt-hmi-phi-nrt", start, stop, "adapt-hmi-phi-nrt:all")))
    out.append(("synoptic:all", lambda: list_synoptic(start, stop, "synoptic:all")))
    family = lambda scope: scope.split(":", 1)[0]  # noqa: E731
    return [item for item in out if (family(item[0]) in only if only is not None else family(item[0]) != "phi-held")]


def _open(scope: str, stop: datetime) -> bool:
    """A scope whose period may still grow: the current month or year, and the whole-period listings."""
    if scope.endswith(":all"):
        return True
    tag = scope.split(":", 1)[1]
    if len(tag) == 4:
        return int(tag) >= stop.year
    return tag >= f"{stop:%Y-%m}" or (stop - datetime.strptime(tag, "%Y-%m").replace(tzinfo=UTC)) < timedelta(days=62)


def refresh(path: Path, start: datetime = START, stop: datetime | None = None, root: Path | None = None, progress=print,
            relist: bool = False, only: set[str] | None = None, aia: bool = True) -> dict:
    """List every scope not yet listed (and every open one again); an error is kept and the scope retried next time."""
    root, stop = root or archive(), stop or datetime.now(UTC)
    done = failed = 0
    with closing(connect(path)) as db:
        listed = {scope for scope, error in db.execute("SELECT scope, error FROM scopes WHERE listed IS NOT NULL") if not error}
        for scope, lister in scopes(start, stop, root, only, aia):
            if scope in listed and not relist and not _open(scope, stop):
                continue
            try:
                items, note = lister()
            except Exception as exc:  # noqa: BLE001  one failed listing never stops the others
                db.execute("INSERT OR REPLACE INTO scopes VALUES (?,?,?,?,?)", (scope, None, None, None, f"{type(exc).__name__}: {exc}"))
                db.commit()
                failed += 1
                progress(f"{scope} failed: {exc}")
                continue
            now = time.time()
            with db:
                for item in items:
                    db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated) VALUES (?,?,?,?,?,?,?,?,?) "
                               "ON CONFLICT(key,name) DO UPDATE SET observed=excluded.observed, bytes=COALESCE(excluded.bytes, items.bytes), "
                               "exact=MAX(excluded.exact, items.exact), target=excluded.target, source=excluded.source, scope=excluded.scope",
                               (item["key"], item["name"], item["observed"], item["bytes"], item["exact"], item["target"],
                                json.dumps(item["source"]), item["scope"], now))
                db.execute("INSERT OR REPLACE INTO scopes VALUES (?,?,?,?,NULL)", (scope, now, len(items), note))
            done += 1
            progress(f"{scope}: {len(items)} ({note})")
    return {"listed": done, "failed": failed}


def held_on_f(sizes: dict[str, int]) -> dict[str, int]:
    """Let a file kept on F: (catalogue path f-raw/<target>, moved there from D: to free space) count as held at its D: target."""
    for path, size in list(sizes.items()):
        if path.startswith("f-raw/"):
            sizes.setdefault(path[len("f-raw/"):], size)
    return sizes


def mark_held(path: Path, root: Path | None = None) -> int:
    """Set `held` and the real size of every row whose target the raw catalogue (heliodata.raw_catalog, synced first) holds as a
    current file; clear it where the catalogue holds none. One catalogue read replaces a stat per row (2.1 million rows)."""
    import sqlite3

    from . import raw_catalog

    root = root or archive()
    raw_catalog.sync(root, progress=lambda line: None)
    with closing(sqlite3.connect(raw_catalog.database(root).as_uri() + "?mode=ro", uri=True)) as catalogue:
        sizes = dict(catalogue.execute("SELECT path, bytes FROM files WHERE kind='observation' AND status='current'"))
    held_on_f(sizes)
    changed = 0
    with closing(connect(path)) as db, db:
        for key, name, target, held, size in db.execute("SELECT key, name, target, held, bytes FROM items").fetchall():
            found = sizes.get(str(target).replace("\\", "/"))
            if found is not None:
                if not held or size != found:
                    db.execute("UPDATE items SET held=1, bytes=?, exact=1, state=CASE WHEN state='listed' THEN 'held' ELSE state "
                               "END WHERE key=? AND name=?", (found, key, name))
                    changed += not held
            elif held:
                db.execute("UPDATE items SET held=0, state='listed' WHERE key=? AND name=?", (key, name))
                changed += 1
    return changed


def _sample_size(folder: Path, limit: int = 60) -> float | None:
    sizes = []
    for directory, _, files in os.walk(folder):
        for name in files:
            if name.endswith((".part", ".json")):
                continue
            try:
                sizes.append(os.path.getsize(os.path.join(directory, name)))
            except OSError:
                continue
            if len(sizes) >= limit:
                return sum(sizes) / len(sizes)
    return sum(sizes) / len(sizes) if sizes else None


def product_folder(target: str) -> PurePosixPath:
    """The product folder of a layout target: the path above its date folders (YYYY/MM/DD) or rotation folder (CRnnnn)."""
    parts = PurePosixPath(str(target).replace("\\", "/")).parts[:-1]
    for index, part in enumerate(parts):
        if re.fullmatch(r"\d{4}|CR\d{4}", part):
            return PurePosixPath(*parts[:index])
    return PurePosixPath(*parts)


def typical_sizes(db: sqlite3.Connection, root: Path) -> dict[str, float | None]:
    """Mean size of each product: its held and exactly sized rows, else files already in its product folder (held outside this
    listing, e.g. another cadence), else held files of its NRT counterpart (SIZE_FALLBACK)."""
    out = {}
    for key in KEYS:
        mean, count = db.execute("SELECT AVG(bytes), COUNT(*) FROM items WHERE key=? AND exact=1 AND bytes IS NOT NULL", (key,)).fetchone()
        if count:
            out[key] = mean
            continue
        target = db.execute("SELECT target FROM items WHERE key=? LIMIT 1", (key,)).fetchone()
        mean = _sample_size(root / product_folder(target[0])) if target else None
        out[key] = mean if mean is not None else (_sample_size(root / SIZE_FALLBACK[key]) if key in SIZE_FALLBACK else None)
    return out


def phi_days(db: sqlite3.Connection) -> set[int]:
    return {int(t // 86400) for (t,) in db.execute("SELECT observed FROM items WHERE key='PHI'")}


def near_phi(observed: float, days: set[int], reach: int = 1) -> bool:
    """True when a PHI L2 observation falls on the same UTC day or within `reach` days of it."""
    day = int(observed // 86400)
    return any(day + shift in days for shift in range(-reach, reach + 1))


# EUI rules of a PHI L2 observation within ±reach (2026-11-12 user questions): rule -> (reach in seconds, summary field).
PHI_WINDOWS = {"phi-3h": (3 * 3600, "phi3h"), "phi-30m": (30 * 60, "phi30m")}


def within_phi(observed: float, times: list[float], reach_s: float = 3 * 3600) -> bool:
    """True when an observation of sorted `times` lies within ±`reach_s` seconds of `observed`."""
    index = bisect.bisect_left(times, observed - reach_s)
    return index < len(times) and times[index] <= observed + reach_s


def phi_times(db: sqlite3.Connection) -> list[float]:
    """The distinct PHI L2 observation times, sorted (versions of one observation share a time)."""
    return sorted({t for (t,) in db.execute("SELECT observed FROM items WHERE key='PHI'")})


PHI_NEAREST_REACH = 86400  # The "phi-nearest" EUI rule: ±1 day around each PHI L2 observation (2026-11-12 user question).


def nearest_choice(times: dict[str, list[float]], moments: list[float], reach: float, anchor: str, others: tuple[str, ...]
                   ) -> dict[str, dict[float, float]]:
    """For each moment M: the `anchor` observation nearest M within [M - reach, M + reach], then for each of `others` the
    observation nearest that anchor in the same window. Returns product -> {chosen time: offset in seconds} (the anchor's from M,
    the others' from their anchor); a time chosen by two moments keeps the smaller offset."""

    def nearest(key, moment, low, high):
        found = times.get(key, [])
        index = bisect.bisect_left(found, moment)
        near = [found[i] for i in (index - 1, index) if 0 <= i < len(found) and low <= found[i] <= high]
        return min(near, key=lambda t: abs(t - moment), default=None)

    def put(key, moment, offset):
        if moment not in chosen[key] or abs(offset) < abs(chosen[key][moment]):
            chosen[key][moment] = offset

    chosen: dict[str, dict[float, float]] = {key: {} for key in (anchor, *others)}
    for moment in moments:
        low, high = moment - reach, moment + reach
        center = nearest(anchor, moment, low, high)
        if center is None:
            continue
        put(anchor, center, center - moment)
        for key in others:
            match = nearest(key, center, low, high)
            if match is not None:
                put(key, match, match - center)
    return chosen


def eui_times(db: sqlite3.Connection) -> dict[str, list[float]]:
    return {key: sorted({t for (t,) in db.execute("SELECT observed FROM items WHERE key=?", (key,))}) for key in ("EUI304", "EUI174")}


def phi_nearest(db: sqlite3.Connection) -> dict[str, dict[float, float]]:
    """The EUI 304 nearest each PHI L2 observation within ±1 day, and the EUI 174 nearest that 304 in the same window."""
    return nearest_choice(eui_times(db), phi_times(db), PHI_NEAREST_REACH, "EUI304", ("EUI174",))


def phi_flags(db: sqlite3.Connection):
    """A function of an EUI row (product, observation time) giving, for each PHI-based EUI rule, whether the row satisfies it."""
    days, times, nearest = phi_days(db), phi_times(db), phi_nearest(db)
    return lambda key, observed: {"near-phi": near_phi(observed, days), "phi-nearest": observed in nearest.get(key, {}),
                                  **{rule: within_phi(observed, times, reach) for rule, (reach, _) in PHI_WINDOWS.items()}}


def _spread(values: list[float]) -> dict:
    values = sorted(abs(v) for v in values)
    return {"median_s": values[len(values) // 2] if values else None, "max_s": values[-1] if values else None}


def hourly_match(db: sqlite3.Connection, made: datetime, notes: dict[str, str]) -> dict:
    """How the hourly products pair, per channel: what each is matched against, how many slots got a match, how many did not,
    and the distance to the reference (median, max). HMI against the whole TAI hour (missing slots split into QUALITY != 0, from
    the listing notes, and no record); AIA against its HMI; the 304 of EUVI and EUI against the whole UTC hour; the other
    channels against their 304."""
    hours = int((made - START).total_seconds() // 3600)
    rejected = sum(int(m.group(1)) for scope, note in notes.items() if scope.startswith("sdo")
                   for m in [re.search(r"(\d+) QUALITY != 0", note)] if m)
    hmi = sorted(t for (t,) in db.execute("SELECT observed FROM items WHERE key='HMI'"))
    utc_hour = [min(t % 3600, 3600 - t % 3600) for t in hmi]  # T_OBS from the nearest whole UTC hour
    out = {"hours": hours, "HMI": {"against": "UTC 정각 (T_REC는 TAI 정각)", "slots": hours, "matched": len(hmi), "rejected": rejected,
                                   **_spread(utc_hour)}}
    for wave in AIA_WAVES:
        key = f"AIA{wave}"
        offsets = []
        for (t,) in db.execute("SELECT observed FROM items WHERE key=?", (key,)):
            index = bisect.bisect_left(hmi, t)
            offsets.append(min((abs(hmi[i] - t) for i in (index - 1, index) if 0 <= i < len(hmi)), default=0.0))
        out[key] = {"against": "HMI", "slots": len(hmi), "matched": len(offsets), **_spread(offsets)}
    for family, (anchor, others) in HOURLY.items():
        rows = {key: dict(db.execute("SELECT observed, offset_s FROM items WHERE key=? AND hourly=1", (key,)).fetchall())
                for key in (anchor, *others)}
        out[anchor] = {"against": "UTC 정각", "slots": hours, "matched": len(rows[anchor]), **_spread(list(rows[anchor].values()))}
        for key in others:
            out[key] = {"against": anchor, "slots": len(rows[anchor]), "matched": len(rows[key]), **_spread(list(rows[key].values()))}
    return out


def nearest_offsets(db: sqlite3.Connection) -> dict:
    """How far the phi-nearest choice lies: per channel the chosen observations, the median distance and how many lie within
    30 min, 3 h and 1 day (304 from its PHI observation, 174 from its 304), and the PHI observations with no 304 within ±1 day."""
    chosen, times, eui = phi_nearest(db), phi_times(db), eui_times(db)
    out = {"phi": len(times), "no_304": sum(not within_phi(t, eui["EUI304"], PHI_NEAREST_REACH) for t in times)}
    for key, offsets in chosen.items():
        values = sorted(abs(v) for v in offsets.values())
        out[key] = {"chosen": len(values), "median_s": values[len(values) // 2] if values else None,
                    **{label: sum(v <= limit for v in values) for label, limit in (("30m", 1800), ("3h", 10800), ("1d", 86400))}}
    return out


def phi_unmatched(db: sqlite3.Connection) -> dict:
    """For each EUI channel and PHI window: how many PHI L2 observations have no EUI observation of that channel within it."""
    times = phi_times(db)
    out = {"phi": len(times)}
    for key in ("EUI304", "EUI174"):
        eui = sorted({t for (t,) in db.execute("SELECT observed FROM items WHERE key=?", (key,))})
        out[key] = {rule: sum(not within_phi(t, eui, reach) for t in times) for rule, (reach, _) in PHI_WINDOWS.items()}
    return out


def phi_hourly(db: sqlite3.Connection, reach: float = 1800.0) -> dict:
    """Whether the hourly EUI choice pairs every PHI L2 observation, per channel: PHI observations with a chosen EUI observation
    within ±`reach` (`kept`), with none chosen but some EUI observation within ±`reach` that the hourly choice dropped (`rule`),
    and with no EUI observation within ±`reach` at all (`gap`), plus the distance from PHI to the nearest chosen observation."""
    times = phi_times(db)
    out = {"phi": len(times), "reach_s": reach}
    for key in ("EUI304", "EUI174"):
        chosen = sorted({t for (t,) in db.execute("SELECT observed FROM items WHERE key=? AND hourly=1", (key,))})
        every = sorted({t for (t,) in db.execute("SELECT observed FROM items WHERE key=?", (key,))})
        count = {"kept": 0, "rule": 0, "gap": 0}
        distance = []
        for t in times:
            index = bisect.bisect_left(chosen, t)
            near = min((abs(chosen[i] - t) for i in (index - 1, index) if 0 <= i < len(chosen)), default=None)
            if near is not None:
                distance.append(near)
            count["kept" if near is not None and near <= reach else "rule" if within_phi(t, every, reach) else "gap"] += 1
        out[key] = {**count, **_spread(distance)}
    return out


EUI_RULES = ("all", "hourly", "near-phi", *PHI_WINDOWS, "phi-nearest", "hourly+phi-nearest")
# The EUI rule of the plan (2026-11-12 user decision): the hourly choice plus the pair nearest each PHI L2 observation. The
# other rules are still counted for comparison in the summary JSON.
PLAN_RULE = "hourly+phi-nearest"


def is_eui(key: str) -> bool:
    return key.startswith("EUI") and not key.startswith("EUVI")


# Products left to a second stage (2026-11-12 user decision): stage 1 is the whole plan without them, JSOC bandwidth going to HMI;
# stage 2, once stage 1 is done, fetches only them. Their rows stay in the listing.
DEFERRED = frozenset({"AIA304", "AIA193", "AIA171"})


def kept(key: str, hourly: int | None, flags: dict, eui_rule: str, stage: int = 1) -> bool:
    """Whether a row is in the download plan of `stage`: stage 1 everything but the DEFERRED products, stage 2 only those; then
    EUVI by the hourly choice; EUI by `eui_rule` (all, hourly, or a PHI window whose flag phi_flags gives); all else."""
    if (key in DEFERRED) != (stage == 2):
        return False
    if key.startswith("EUVI"):
        return bool(hourly)
    if is_eui(key):
        if eui_rule == "hourly+phi-nearest":  # the hourly choice, plus the pair nearest each PHI L2 observation
            return bool(hourly) or bool(flags.get("phi-nearest"))
        return eui_rule == "all" or (eui_rule == "hourly" and bool(hourly)) or bool(flags.get(eui_rule))
    return True


def summary(path: Path, root: Path | None = None, free_bytes: int | None = None, reserve_bytes: int = 200 * 10**9) -> dict:
    """Counts and bytes per product and month for the full listing and for each selection (hourly choice, ±1 day, ±3 h and ±30 min of PHI), the
    remaining downloads under each EUI rule (EUVI always by the hourly choice), and the EUI rule in force: all EUI files when that
    fits the free space of the archive volume less `reserve_bytes`, otherwise EUI within ±1 day of PHI (2026-11-12 user rule)."""
    import shutil

    root = root or archive()
    free_bytes = shutil.disk_usage(root).free if free_bytes is None else free_bytes
    with closing(connect(path)) as db:
        sizes = typical_sizes(db, root)
        flags_of = phi_flags(db)
        products, monthly = {}, {}
        remaining = {rule: [0, 0.0] for rule in EUI_RULES}
        plan: dict[str, dict[str, list]] = {rule: {} for rule in EUI_RULES}
        for key, observed, size, exact, held, state, hourly in db.execute(
                "SELECT key, observed, bytes, exact, held, state, hourly FROM items"):
            size = float(size) if size is not None and exact else (sizes.get(key) or 0.0)
            row = products.setdefault(key, {"listed": 0, "held": 0, "bytes": 0.0, "held_bytes": 0.0, "estimated": 0, "failed": 0,
                                            "hourly_listed": 0, "hourly_bytes": 0.0, "hourly_held": 0,
                                            "near_listed": 0, "near_bytes": 0.0, "near_held": 0,
                                            **{f"{field}_{part}": 0 for _, field in PHI_WINDOWS.values()
                                               for part in ("listed", "bytes", "held")},
                                            "phinear_listed": 0, "phinear_bytes": 0.0, "phinear_held": 0})
            month = datetime.fromtimestamp(observed, UTC).strftime("%Y-%m")
            cell = monthly.setdefault(key, {}).setdefault(month, [0, 0])
            flags = flags_of(key, observed) if is_eui(key) else {}
            row["listed"] += 1
            row["bytes"] += size
            row["estimated"] += not exact
            row["failed"] += state == "failed"
            cell[0] += 1
            if held:
                row["held"] += 1
                row["held_bytes"] += size
                cell[1] += 1
            for name, flag in (("hourly", bool(hourly)), ("near", flags.get("near-phi")),
                               *((field, flags.get(rule)) for rule, (_, field) in PHI_WINDOWS.items()),
                               ("phinear", flags.get("phi-nearest"))):
                if flag:
                    row[f"{name}_listed"] += 1
                    row[f"{name}_bytes"] += size
                    row[f"{name}_held"] += held
            for rule in EUI_RULES:
                if kept(key, hourly, flags, rule):
                    want = plan[rule].setdefault(key, [0, 0.0, 0, 0.0])  # files, bytes, held files, held bytes
                    want[0] += 1
                    want[1] += size
                    want[2] += bool(held)
                    want[3] += size if held else 0.0
                    if not held:
                        remaining[rule][0] += 1
                        remaining[rule][1] += size
        scope_rows = db.execute("SELECT scope, listed, count, note, error FROM scopes ORDER BY scope").fetchall()
        unmatched = phi_unmatched(db)
        offsets = nearest_offsets(db)
        phi_pairs = phi_hourly(db)
        notes = {row[0]: row[3] for row in scope_rows if row[3]}
        matching = hourly_match(db, datetime.now(UTC), notes)
    rule = PLAN_RULE
    return {"made": datetime.now(UTC).isoformat(timespec="seconds"), "start": START.isoformat(), "free_bytes": free_bytes,
            "reserve_bytes": reserve_bytes, "remaining": remaining, "eui_rule": rule, "fits": remaining[rule][1] <= free_bytes - reserve_bytes, "sizes": sizes, "products": products,
            "monthly": monthly, "plan": plan, "phi_unmatched": unmatched, "phi_hourly": phi_pairs, "phi_nearest": offsets, "hourly_match": matching,
            "scopes": {"listed": sum(1 for s in scope_rows if s[1] and not s[4]), "failed": [(s[0], s[4]) for s in scope_rows if s[4]],
                       "notes": {s[0]: s[3] for s in scope_rows if s[3]}}}


def _day(t: float | None) -> str | None:
    return None if t is None else datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%d")


def coverage(path: Path, keys: tuple[str, ...] | None = None, gap_s: float = 86400.0, top: int = 3) -> dict:
    """What the archive holds of each product's download plan (`kept` under PLAN_RULE; the DEFERRED products under stage 2), read
    from the listing only: per product the planned and held files and observations, missing files by state, the first and last
    planned and held day, per year planned and held files, per product folder (level, channel, release or version) planned and
    held files, the UTC days with a planned file and with a held one, and the gaps longer than `gap_s` between held observations
    (the `top` longest, each with the planned files inside it: 0 means the source has none there). For HMI also the whole hours
    the listing notes left out as QUALITY != 0."""
    with closing(sqlite3.connect(f"file:{Path(path).as_posix()}?mode=ro", uri=True, timeout=60)) as db:
        flags_of = phi_flags(db)
        rows: dict[str, list] = {}
        for key, observed, held, state, hourly, target in db.execute(
                "SELECT key, observed, held, state, hourly, target FROM items ORDER BY key, observed"):
            if keys and key not in keys:
                continue
            if kept(key, hourly, flags_of(key, observed) if is_eui(key) else {}, PLAN_RULE, 2 if key in DEFERRED else 1):
                rows.setdefault(key, []).append((observed, bool(held), state, str(product_folder(target))))
        notes = dict(db.execute("SELECT scope, note FROM scopes WHERE note IS NOT NULL"))
    out = {}
    for key in [k for k in KEYS if k in rows] + sorted(set(rows) - set(KEYS)):
        found = rows[key]
        planned_t = [t for t, _, _, _ in found]
        held_t = sorted(t for t, held, _, _ in found if held)
        missing: dict[str, int] = {}
        years: dict[str, list[int]] = {}
        folders: dict[str, list[int]] = {}
        for t, held, state, folder in found:
            years.setdefault(_day(t)[:4], [0, 0])[0] += 1
            folders.setdefault(folder, [0, 0])[0] += 1
            if held:
                years[_day(t)[:4]][1] += 1
                folders[folder][1] += 1
            else:
                missing[state] = missing.get(state, 0) + 1
        gaps = []
        if held_t:
            edges = [planned_t[0], *held_t, planned_t[-1]]
            for begin, end in zip(edges, edges[1:]):
                if end - begin > gap_s:
                    inside = bisect.bisect_left(planned_t, end) - bisect.bisect_right(planned_t, begin)
                    gaps.append({"from": _day(begin), "to": _day(end), "days": round((end - begin) / 86400, 1), "planned_inside": inside})
        planned_days = {int(t // 86400) for t in planned_t}
        row = {"planned": len(found), "held": len(held_t), "observations": len(set(planned_t)), "held_observations": len(set(held_t)),
               "missing": missing, "first": _day(planned_t[0]), "last": _day(planned_t[-1]),
               "first_held": _day(held_t[0] if held_t else None), "last_held": _day(held_t[-1] if held_t else None),
               "span_days": int(planned_t[-1] // 86400) - int(planned_t[0] // 86400) + 1,
               "planned_days": len(planned_days), "held_days": len({int(t // 86400) for t in held_t}),
               "gaps": len(gaps), "longest_gaps": sorted(gaps, key=lambda g: -g["days"])[:top],
               "years": years, "folders": folders}
        if key == "HMI":
            row["quality_rejected"] = sum(int(m.group(1)) for scope, note in notes.items() if scope.startswith("sdo")
                                          for m in [re.search(r"(\d+) QUALITY != 0", note)] if m)
        out[key] = row
    return out
