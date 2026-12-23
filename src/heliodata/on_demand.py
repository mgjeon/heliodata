"""On-demand collections: the listers and the listing (on-demand.sqlite3) behind heliodata.collect, which projects run
themselves; the products below were requested before that command existed and are listed and fetched from here.

Each product is listed from its provider into ``<raw>/manifests/on-demand/on-demand.sqlite3`` (the heliodata.sci_archive
schema) and fetched by heliodata.sci_fetch.run, which gives every source its own lane, the JSOC guard, a byte rate and the raw
catalogue registration. Targets are the canonical rawarchive layout under ``f-raw/`` (the junction ``<raw>/f-raw`` to
``E:/raw``; user decisions 2026-12-08: D:, E: and F: hold data, D: is nearly full, and 2026-12-09: F: is for NRT, requested
data go to E:; 2026-12-23: a request too large for E: goes to F: with ``collect --drive F``), so the raw catalogue lists them
like any other original. A listed file the catalogue already holds under its own name (on D:, E: or F:) is marked held and never
fetched again. File names stay the provider's.

Products (AISFM Next request, 2026-12-09; PLAN 7):

    PHI-bmag/-binc/-bazi/-bamb/-icnt   SOAR PHI-FDT L2, 2022 on. Of each observation, the latest version, plus every version
                                       whose blos is held in a release folder (R3 and R4 process the same 2024 observations)
    PHI-LL02-icnt-soar                 SOAR PHI-FDT LL02 icnt, every version
    MDI                                JSOC mdi.fd_M_96m_lev182, every record of 2010-04-30 .. 2011-04-11 (QUALITY kept)
    HMI-S_720s, HMI-B_720s             JSOC hmi.S_720s (24 Stokes segments) and hmi.B_720s (27 segments) at 2022.03.08_07:00:00_TAI
    HMI-phasemaps                      JSOC hmi.phasemaps_extended phases of FSN_REC 203545043 and 180343843, HCAMID 2 and 3
    records                            the hmi.phasemaps_extended record list (FSN_REC, T_REC, HCAMID): `records`, a JSON file
                                       under f-raw/series/jsoc/
    The JSOC files carry their record's M=1 keywords written as the old SOLRES export did (heliodata.jsoc), not a JSOC export.

MERONA chain-comparison request (2026-12-09, PLAN 2):

    GONG-zqs                           NSO GONG hourly mrzqs maps, 2019-08-18 .. 2019-10-31
    ADAPT-gong-noon                    NSO ADAPT GONG maps of 2020 made at 12:00 UTC (one a day, 12 realizations in each file)

MAGSOLARWIND request (user direction 2026-12-11): MDIT-generated EUV against observed AIA at 12 UT, MDIT test months:

    AIA211-noon                        JSOC aia.lev1_euv_12s 211 image nearest 12:00:00 UTC (T_OBS within 30 s, QUALITY == 0),
                                       each day of October and November 2011-2025
    records --series aia.response      the AIA degradation (response) table aiapy reads with source="JSOC", as served

    uv run --locked --no-sync python -m heliodata.on_demand list --only MDI
    uv run --locked --no-sync python -m heliodata.on_demand fetch --keys MDI --rate-mb 5
    uv run --locked --no-sync python -m heliodata.on_demand status
    uv run --locked --no-sync python -m heliodata.on_demand records
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import time
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath

from . import sci_archive
from .vpn_route import with_vpn_fallback

F_RAW = "f-raw"
DRIVES = {"E": F_RAW, "F": "f-nrt"}  # where requested files may go: the junctions to E:/raw and F:/raw
PHI_PRODUCTS = ("bmag", "binc", "bazi", "bamb", "icnt")
PHI_START = datetime(2022, 1, 1, tzinfo=UTC)
MDI_SERIES, MDI_SEGMENT = "mdi.fd_M_96m_lev182", "data"
MDI_SPAN = (datetime(2010, 4, 30, tzinfo=UTC), datetime(2011, 4, 12, tzinfo=UTC))  # the SDO overlap until MDI ended
PHI_NAME = re.compile(r"^solo_(?P<level>L2|LL02)_phi-fdt-(?P<product>[a-z]+)_(?P<time>\d{8}T\d{6})_V(?P<version>\d+)")
# AISFM Next request (user approval 2026-12-09, PLAN 5)
HMI_MOMENT = "2022.03.08_07:00:00_TAI"
HMI_MOMENT_SERIES = {"HMI-S_720s": "hmi.S_720s", "HMI-B_720s": "hmi.B_720s"}
PHASEMAPS, PHASEMAP_SEGMENT = "hmi.phasemaps_extended", "phases"
PHASEMAP_RECORDS = ((203545043, 2), (203545043, 3), (180343843, 2), (180343843, 3),  # (FSN_REC, HCAMID)
                    (192682187, 2), (192682187, 3))  # the INVPHMAP of hmi.B_720s 2022.03.08 (approval 2026-12-09)
PHASEMAP_LIST_KEYS = "FSN_REC,T_REC,HCAMID"
# MERONA chain-comparison request (user approval 2026-12-09, PLAN 2)
GONG_ZQS_SPAN = (datetime(2019, 8, 18, tzinfo=UTC), datetime(2019, 11, 1, tzinfo=UTC))
ADAPT_GONG_NOON_SPAN = (datetime(2020, 1, 1, tzinfo=UTC), datetime(2021, 1, 1, tzinfo=UTC))
# MAGSOLARWIND request (user direction 2026-12-11)
AIA_NOON_WAVES = (211,)
AIA_NOON_MONTHS = (10, 11)
AIA_NOON_YEARS = (2011, 2025)
AIA_NOON_REACH = 30.0  # seconds from 12:00:00 UTC
AIA_NOON_SHIFTS = (-24, -12, 0, 12, 24)  # seconds; slots around noon listed once a day each
# JSOC record lists saved as served: series -> (ds, keys, file label). aiapy.calibrate.get_correction_table(source="JSOC")
# reads aia.response[][!1=1!] with key=**ALL**.
RECORD_LISTS = {PHASEMAPS: (f"{PHASEMAPS}[]", PHASEMAP_LIST_KEYS, PHASEMAP_LIST_KEYS.replace(",", "-")),
                "aia.response": ("aia.response[][!1=1!]", "**ALL**", "all")}


def database(root: Path | None = None) -> Path:
    return (root or sci_archive.archive()) / "manifests" / "on-demand" / "on-demand.sqlite3"


def months(start: datetime, stop: datetime) -> list[tuple[datetime, datetime]]:
    return sci_archive.months(start, stop)


def on_f(relative: PurePosixPath) -> str:
    return str(PurePosixPath(F_RAW) / relative)


def on_drive(target: str, drive: str) -> str:
    """The path of the same requested file on E: (f-raw/...) or F: (f-nrt/...)."""
    top, _, relative = target.partition("/")
    if top not in DRIVES.values():
        raise ValueError(f"not a requested file on E: or F:: {target}")
    return f"{DRIVES[drive]}/{relative}"


def blos_releases(catalogue: sqlite3.Connection) -> dict[tuple[str, int], str]:
    """(observation time, version) -> release folder of every held current PHI L2 blos file."""
    out = {}
    for (path,) in catalogue.execute("SELECT path FROM files WHERE status='current' AND name LIKE 'solo_L2_phi-fdt-blos_%'"):
        parts = path.split("/")
        if parts[0] == F_RAW:
            parts = parts[1:]
        match = PHI_NAME.match(parts[-1])
        if match and len(parts) > 5:
            out[(match["time"], int(match["version"]))] = parts[5]
    return out


def choose_phi(names: list[str], releases: dict[tuple[str, int], str]) -> list[tuple[str, str | None]]:
    """(name, release) of the PHI L2 files to keep: per product and observation the latest version, and every version whose blos
    is held in a release folder (in that folder). Others of the same observation are older revisions and are left out."""
    latest: dict[tuple[str, str], int] = {}
    for name in names:
        match = PHI_NAME.match(name)
        key = (match["product"], match["time"])
        latest[key] = max(latest.get(key, 0), int(match["version"]))
    out = []
    for name in names:
        match = PHI_NAME.match(name)
        version, stamp = int(match["version"]), match["time"]
        release = releases.get((stamp, version))
        if release is not None and not re.fullmatch(r"R\d+", release):
            release = None
        if release is not None or version == latest[(match["product"], stamp)]:
            out.append((name, release or sci_archive.phi_release(name)))
    return out


def list_phi_fdt_v03(name, first, stop, scope):
    """SOAR FDT R4/R5 derived observables only. Keep incomplete sets and distinct IDs."""
    from rawarchive.layout import phi
    from .remote_products import soar_filename_url

    items = []
    for product in ("blos", "bmag", "binc", "bazi", "bamb", "icnt", "vlos"):
        where = ("instrument='PHI' AND processing_level='L2' AND "
                 f"file_name LIKE 'solo_L2_phi-fdt-{product}_%_V03%'")
        totals = sci_archive._tap(f"SELECT count(*) AS n,sum(file_size) AS b FROM v_public_files WHERE {where}")[0][0]
        rows, _ = sci_archive._tap(f"SELECT file_name,file_size FROM v_public_files WHERE {where}")
        sizes = {row["file_name"]: int(row["file_size"]) for row in rows}
        if len(sizes) != int(totals["n"]) or sum(sizes.values()) != int(totals["b"] or 0):
            raise ValueError(f"Incomplete SOAR listing for {product} V03")
        for filename, size in sizes.items():
            match = re.fullmatch(rf"solo_L2_phi-fdt-{product}_(\d{{8}}T\d{{6}})_V03_\d+\.fits", filename)
            if not match:
                raise ValueError(f"Unexpected PHI filename: {filename}")
            stamp = datetime.strptime(match[1], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
            if not first <= stamp < stop:
                continue
            day = match[1][:8]
            if "20240101" <= day <= "20251231":
                release = "R4"
            elif "20220408" <= day <= "20231231" or "20260101" <= day <= "20260815":
                release = "R5"
            else:
                raise ValueError(f"Outside R4/R5: {filename}")
            items.append({"key": f"PHI-{product}", "name": filename, "observed": stamp.timestamp(),
                          "bytes": size, "exact": 1, "target": on_f(phi(filename, release)),
                          "source": {"kind": "soar", "url": soar_filename_url(filename)}, "scope": scope})
    return items, f"{len(items)} FDT V03 files, excluding Stokes"


def list_phi(product: str, first: datetime, stop: datetime, scope: str, releases: dict) -> tuple[list[dict], str]:
    """SOAR PHI-FDT L2 `product` files observed in [first, stop), chosen by choose_phi."""
    from rawarchive.layout import phi

    from .remote_products import soar_filename_url

    where = (f"instrument='PHI' AND processing_level='L2' AND file_name LIKE 'solo_L2_phi-fdt-{product}_{first:%Y%m}%'")
    expected = int(sci_archive._tap(f"SELECT count(*) AS n FROM v_public_files WHERE {where}")[0][0]["n"])
    rows, _ = sci_archive._tap(f"SELECT file_name,file_size FROM v_public_files WHERE {where}")
    if len(rows) != expected:
        raise ValueError(f"SOAR truncated {product} {first:%Y-%m}: expected {expected}, got {len(rows)}")
    sizes = {row["file_name"]: int(row["file_size"]) for row in rows}
    items = []
    for name, release in choose_phi(sorted(sizes), releases):
        stamp = datetime.strptime(PHI_NAME.match(name)["time"], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
        if first <= stamp < stop:
            items.append({"key": f"PHI-{product}", "name": name, "observed": stamp.timestamp(), "bytes": sizes[name], "exact": 1,
                          "target": on_f(phi(name, release)), "source": {"kind": "soar", "url": soar_filename_url(name)},
                          "scope": scope})
    return items, f"{len(items)} of {expected} kept"


def list_ll02_icnt(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """SOAR PHI-FDT LL02 icnt files observed in [first, stop), every version (SOAR's own LL02 folder)."""
    from rawarchive.layout import phi

    from .remote_products import soar_filename_url

    where = f"instrument='PHI' AND file_name LIKE 'solo_LL02_phi-fdt-icnt_{first:%Y%m}%'"
    rows, _ = sci_archive._tap(f"SELECT file_name,file_size FROM v_ll_public_files WHERE {where}")
    items = []
    for row in rows:
        name = row["file_name"]
        stamp = datetime.strptime(PHI_NAME.match(name)["time"], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
        if first <= stamp < stop:
            items.append({"key": "PHI-LL02-icnt-soar", "name": name, "observed": stamp.timestamp(), "bytes": int(row["file_size"]),
                          "exact": 1, "target": on_f(phi(name)),
                          "source": {"kind": "soar", "url": soar_filename_url(name, level="LL02")}, "scope": scope})
    return items, f"{len(items)} files"


def list_mdi(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """Every mdi.fd_M_96m_lev182 record of [first, stop) (QUALITY is in the file header and not filtered)."""
    from . import jsoc

    rows = sci_archive._rows(f"{MDI_SERIES}[{first:%Y.%m.%d}_TAI-{stop - timedelta(seconds=1):%Y.%m.%d_%H:%M:%S}_TAI]",
                             "T_REC,T_OBS,QUALITY,*recnum*")
    items, missing = [], 0
    for row in rows:
        observed = jsoc._parse_jsoc_tai_utc(row.get("T_OBS", "")) or jsoc._parse_jsoc_tai_utc(row.get("T_REC", ""))
        if observed is None:  # the listing already bounds T_REC; T_OBS may fall just outside [first, stop)
            missing += 1
            continue
        items.append(sci_archive._jsoc_item("MDI", MDI_SERIES, row["*recnum*"], MDI_SEGMENT, row["T_REC"], observed, scope))
    for item in items:
        item["target"] = on_f(PurePosixPath(item["target"]))
    return items, f"{len(items)} records" + (f", {missing} without a time" if missing else "")


def _jsoc_on_f(key: str, series: str, row: dict, segment: str, scope: str, **source) -> dict:
    from . import jsoc

    observed = jsoc._parse_jsoc_tai_utc(row.get("T_OBS", "")) or jsoc._parse_jsoc_tai_utc(row.get("T_REC", ""))
    item = sci_archive._jsoc_item(key, series, row["*recnum*"], segment, row["T_REC"], observed, scope)
    item["target"] = on_f(PurePosixPath(item["target"]))
    item["source"].update(source)
    return item


def list_hmi_moment(key: str, scope: str) -> tuple[list[dict], str]:
    """Every segment of every record of the series at HMI_MOMENT. A linked segment (hmi.B_720s: 23 of 27 are "link via MDATA") is
    listed by JSOC with the SUMS file of the record it links to, and stored, as old SOLRES did, under the record's own DRMS_ID."""
    from . import jsoc

    series = HMI_MOMENT_SERIES[key]
    segments = [s["name"] for s in jsoc.series_struct(series)["segments"]]
    rows = sci_archive._rows(f"{series}[{HMI_MOMENT}]", "T_REC,T_OBS,*recnum*")
    items = [_jsoc_on_f(key, series, row, segment, scope) for row in rows for segment in segments]
    return items, f"{len(rows)} records, {len(items)} segments"


def list_phasemaps(scope: str) -> tuple[list[dict], str]:
    """The phases segment of each PHASEMAP_RECORDS record, each listed by its own record number."""
    items = []
    for fsn, camera in PHASEMAP_RECORDS:
        for row in sci_archive._rows(f"{PHASEMAPS}[{fsn}][][{camera}]", "FSN_REC,T_REC,HCAMID,*recnum*"):
            items.append(_jsoc_on_f("HMI-phasemaps", PHASEMAPS, row, PHASEMAP_SEGMENT, scope, ds=f"{PHASEMAPS}[:#{row['*recnum*']}]"))
    return items, f"{len(items)} of {len(PHASEMAP_RECORDS)} records"


def save_records(root: Path, series: str = PHASEMAPS, now: datetime | None = None) -> Path:
    """JSOC's rs_list reply of the RECORD_LISTS records of `series`, as served, to f-raw/series/jsoc/<series>/; never replaces a file."""
    from urllib.request import Request, urlopen

    from . import jsoc

    now = now or datetime.now(UTC)
    ds, keys, label = RECORD_LISTS[series]
    url = jsoc.jsoc_info_url({"op": "rs_list", "ds": ds, "key": keys, "M": "1"})
    target = ensure_f_raw(root) / "series" / "jsoc" / series / f"{series}.records.{label}.{now:%Y%m%dT%H%M%SZ}.json"
    if target.exists():
        raise FileExistsError(target)
    def read():
        with urlopen(Request(url, headers={"User-Agent": "HELIODATA"}), timeout=120) as response:
            return response.read()

    body = with_vpn_fallback(read)
    payload = json.loads(body)
    if int(payload.get("status", 0)) or not int(payload.get("count", 0)):
        raise RuntimeError(f"JSOC list failed for {series}: {payload.get('error', payload)}")
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    partial.write_bytes(body)
    partial.replace(target)
    from . import raw_catalog

    raw_catalog.register([target], root, source=url, sha256=hashlib.sha256(body).hexdigest())
    return target


def list_gong_zqs(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """NSO GONG hourly mrzqs maps of [first, stop) (heliodata.sci_archive.list_gong without the rotation maps)."""
    items = [item for item in sci_archive.list_gong(first, stop, scope)[0] if item["key"] == "gong-zqs"]
    for item in items:
        item["key"], item["target"] = "GONG-zqs", on_f(PurePosixPath(item["target"]))
    return items, f"{len(items)} mrzqs maps"


def list_adapt_gong_noon(first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """NSO ADAPT GONG Carrington-frame maps of [first, stop) made at 12:00 UTC, one a day (all 12 realizations are in each file)."""
    items = [item for item in sci_archive.list_adapt("adapt-gong", first, stop, scope)[0]
             if datetime.fromtimestamp(item["observed"], UTC).strftime("%H%M") == "1200"]
    for item in items:
        item["key"], item["target"] = "ADAPT-gong-noon", on_f(PurePosixPath(item["target"]))
    return items, f"{len(items)} maps at 12:00"


def noon_choice(rows: list[dict], reach: float = AIA_NOON_REACH) -> dict:
    """Per UTC day, the (observed, row) of the QUALITY == 0 row whose T_OBS is nearest 12:00:00 UTC within `reach` seconds."""
    from . import jsoc

    best: dict = {}
    for row in rows:
        if not row.get("T_OBS") or not jsoc.hmi_quality_allowed(row.get("QUALITY"), allowed_bits=0):
            continue
        observed = sci_archive._aia_time(row["T_OBS"])
        noon = observed.replace(hour=12, minute=0, second=0, microsecond=0)
        gap = abs((observed - noon).total_seconds())
        if gap <= reach and (noon not in best or gap < best[noon][0]):
            best[noon] = (gap, observed, row)
    return {noon: (observed, row) for noon, (_, observed, row) in best.items()}


def list_aia_noon(wave: int, first: datetime, stop: datetime, scope: str) -> tuple[list[dict], str]:
    """aia.lev1_euv_12s `wave` image nearest 12:00:00 UTC of each day of [first, stop) (noon_choice)."""
    days = (stop - first).days
    rows = []
    for shift in AIA_NOON_SHIFTS:
        begin = first.replace(hour=12) + timedelta(seconds=shift)
        end = begin + timedelta(days=days - 1)
        rows += sci_archive._rows(f"aia.lev1_euv_12s[{begin:%Y-%m-%dT%H:%M:%S}Z-{end:%Y-%m-%dT%H:%M:%S}Z@1d][{wave}]",
                                  "T_REC,T_OBS,QUALITY,WAVELNTH,*recnum*")
    chosen = noon_choice(rows)
    items = []
    for observed, row in chosen.values():
        item = sci_archive._jsoc_item(f"AIA{wave}-noon", "aia.lev1_euv_12s", row["*recnum*"], "image", row["T_REC"], observed, scope,
                                      wavelength=wave)
        item["target"] = on_f(PurePosixPath(item["target"]))
        items.append(item)
    return items, f"{len(items)} of {days} days within {AIA_NOON_REACH:g} s of 12:00 UTC"


def scopes(only: set[str] | None = None, now: datetime | None = None) -> list[tuple[str, object]]:
    """(scope, lister) of every listing; `only` keeps these product keys."""
    now = now or datetime.now(UTC)
    out = []
    releases = {}

    def phi_lister(product, first, last, scope):
        return lambda: list_phi(product, first, last, scope, releases)

    for first, last in months(PHI_START, now):
        for product in PHI_PRODUCTS:
            out.append((f"PHI-{product}", f"phi-{product}:{first:%Y-%m}", phi_lister(product, first, last, f"phi-{product}:{first:%Y-%m}")))
        out.append(("PHI-LL02-icnt-soar", f"ll02-icnt:{first:%Y-%m}",
                    lambda f=first, l=last, s=f"ll02-icnt:{first:%Y-%m}": list_ll02_icnt(f, l, s)))
    for first, last in months(*MDI_SPAN):
        out.append(("MDI", f"mdi:{first:%Y-%m}", lambda f=first, l=last, s=f"mdi:{first:%Y-%m}": list_mdi(f, l, s)))
    for key in HMI_MOMENT_SERIES:
        out.append((key, f"{key.lower()}:{HMI_MOMENT[:10]}", lambda k=key, s=f"{key.lower()}:{HMI_MOMENT[:10]}": list_hmi_moment(k, s)))
    out.append(("HMI-phasemaps", "hmi-phasemaps:aisfm-next", lambda: list_phasemaps("hmi-phasemaps:aisfm-next")))
    for first, last in months(*GONG_ZQS_SPAN):
        out.append(("GONG-zqs", f"gong-zqs:{first:%Y-%m}", lambda f=first, l=last, s=f"gong-zqs:{first:%Y-%m}": list_gong_zqs(f, l, s)))
    for wave in AIA_NOON_WAVES:
        for year in range(AIA_NOON_YEARS[0], AIA_NOON_YEARS[1] + 1):
            for month in AIA_NOON_MONTHS:
                first = datetime(year, month, 1, tzinfo=UTC)
                last = datetime(year + month // 12, month % 12 + 1, 1, tzinfo=UTC)
                scope = f"aia{wave}-noon:{first:%Y-%m}"
                out.append((f"AIA{wave}-noon", scope, lambda w=wave, f=first, l=last, s=scope: list_aia_noon(w, f, l, s)))
    # One listing: the provider's year folder.
    out.append(("ADAPT-gong-noon", "adapt-gong-noon:2020-01", lambda: list_adapt_gong_noon(*ADAPT_GONG_NOON_SPAN, "adapt-gong-noon:2020-01")))
    selected = [(scope, lister) for key, scope, lister in out if only is None or key in only]
    if any(scope.startswith("phi-") for scope, _ in selected):
        releases.update(_catalogue_releases())
    return selected


def _catalogue_releases() -> dict:
    from . import raw_catalog

    with closing(sqlite3.connect(raw_catalog.database(sci_archive.archive()).as_uri() + "?mode=ro", uri=True)) as catalogue:
        return blos_releases(catalogue)


def _open(scope: str, now: datetime) -> bool:
    """A month that may still grow (within two months of now); a scope that is not a month never grows."""
    try:
        month = datetime.strptime(scope.split(":", 1)[1], "%Y-%m").replace(tzinfo=UTC)
    except ValueError:
        return False
    return now - month < timedelta(days=62)


def refresh(path: Path, *, only: set[str] | None = None, relist: bool = False, progress=print, now: datetime | None = None) -> dict:
    """List every scope not yet listed (and the open months again); a failed scope keeps its error and is listed next time."""
    now = now or datetime.now(UTC)
    done = failed = 0
    with closing(sci_archive.connect(path)) as db:
        listed = {scope for scope, error in db.execute("SELECT scope, error FROM scopes WHERE listed IS NOT NULL") if not error}
        for scope, lister in scopes(only, now):
            if scope in listed and not relist and not _open(scope, now):
                continue
            try:
                items, note = lister()
            except Exception as exc:  # noqa: BLE001  one failed listing never stops the others
                db.execute("INSERT OR REPLACE INTO scopes VALUES (?,?,?,?,?)", (scope, None, None, None, f"{type(exc).__name__}: {exc}"))
                db.commit()
                failed += 1
                progress(f"{scope} failed: {type(exc).__name__}: {exc}"[:300])
                continue
            stamp = time.time()
            with db:
                for item in items:
                    db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated) VALUES (?,?,?,?,?,?,?,?,?) "
                               "ON CONFLICT(key,name) DO UPDATE SET observed=excluded.observed, bytes=COALESCE(excluded.bytes, items.bytes), "
                               "exact=MAX(excluded.exact, items.exact), source=excluded.source, scope=excluded.scope",
                               (item["key"], item["name"], item["observed"], item["bytes"], item["exact"], item["target"],
                                json.dumps(item["source"]), item["scope"], stamp))
                db.execute("INSERT OR REPLACE INTO scopes VALUES (?,?,?,?,NULL)", (scope, stamp, len(items), note))
            done += 1
            progress(f"{scope}: {note}")
    return {"listed": done, "failed": failed}


def mark_held(path: Path, catalogue_path: Path | None = None) -> int:
    """Mark held every row whose file name the raw catalogue holds as a current observation anywhere (D:, E: or F:), so a file
    already collected is not fetched again into F:. Returns the rows newly marked."""
    from . import raw_catalog

    catalogue_path = catalogue_path or raw_catalog.database(sci_archive.archive())
    with closing(sqlite3.connect(Path(catalogue_path).as_uri() + "?mode=ro", uri=True)) as catalogue:
        held = dict(catalogue.execute("SELECT name, bytes FROM files WHERE kind='observation' AND status='current'"))
    changed = 0
    with closing(sci_archive.connect(path)) as db, db:
        for key, name in db.execute("SELECT key, name FROM items WHERE held=0").fetchall():
            if name in held:
                db.execute("UPDATE items SET held=1, bytes=?, exact=1, state='held' WHERE key=? AND name=?", (held[name], key, name))
                changed += 1
    return changed


def ensure_f_raw(root: Path, target: Path | None = None) -> Path:
    """The junction <root>/f-raw to `target` (made once; an existing f-raw is left as it is)."""
    import subprocess

    link = root / F_RAW
    if target is None and root.resolve() != Path("D:/raw").resolve():
        # Isolated and test archives must never create a junction to production.
        if link.resolve().parent != root.resolve():
            raise ValueError("Archive staging area points outside the isolated root")
        link.mkdir(parents=True, exist_ok=True)
        return link
    target = target or Path("E:/raw")
    if not link.exists():
        target.mkdir(parents=True, exist_ok=True)
        subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)], check=True, capture_output=True)
    return link


def status(path: Path) -> dict:
    """Per product: rows, held, nofile, failed, left, and the listed bytes left (exact where the provider gave sizes)."""
    out: dict[str, dict] = defaultdict(lambda: defaultdict(int))
    with closing(sci_archive.connect(path)) as db:
        for key, held, state, count, size in db.execute(
                "SELECT key, held, state, count(*), sum(CASE WHEN exact THEN bytes ELSE 0 END) FROM items GROUP BY key, held, state"):
            row = out[key]
            row["files"] += count
            if held:
                row["held"] += count
            elif state == "nofile":
                row["nofile"] += count
            else:
                row["left"] += count
                row["left_bytes"] += size or 0
                row["failed"] += count if state == "failed" else 0
        failed_scopes = db.execute("SELECT count(*) FROM scopes WHERE error IS NOT NULL").fetchone()[0]
    return {"products": {key: dict(value) for key, value in sorted(out.items())}, "failed_scopes": failed_scopes}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = parser.add_subparsers(dest="command", required=True)
    listing = sub.add_parser("list")
    listing.add_argument("--only", nargs="*")
    listing.add_argument("--relist", action="store_true")
    fetch = sub.add_parser("fetch")
    fetch.add_argument("--keys", nargs="*")
    fetch.add_argument("--rate-mb", type=float, default=5.0)
    fetch.add_argument("--until-complete", action="store_true")
    sub.add_parser("status")
    records = sub.add_parser("records")
    records.add_argument("--series", choices=sorted(RECORD_LISTS), default=PHASEMAPS)
    args = parser.parse_args(argv)
    root = sci_archive.archive()
    path = database(root)
    if args.command == "list":
        print(json.dumps(refresh(path, only=set(args.only) if args.only else None, relist=args.relist)))
        print(f"held already: {mark_held(path)}")
    elif args.command == "records":
        print(save_records(root, args.series))
        return 0
    elif args.command == "fetch":
        from . import sci_fetch

        ensure_f_raw(root)
        mark_held(path)
        keys = tuple(args.keys) if args.keys else None
        if args.until_complete:
            result = sci_fetch.run_until_complete(path, "all", keys=keys, rate_mb=args.rate_mb, root=root)
        else:
            result = sci_fetch.run(path, "all", keys=keys, rate_mb=args.rate_mb, root=root)
        print(json.dumps(result))
    print(json.dumps(status(path), indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
