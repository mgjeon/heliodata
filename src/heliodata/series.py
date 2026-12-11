"""Non-image public products: geomagnetic indices, solar-wind series, event catalogues, ephemerides.

Files go to ``<raw>/series/<provider>/<product>/...`` exactly as the provider serves them, so the raw catalogue
(heliodata.raw_catalog, kind 'series') lists them for every project. A file already held with the same bytes is not
written again. When the provider republishes a file with other bytes, the held copy moves to
``<raw>/superseded/series/.../variants/<sha12>/`` (the rule heliodata.raw_store uses for observations) and the new
bytes take its place; nothing is deleted. Requests to one host are at least ``MIN_INTERVAL`` seconds apart.

    uv run --locked --no-sync python -m heliodata.series update            # everything that is due
    uv run --locked --no-sync python -m heliodata.series update --only kp dst
    uv run --locked --no-sync python -m heliodata.series fetch omni-hro-1min --start 2017-07 --stop 2017-08
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from . import raw_moves
from .vpn_route import with_vpn_fallback

USER_AGENT = "HELIODATA"
MIN_INTERVAL = 1.0
_last_request: dict[str, float] = {}


@dataclass(frozen=True)
class Item:
    """One provider file: where it comes from, where it goes under <raw>/series, and how stale it may get."""

    url: str | tuple[str, ...]  # several URLs: the first one that answers wins
    target: str  # relative to <raw>, under series/
    refresh_hours: float | None = None  # None: a file that never changes once held
    extract: Callable[[bytes], bytes] | None = None
    settled: Callable[[Path], bool] | None = None  # a held file this test accepts is never fetched again


def archive_root() -> Path:
    return Path(raw_moves.ARCHIVE)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def get(url: str, timeout: float = 120, tries: int = 3, sleep=time.sleep, opener=urlopen) -> bytes:
    """One GET, at least MIN_INTERVAL after the last request to the same host, with a short bounded retry."""
    host = urlsplit(url).netloc

    def read():
        wait = MIN_INTERVAL - (time.monotonic() - _last_request.get(host, -1e9))
        if wait > 0:
            sleep(wait)
        _last_request[host] = time.monotonic()
        with opener(Request(with_key(url), headers={"User-Agent": USER_AGENT}), timeout=timeout) as response:
            return response.read()

    for attempt in range(tries):
        try:
            return with_vpn_fallback(read) if attempt == 0 else read()
        except HTTPError as exc:
            exc.url = exc.filename = url  # never carry a personal key onwards
            if exc.code < 500 or attempt == tries - 1:  # a refusal (404, 429 rate limit) is not retried at once
                raise
        except OSError:
            if attempt == tries - 1:
                raise
            sleep(5 * 2 ** attempt)
    raise RuntimeError("unreachable")


def due(path: Path, item: Item, now: float | None = None) -> bool:
    if not path.exists():
        return True
    if item.refresh_hours is None or (item.settled and item.settled(path)):
        return False
    return (now or time.time()) - path.stat().st_mtime >= item.refresh_hours * 3600


def store(root: Path, relative: str, data: bytes) -> str:
    """Place data at root/relative: 'held' (same bytes), 'new', or 'replaced' (the old bytes dropped; user decision 2026-12-09)."""
    target = root / relative
    if target.exists():
        old = target.read_bytes()
        if sha256(old) == sha256(data):
            os.utime(target)  # checked now; the provider still serves these bytes
            return "held"
        state = "replaced"
    else:
        state = "new"
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    partial.write_bytes(data)
    os.replace(partial, target)
    return state


def collect(items: Iterator[Item], root: Path | None = None, progress=print, fetch=get) -> dict:
    root = Path(root or archive_root())
    counts = {"new": 0, "replaced": 0, "held": 0, "skipped": 0, "failed": 0}
    limited: set[str] = set()  # hosts that answered 429 in this run: asked nothing more until the next run
    for item in items:
        urls = (item.url,) if isinstance(item.url, str) else item.url
        if any(urlsplit(url).netloc in limited for url in urls):
            counts["skipped"] += 1
            continue
        if not due(root / item.target, item):
            counts["skipped"] += 1
            continue
        for index, url in enumerate(urls):
            try:
                data = fetch(url)
                if item.extract:
                    data = item.extract(data)
                counts[store(root, item.target, data)] += 1
                break
            except (OSError, ValueError) as exc:
                if isinstance(exc, HTTPError) and exc.code == 429:
                    limited.add(urlsplit(url).netloc)
                    counts["failed"] += 1
                    progress(f"rate limited by {urlsplit(url).netloc}; its remaining items wait for the next run")
                    break
                if index == len(urls) - 1:
                    counts["failed"] += 1
                    progress(f"failed {url}: {type(exc).__name__}: {exc}")
    return counts


# ---- products --------------------------------------------------------------------------------------------------

def months(start: date, stop: date) -> Iterator[date]:
    """First days of the months in [start, stop)."""
    current = date(start.year, start.month, 1)
    while current < stop:
        yield current
        current = date(current.year + (current.month == 12), current.month % 12 + 1, 1)


def _today() -> date:
    return datetime.now(UTC).date()


def kp(start: date, stop: date) -> Iterator[Item]:
    yield Item("https://kp.gfz.de/app/files/Kp_ap_since_1932.txt", "series/gfz/kp/Kp_ap_since_1932.txt", refresh_hours=3)


DST_KINDS = ("final", "provisional", "realtime")


def dst_text(html: bytes) -> bytes:
    """The WDC-format table inside a Kyoto Dst month page."""
    match = re.search(rb"<pre[^>]*>(.*?)</pre>", html, re.DOTALL)
    if not match or b"Dst" not in match.group(1):
        raise ValueError("no Dst table in the page")
    return re.sub(rb"<!--.*?-->", b"", match.group(1), flags=re.DOTALL).strip() + b"\n"


def dst_final(path: Path) -> bool:
    return b"(FINAL)" in path.read_bytes()[:2000]


def dst(start: date, stop: date) -> Iterator[Item]:
    """Hourly Dst per month, the best version Kyoto has (final, else provisional, else real-time). A month that is not
    final yet is checked again daily; the version it replaces stays as a variant."""
    for month in months(start, stop):
        urls = tuple(f"https://wdc.kugi.kyoto-u.ac.jp/dst_{kind}/{month:%Y%m}/index.html" for kind in DST_KINDS)
        yield Item(urls, f"series/kyoto/dst/{month:%Y}/dst_{month:%Y%m}.txt", 24.0, dst_text, dst_final)


def omni_hro(start: date, stop: date, cadence: str) -> Iterator[Item]:
    for month in months(start, stop):
        name = f"omni_hro_{cadence}_{month:%Y%m}01_v01.cdf"
        recent = month >= (_today() - timedelta(days=120)).replace(day=1)
        yield Item(f"https://spdf.gsfc.nasa.gov/pub/data/omni/omni_cdaweb/hro_{cadence}/{month:%Y}/{name}",
                   f"series/spdf/omni-hro-{cadence}/{month:%Y}/{name}", 72.0 if recent else None)


def rtsw(start: date, stop: date) -> Iterator[Item]:
    """The NOAA SWPC real-time solar wind (about a week of 1-minute values); one copy per UTC day keeps a record."""
    today = _today()
    for kind in ("wind", "mag"):
        yield Item(f"https://services.swpc.noaa.gov/json/rtsw/rtsw_{kind}_1m.json",
                   f"series/swpc/rtsw-{kind}-1m/{today:%Y}/rtsw_{kind}_1m_{today:%Y%m%d}.json")


DONKI_KEY = "DEMO_KEY"  # the public demonstration key of api.nasa.gov: 30 requests an hour, 50 a day


def nasa_key() -> str | None:
    """A personal api.nasa.gov key from NASA_API_KEY (process, else the Windows user environment); never stored."""
    key = os.environ.get("NASA_API_KEY")
    if key or os.name != "nt":
        return key
    import winreg
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as env:
            return winreg.QueryValueEx(env, "NASA_API_KEY")[0] or None
    except OSError:
        return None


def with_key(url: str) -> str:
    """The URL actually requested: api.nasa.gov gets the personal key when one is set. Items, logs and errors keep
    the DEMO_KEY form, so the key is never written anywhere."""
    key = urlsplit(url).netloc == "api.nasa.gov" and "api_key=DEMO_KEY" in url and nasa_key()
    return url.replace("api_key=DEMO_KEY", f"api_key={key}") if key else url


def donki_cme(start: date, stop: date) -> Iterator[Item]:
    # One file per month: DONKI refuses a date range over 60 days (HTTP 400).
    recent = date(_today().year, _today().month, 1) - timedelta(days=40)
    for month in months(start, stop):
        following = date(month.year + (month.month == 12), month.month % 12 + 1, 1)
        last = min(following, stop) - timedelta(days=1)
        yield Item(f"https://api.nasa.gov/DONKI/CMEAnalysis?startDate={month:%Y-%m-%d}&endDate={last:%Y-%m-%d}"
                   f"&mostAccurateOnly=false&api_key={DONKI_KEY}",
                   f"series/nasa/donki-cme-analysis/{month:%Y}/donki_cme_analysis_{month:%Y%m}.json",
                   24.0 if month >= recent else None, _json_list)


def _json_list(data: bytes) -> bytes:
    if not isinstance(json.loads(data or b"[]"), list):
        raise ValueError("DONKI did not answer with a list")  # noqa: TRY004 (malformed provider data)
    return data


HORIZONS_TARGETS = {"earth": ("399", date(2010, 1, 1)), "psp": ("-96", date(2018, 8, 13)),
                    "stereo-a": ("-234", date(2010, 1, 1)), "solo": ("-144", date(2020, 2, 11)),
                    "ace": ("-92", date(2010, 1, 1)),
                    # AISFM Next request 2026-12-09: SOHO, and STEREO-B until contact was lost (2014-10-01)
                    "soho": ("-21", date(2010, 1, 1)), "stereo-b": ("-235", date(2010, 1, 1), date(2014, 10, 2)),
                    # AISFM Next request, user approval 2026-12-09: SDO 2010-05-01 .. 2026-12-08 only
                    "sdo": ("-136395", date(2010, 5, 1), date(2026, 12, 9))}


def horizons(start: date, stop: date) -> Iterator[Item]:
    """Hourly heliocentric ecliptic vectors (J2000, AU) of each spacecraft, one file per year."""
    for name, (command, first, *last) in HORIZONS_TARGETS.items():
        until = min(stop, last[0]) if last else stop
        for year in range(max(start, first).year, until.year + (until > date(until.year, 1, 1))):
            begin = max(date(year, 1, 1), first)
            end = min(date(year + 1, 1, 1), until)
            if begin >= end:
                continue
            refresh = 24.0 * 30 if year >= _today().year else None
            yield Item("https://ssd.jpl.nasa.gov/api/horizons.api?format=text&OBJ_DATA=NO&MAKE_EPHEM=YES"
                       f"&COMMAND='{command}'&EPHEM_TYPE=VECTORS&CENTER='500@10'&START_TIME='{begin}'"
                       f"&STOP_TIME='{end}'&STEP_SIZE='1h'&REF_PLANE=ECLIPTIC&REF_SYSTEM=J2000&OUT_UNITS=AU-D"
                       "&VEC_TABLE=2&CSV_FORMAT=YES",
                       f"series/jpl/horizons/{name}/horizons_{name}_{year}.txt", refresh, _horizons_text)


def _horizons_text(data: bytes) -> bytes:
    if b"$$SOE" not in data:
        raise ValueError("Horizons answered without an ephemeris")
    return data


def zip_only(data: bytes) -> bytes:
    """A zip archive that opens, else ValueError: the TS05 site answers a missing year with an HTML page (2026 was stored as
    such on 2026-12-08), and its own 2024 archive is cut short (central directory missing, checked 2026-12-10)."""
    import io
    import zipfile
    import zlib

    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            if archive.testzip() is not None:
                raise ValueError("zip member fails its CRC")
    except (zipfile.BadZipFile, zlib.error) as exc:
        raise ValueError(f"not a valid zip archive: {exc}") from exc
    return data


def ts05(start: date, stop: date) -> Iterator[Item]:
    base = "https://geo.phys.spbu.ru/~tsyganenko/TS05_data_and_stuff"
    for year in range(max(start.year, 2010), stop.year + (stop > date(stop.year, 1, 1))):
        name = f"{year}_OMNI_5m_with_TS05_variables.zip"
        yield Item(f"{base}/{name}", f"series/tsyganenko/ts05-input/{name}", 24.0 * 30 if year >= _today().year - 1 else None,
                   extract=zip_only)


# ---- MERONA chain-comparison request (user approval 2026-12-09, PLAN 2): fixed periods, kept on F: (f-raw/series/...) ------

F_SERIES = "f-raw/series"


def index(url: str) -> list[str]:
    """File and folder names an Apache directory index lists (folders end with '/')."""
    names = re.findall(r'<a href="([^"?/][^":]*)"', get(url).decode("utf-8", "replace"))
    return [name for name in dict.fromkeys(names) if not name.startswith(("#", "mailto"))]


def _overlaps(first: date, last: date, start: date, stop: date) -> bool:
    return first < stop and start < last


ISWA_SOLAR = "https://iswa.ccmc.gsfc.nasa.gov/iswa_data_tree/model/solar/"
# (WSA version, input map folder, month): every R21.5 WSA_VEL and WSA_OUT file of the month
WSA_MONTHS = [("WSA5.X", "GONG_Z", date(2019, 9, 1)), ("WSA5.X", "GONG_Z", date(2019, 10, 1)),
              ("WSA5.4", "GONG_Z", date(2024, 7, 1)), ("WSA6", "GONG_Z", date(2026, 1, 1))]


def ccmc_wsa(start: date, stop: date) -> Iterator[Item]:
    for version, source, month in WSA_MONTHS:
        if not _overlaps(month, month + timedelta(days=31), start, stop):
            continue
        for product in ("WSA_VEL", "WSA_OUT"):
            folder = f"{version}/R21.5/{product}/{source}/{month:%Y/%m}/"
            for name in index(ISWA_SOLAR + folder):
                if name.endswith(".fits"):
                    yield Item(ISWA_SOLAR + folder + name, f"{F_SERIES}/ccmc/wsa/{folder}{name}")


NCEI_ENLIL = "https://archive.data.noaa.gov/satellite-spaceweather"
NCEI_BKG_SPANS = [(date(2019, 9, 10), date(2019, 10, 19)), (date(2021, 9, 1), date(2021, 10, 1)), (date(2024, 7, 1), date(2024, 8, 1))]


def ncei_wsaenlil_bkg(start: date, stop: date) -> Iterator[Item]:
    """NOAA NCEI SWPC operational WSA-ENLIL background runs (one tar.gz a day), listed from the S3 bucket behind the archive."""
    for first, last in NCEI_BKG_SPANS:
        first, last = max(first, start), min(last, stop)
        for month in months(first, last):
            prefix = f"SWPC/Models/ENLIL/swpc_wsaenlil_bkg/{month:%Y/%m}/"
            listing = get(f"{NCEI_ENLIL}?list-type=2&prefix={prefix}").decode()
            if "<IsTruncated>true" in listing:
                raise ValueError(f"NCEI listing of {prefix} is truncated")
            for key in re.findall(r"<Key>([^<]+\.tar\.gz)</Key>", listing):
                stamp = re.search(r"_(\d{8})_", key)
                if stamp and first <= datetime.strptime(stamp[1], "%Y%m%d").date() < last:
                    yield Item(f"{NCEI_ENLIL}/{key}", f"{F_SERIES}/ncei/swpc-wsaenlil-bkg/{month:%Y/%m}/{key.rsplit('/', 1)[1]}")


SPDF = "https://spdf.gsfc.nasa.gov/pub/data/"


def _spdf_yearly(folder: str, target: str, start: date, stop: date, wanted=lambda name: True) -> Iterator[Item]:
    for year in range(start.year, stop.year + (stop > date(stop.year, 1, 1))):
        for name in index(f"{SPDF}{folder}{year}/"):
            if name.endswith(".cdf") and wanted(name):
                yield Item(f"{SPDF}{folder}{year}/{name}", f"{F_SERIES}/spdf/{target}/{year}/{name}")


def _month_in(name: str, start: date, stop: date) -> bool:
    stamp = re.search(r"_(\d{6})01_v", name)
    return bool(stamp) and start <= datetime.strptime(stamp[1], "%Y%m").date() < stop


def omni2_hourly(start: date, stop: date) -> Iterator[Item]:
    return _spdf_yearly("omni/omni_cdaweb/hourly/", "omni2-h0-mrg1hr", start, stop)


# COHO1HR merged magnetic field and plasma, monthly CDF: spacecraft -> (SPDF folder, months asked for)
COHO_SPANS = {"sta": ("stereo/ahead/coho1hr_magplasma/", [(date(2019, 1, 1), date(2027, 1, 1))]),
              "psp": ("psp/coho1hr_magplasma/cdf/", [(date(2021, 1, 1), date(2022, 1, 1)), (date(2024, 7, 1), date(2024, 8, 1))]),
              "solo": ("solar-orbiter/coho1hr_magplasma/", [(date(2021, 9, 1), date(2021, 11, 1)), (date(2024, 7, 1), date(2024, 8, 1))])}


def coho1hr(start: date, stop: date) -> Iterator[Item]:
    for craft, (folder, spans) in COHO_SPANS.items():
        for first, last in spans:
            first, last = max(first, start), min(last, stop)
            if first < last:
                yield from _spdf_yearly(folder, f"coho1hr-{craft}", first, last, lambda name, a=first, b=last: _month_in(name, a, b))


def icme_lists(start: date, stop: date) -> Iterator[Item]:
    """Helio4Cast ICMECAT (csv and its column header) and the Richardson & Cane near-Earth ICME table; checked monthly."""
    base = "https://helioforecast.space/static/sync/icmecat/"
    for name in ("HELIO4CAST_ICMECAT_v23.csv", "HELIO4CAST_ICMECAT_v23_header.txt"):
        yield Item(base + name, f"{F_SERIES}/helioforecast/icmecat/{name}", refresh_hours=24.0 * 30)
    yield Item("https://izw1.caltech.edu/ACE/ASC/DATA/level3/icmetable2.htm",
               f"{F_SERIES}/caltech/richardson-cane-icme/icmetable2.htm", refresh_hours=24.0 * 30)


ISWA_TIMELINE = "https://iswa.ccmc.gsfc.nasa.gov/iswa_data_tree/model/heliosphere/wsa-enlil-cone/velocity-density-timeline-DATA/"


def iswa_enlil_timeline(start: date, stop: date) -> Iterator[Item]:
    """CCMC iSWA WSA-ENLIL-Cone run time lines (Earth and spacecraft), 2019-09 .. 2019-10."""
    for month in months(max(start, date(2019, 9, 1)), min(stop, date(2019, 11, 1))):
        for name in index(f"{ISWA_TIMELINE}{month:%Y/%m}/"):
            if name.endswith(".dat"):
                yield Item(f"{ISWA_TIMELINE}{month:%Y/%m}/{name}", f"{F_SERIES}/ccmc/wsa-enlil-cone-timeline/{month:%Y/%m}/{name}")


READING_REPO = "University-of-Reading-Space-Science/Time-dependent_solar_wind"


def reading_td_wind(start: date, stop: date) -> Iterator[Item]:
    """The `data/` inputs of the Reading time-dependent solar wind repository (Owens et al.), at the main branch."""
    listing = json.loads(get(f"https://api.github.com/repos/{READING_REPO}/contents/data"))
    for entry in listing:
        if entry["type"] == "file" and not entry["name"].startswith("."):
            yield Item(entry["download_url"], f"{F_SERIES}/reading/time-dependent-solar-wind/data/{entry['name']}")


PRODUCTS: dict[str, tuple[Callable[[date, date], Iterator[Item]], date]] = {
    "kp": (kp, date(1932, 1, 1)),
    "dst": (dst, date(2000, 1, 1)),
    "omni-hro-1min": (lambda a, b: omni_hro(a, b, "1min"), date(2010, 1, 1)),
    "omni-hro-5min": (lambda a, b: omni_hro(a, b, "5min"), date(2010, 1, 1)),
    "rtsw": (rtsw, date(2026, 12, 1)),
    "donki-cme": (donki_cme, date(2010, 1, 1)),
    "horizons": (horizons, date(2010, 1, 1)),
    "ts05": (ts05, date(2010, 1, 1)),
    "ccmc-wsa": (ccmc_wsa, date(2019, 9, 1)),
    "ncei-wsaenlil-bkg": (ncei_wsaenlil_bkg, date(2019, 9, 10)),
    "omni2-hourly": (omni2_hourly, date(2019, 1, 1)),
    "coho1hr": (coho1hr, date(2019, 1, 1)),
    "icme-lists": (icme_lists, date(1996, 1, 1)),
    "iswa-enlil-timeline": (iswa_enlil_timeline, date(2019, 9, 1)),
    "reading-td-wind": (reading_td_wind, date(2024, 1, 1)),
}
# What `update` fetches when a project needs these products (no schedule: only NRT follows the providers continuously).
# OMNI HRO over 2010- (about 7 GB) is fetched by period on request.
UPDATE = ("kp", "dst", "rtsw", "donki-cme", "horizons", "ts05")


def items(name: str, start: date | None = None, stop: date | None = None) -> Iterator[Item]:
    make, first = PRODUCTS[name]
    return make(max(start or first, first), stop or (_today() + timedelta(days=1)))


def _month(text: str) -> date:
    return datetime.strptime(text, "%Y-%m").date() if len(text) == 7 else date.fromisoformat(text)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["update", "fetch"])
    parser.add_argument("product", nargs="?", choices=sorted(PRODUCTS))
    parser.add_argument("--only", nargs="+", choices=sorted(PRODUCTS), help="update: only these products")
    parser.add_argument("--start", type=_month)
    parser.add_argument("--stop", type=_month)
    args = parser.parse_args()
    names = [args.product] if args.command == "fetch" else (args.only or UPDATE)
    if args.command == "fetch" and not args.product:
        parser.error("fetch needs a product")
    for name in names:
        started = time.monotonic()
        result = collect(items(name, args.start, args.stop))
        print(datetime.now(UTC).isoformat(timespec="seconds"), name, json.dumps(result),
              f"in {time.monotonic() - started:.0f} s", flush=True)


if __name__ == "__main__":
    main()
