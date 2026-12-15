"""Provider exposure lists for collect images. Only listed files can enter the queue."""

from __future__ import annotations

import re
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath
from urllib.error import HTTPError
from urllib.request import urlopen

from . import jsoc, lookup, on_demand, sci_archive
from .collect import file_items, file_target, require_approved

SECCHI = "https://stereo-ssc.nascom.nasa.gov/pub/ins_data/secchi/L0/a/"
LASCO = "https://umbra.nascom.nasa.gov/pub/lasco_level05/"
CAL = "https://soho.nascom.nasa.gov/solarsoft/stereo/secchi/calibration/"
COR_BG = "https://soho.nascom.nasa.gov/sdb/stereo/secchi/backgrounds/a/monthly_min/"
C2_BG = "https://umbra.nascom.nasa.gov/sdb/soho/lasco/monthly/"
QUANTITIES = {"aia": ("rate",), "euvi": ("flux",), "cor2": ("corr", "pb", "total", "tb"), "c2": ("tb", "rate", "diff")}


def _summary(url, complete):
    """Reuse archived indices for completed periods. Current months can still grow."""
    require_approved(url)
    if complete:
        target = on_demand.on_f(file_target(url))
        with closing(lookup._connect()) as db:
            row = db.execute("SELECT path FROM files WHERE status='current' AND path=?", (target,)).fetchone()
        if row:
            path = lookup._root() / row[0]
            if path.is_file():
                return path.read_text(encoding="ascii", errors="replace").splitlines()
    with urlopen(url, timeout=45) as response:
        return response.read().decode("ascii", errors="replace").splitlines()


def _aia(start, stop):
    require_approved(jsoc.jsoc_info_url({}))
    series = "aia.lev1_euv_12s"
    begin = start - timedelta(seconds=24)
    while begin < stop + timedelta(seconds=24):
        end = min(begin + timedelta(hours=12), stop + timedelta(seconds=24))
        ds = f"{series}[{begin:%Y-%m-%dT%H:%M:%S}Z-{end:%Y-%m-%dT%H:%M:%S}Z][193]"
        for row in sci_archive._rows(ds, "T_REC,T_OBS,DATE-OBS,QUALITY,WAVELNTH,*recnum*"):
            if not jsoc.hmi_quality_allowed(row.get("QUALITY"), allowed_bits=0) or row["WAVELNTH"] != "193":
                continue
            when = sci_archive._aia_time(row["DATE-OBS"])
            if start <= when < stop and re.fullmatch(r"\d+", row["*recnum*"]):
                item = sci_archive._jsoc_item(
                    "AIA193-selected",
                    series,
                    row["*recnum*"],
                    "image",
                    row["T_REC"],
                    sci_archive._aia_time(row["T_OBS"]),
                    "",
                    wavelength=193,
                )
                item["target"] = on_demand.on_f(PurePosixPath(item["target"]))
                yield when, [item]
        begin = end


def _secchi(instrument, start, stop):
    cor = instrument == "cor2"
    folder, code = ("seq", "c2") if cor else ("img", "eu")
    groups = defaultdict(dict)
    for month, _ in sci_archive.months(start, stop):
        index = f"{SECCHI}summary/sccA{month:%Y%m}.{folder}.{code}"
        for line in _summary(index, month.strftime("%Y%m") < datetime.now(UTC).strftime("%Y%m")):
            fields = [s.strip() for s in line.split("|")]
            if (
                len(fields) != 15
                or fields[2] != instrument.upper()
                or fields[4:6] != ["2048", "2048"]
                or fields[14] != "0"
                or not re.fullmatch(r"\d{8}_\d{6}_n4" + code + r"A\.fts", fields[0])
            ):
                continue
            when = datetime.strptime(fields[1], "%Y/%m/%d %H:%M:%S").replace(tzinfo=UTC)
            if not start <= when < stop or float(fields[3]) <= 0:
                continue
            name, channel = fields[0], float(fields[7])
            if channel not in ((0, 120, 240) if cor else (195,)):
                continue
            url = f"{SECCHI}{folder}/{instrument}/{when:%Y%m%d}/{name}"
            item = file_items([url], "")[0][0]
            item["observed"] = when.timestamp()
            if cor:
                groups[when.replace(minute=0, second=0)][name] = (channel, when, item)
            else:
                from rawarchive.layout import euvi

                item.update(key="STEREO-EUVI", target=on_demand.on_f(euvi(name, 195)))
                yield when, [item]
    for group in groups.values():
        ordered = sorted(group.values(), key=lambda x: x[0])
        times = [t for _, t, _ in ordered]
        if [a for a, _, _ in ordered] == [0, 120, 240] and max(times) - min(times) <= timedelta(seconds=95):
            yield datetime.fromtimestamp(sum(t.timestamp() for t in times) / 3, UTC), [i for _, _, i in ordered]


def _c2(start, stop):
    day = start.replace(hour=0, minute=0, second=0, microsecond=0)
    while day < stop:
        folder = f"{LASCO}{day:%y%m%d}/c2/"
        for line in _summary(folder + "img_hdr.txt", day.date() < datetime.now(UTC).date()):
            f = line.split()
            if (
                len(f) < 11
                or not re.fullmatch(r"2\d{7}\.fts", f[0])
                or f[3] != "C2"
                or f[5:11] != ["1024", "1024", "20", "1", "Orange", "Clear"]
                or float(f[4]) <= 0
            ):
                continue
            when = datetime.fromisoformat(f[1].replace("/", "-") + "T" + f[2]).replace(tzinfo=UTC)
            if start <= when < stop and when.date() == day.date():
                item = file_items([folder + f[0]], "")[0][0]
                item["observed"] = when.timestamp()
                yield when, [item]
        day += timedelta(days=1)


def _backgrounds(instrument, quantity, start, stop):
    """List relevant calibration candidates. Final roll and interpolation use FITS headers."""
    if instrument == "euvi":
        yield CAL + "20060823_wav195_fCeuA.fts"
    if instrument == "cor2" and quantity != "tb":
        yield CAL + "20060929_vignet_vCc2A.fts"
    if instrument == "cor2" and quantity in ("tb", "corr"):
        days = 30
        patterns = ["mc2A_pTBr_"] if quantity == "tb" else ["mc2A_p000_", "mc2A_p120_", "mc2A_p240_"]
        folders = [
            f"{COR_BG}{month:%Y%m}/"
            for month, _ in sci_archive.months(start - timedelta(days=days), stop + timedelta(days=days))
        ]
    elif instrument == "c2" and quantity != "rate":
        patterns, folders, days = ["2m_orcl_", "2mr_orcl_"], [C2_BG, C2_BG + "rolled/"], 15
    else:
        return
    available = defaultdict(set)
    for folder in folders:
        require_approved(folder)
        try:
            links = sci_archive._links(folder)
        except HTTPError as exc:
            if exc.code == 404:
                continue
            raise
        for url in links:
            for prefix in patterns:
                match = re.fullmatch(re.escape(folder + prefix) + r"(\d{6})\.fts", url)
                if match:
                    when = datetime.strptime(match[1], "%y%m%d").replace(tzinfo=UTC)
                    if start.date() - timedelta(days=days) <= when.date() <= stop.date() + timedelta(days=days):
                        available[prefix].add((when, url))
    for files in available.values():
        before = sorted(pair for pair in files if pair[0].date() < start.date())
        after = sorted(pair for pair in files if pair[0].date() > stop.date())
        between = sorted(files.difference(before, after))
        for _, url in before[-1:] + between + after[:1]:
            yield url


def listing(instrument, start, stop, quantity):
    if quantity not in QUANTITIES[instrument] or not timedelta(0) < stop - start <= timedelta(days=2):
        raise ValueError("Invalid image quantity or UTC interval (maximum 48 hours)")
    groups = (
        _aia(start, stop)
        if instrument == "aia"
        else _c2(start, stop)
        if instrument == "c2"
        else _secchi(instrument, start, stop)
    )
    records, items, warnings = [], {}, []
    for when, group in sorted(groups, key=lambda x: x[0]):
        names = [item["name"] for item in group]
        if any(name in items for name in names):
            continue
        records.append({"utc": when.isoformat().replace("+00:00", "Z"), "files": names})
        items.update(zip(names, group, strict=True))
    extra = []
    if records:
        extra, _ = file_items(list(_backgrounds(instrument, quantity, start, stop)), "")
        items.update({item["name"]: item for item in extra})
        if instrument == "c2":
            for year in range(start.year, (stop - timedelta(microseconds=1)).year + 1):
                if not lookup.ephemeris("soho", year):
                    warnings.append(f"SOHO ephemeris {year}")
        if (
            (instrument == "cor2" and quantity in ("tb", "corr")) or (instrument == "c2" and quantity != "rate")
        ) and not any("_orcl_" in i["name"] or i["name"].startswith("mc2A_") for i in extra):
            warnings.append("monthly minimum")
    return {
        "records": records,
        "auxiliary": [i["name"] for i in extra],
        "held": sorted(lookup.held_names(items)),
        "warnings": warnings,
    }, items
