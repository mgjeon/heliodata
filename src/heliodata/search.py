"""List provider metadata without acquiring the download lock. Select one provider identity for collection."""

import argparse
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath

from . import collect, instrument_search
from . import sci_archive as archive

MDI = {"mdi-m": "mdi.fd_M_96m_lev182", "mdi-ic": "mdi.fd_Ic"}
HMI = {
    "hmi-720s": "hmi.M_720s",
    "hmi-ic": "hmi.Ic_720s",
    "hmi-icflat": "hmi.Ic_noLimbDark_720s",
}
ADAPT = {
    "adapt-gong": "adapt-gong",
    "adapt-hmi": "adapt-hmi",
    "adapt-phi": "adapt-hmi-phi",
    "adapt-phi-nrt": "adapt-hmi-phi-nrt",
}
AIA = {f"aia-{w}": w for w in (94, 131, 171, 193, 211, 304, 335, 1600, 1700)}
DAILY = {"hmi": archive.DAILY["polfil"], "hmi-nrt": archive.DAILY_NRT["polfil-nrt"]}
PRODUCTS = (
    set(HMI)
    | set(MDI)
    | instrument_search.PRODUCTS
    | set(ADAPT)
    | set(AIA)
    | set(DAILY)
    | {
        "hmi-cr",
        "gong",
        "gong-cr",
        "phi-fdt-v03",
        "phi-icnt",
        "fsi-174",
        "fsi-304",
        "euvi-171",
        "euvi-195",
        "euvi-284",
        "euvi-304",
    }
)


def _jsoc(key, first, stop):
    from astropy.time import Time

    from . import jsoc

    wave = AIA.get(key)
    if wave:
        series = "aia.lev1_uv_24s" if wave >= 1600 else "aia.lev1_euv_12s"
        segment = "image"
    elif key in MDI:
        series, segment = MDI[key], "data"
    elif key in DAILY:
        series, segment = DAILY[key]
    else:
        series = HMI[key]
        segment = "magnetogram" if key == "hmi-720s" else None
        if not segment:
            names = [s["name"] for s in jsoc.series_struct(series)["segments"]]
            segment = next((n for n in names if n.lower() == "continuum"), None)
            if not segment and len(names) == 1:
                segment = names[0]
            if not segment:
                raise ValueError("Ambiguous HMI continuum segment")
    # Search by slot with padding, then cut on the actual observation timestamp.
    pad = timedelta(minutes=96 if key in MDI else 12 if not wave else 1)

    def slot(t):
        return Time(t).tai.strftime("%Y.%m.%d_%H:%M:%S_TAI")

    ds = f"{series}[{slot(first - pad)}-{slot(stop + pad)}]" + (
        f"[{wave}]" if wave else ""
    )
    collect.require_approved(jsoc.jsoc_info_url({"op": "rs_list", "ds": ds}))
    rows = archive._rows(ds, "T_REC,T_OBS,DSUN_OBS,*recnum*")
    if len(rows) > collect.MAX_RECORDS:
        raise ValueError("JSOC listing too large. Narrow the window.")
    for row in rows:
        t = collect._observed({"T_OBS": row.get("T_OBS")})
        if not t or not first <= t < stop:
            continue
        rec = row["T_REC"]
        item = archive._jsoc_item(
            key,
            series,
            row["*recnum*"],
            segment,
            rec,
            t,
            "search",
            wavelength=wave,
            day=jsoc._parse_jsoc_tai_utc(rec) if key in DAILY else None,
        )
        item["source"]["ds"] = f"{series}[:#{row['*recnum*']}]"
        if re.fullmatch(r"[0-9.eE+-]+", row.get("DSUN_OBS") or ""):
            item["distance"] = float(row["DSUN_OBS"])
        yield item


def _phi(key, first, stop):
    from rawarchive.layout import phi

    from .remote_products import soar_filename_url

    product = "blos" if key == "phi-fdt-v03" else "icnt"
    for day in _days(first, stop):
        prefix = f"solo_L2_phi-fdt-{product}_{day:%Y%m%d}T"
        rows, _ = archive._tap(
            "SELECT file_name,file_size FROM v_public_files WHERE instrument='PHI' AND processing_level='L2' AND "
            f"file_name LIKE '{prefix}%_V03_%'"
        )
        for row in rows:
            name = row["file_name"]
            m = re.fullmatch(prefix + r"(\d{6})_V03_\d+\.fits", name)
            if not m:
                continue
            t = datetime.strptime(f"{day:%Y%m%d}" + m[1], "%Y%m%d%H%M%S").replace(
                tzinfo=UTC
            )
            if not first <= t < stop:
                continue
            release = "R4" if 2024 <= t.year <= 2025 else "R5"
            if not "20220408" <= f"{day:%Y%m%d}" <= "20260815":
                raise ValueError("Unmapped PHI release")
            yield dict(
                key="PHI-" + product,
                name=name,
                observed=t.timestamp(),
                bytes=int(row["file_size"]),
                exact=1,
                target=str(phi(name, release)),
                source=dict(kind="soar", url=soar_filename_url(name)),
                scope="search",
            )


def _days(first, stop):
    day = first.replace(hour=0, minute=0, second=0, microsecond=0)
    while day < stop:
        yield day
        day += timedelta(days=1)


def _fsi(key, first, stop):
    from rawarchive.layout import eui

    from . import sidc_releases

    official = sidc_releases.FOLDER / "202606_release_7.0" / "files_L2.txt"
    with official.open(encoding="utf8") as f:
        release = {line.strip().rsplit("/", 1)[-1] for line in f}
    for day in _days(first, stop):
        for name in archive._sidc_day(day):
            if (
                not name.startswith("solo_L2_eui-fsi" + key[4:] + "-image_")
                or name not in release
            ):
                continue
            stamp = name.split("_")[3]
            t = datetime.strptime(
                stamp, "%Y%m%dT%H%M%S%f" if len(stamp) > 15 else "%Y%m%dT%H%M%S"
            ).replace(tzinfo=UTC)
            if first <= t < stop:
                yield dict(
                    key="EUI" + key[4:],
                    name=name,
                    observed=t.timestamp(),
                    bytes=None,
                    exact=0,
                    target=str(eui(name, "sci", "sidc")),
                    source=dict(
                        kind="sidc",
                        url=archive.sidc_url(name),
                        checksum=None,
                        datasum=None,
                    ),
                    scope="search",
                )


def _gong(first, stop, rotation=False):
    from rawarchive.layout import map_file

    from .remote_products import GONG_QR_ROOT

    def links(url):
        try:
            return archive._links(url)
        except OSError as exc:
            if getattr(exc, "code", None) == 404:
                return []
            raise

    folders = []
    if rotation:
        for month, _ in collect.periods("month", first, stop):
            folders.extend(
                u
                for u in links(f"{GONG_QR_ROOT}/nqs/{month:%Y%m}/")
                if u.rstrip("/").split("/")[-1].startswith("mrnqs") and u.endswith("/")
            )
    else:
        folders = [
            f"{GONG_QR_ROOT}/zqs/{d:%Y%m}/mrzqs{d:%y%m%d}/" for d in _days(first, stop)
        ]
    for folder in folders:
        for url in links(folder):
            name = url.split("/")[-1]
            m = archive.GONG_NAME.fullmatch(name)
            if not m or m["kind"] != ("nqs" if rotation else "zqs"):
                continue
            t = datetime.strptime(m["t"], "%y%m%dt%H%M").replace(tzinfo=UTC)
            if not first <= t < stop:
                continue
            yield dict(
                key="gong-" + m["kind"],
                name=name,
                observed=t.timestamp(),
                bytes=None,
                exact=0,
                target=str(map_file("gong", "mr" + m["kind"], name, day=t.date())),
                source=dict(kind="http", url=url),
                scope="search",
            )


def _rotations(key, low, high):
    if not 1900 <= low <= high <= 3000 or high - low > 24:
        raise ValueError("Invalid CR range")
    if key == "hmi-cr":
        series, segment = archive.SYNOPTIC["synoptic-polfil"]
        for row in archive._rows(f"{series}[{low}-{high}]", "CAR_ROT,*recnum*"):
            cr = int(row["CAR_ROT"])
            item = archive._jsoc_item(
                key,
                series,
                row["*recnum*"],
                segment,
                str(cr),
                archive.rotation_span(cr)[0],
                "search",
                rotation=cr,
            )
            yield dict(item, rotation=cr)
    else:
        for item in _gong(
            archive.rotation_span(low)[0], archive.rotation_span(high)[1], True
        ):
            match = re.search(r"c(\d{4})_000\.fits\.gz$", item["name"])
            if match and low <= int(match[1]) <= high:
                yield dict(item, rotation=int(match[1]))


def listing(key, start, end):
    if key not in PRODUCTS:
        raise ValueError("Unknown product")
    if key.endswith("-cr"):
        return list(_rotations(key, int(start), int(end)))
    first, stop = (datetime.fromisoformat(x) for x in (start, end))
    if first.tzinfo is None or stop.tzinfo is None:
        raise ValueError("Include a UTC offset or Z")
    first, stop = first.astimezone(UTC), stop.astimezone(UTC)
    if not timedelta(0) < stop - first <= timedelta(days=7, seconds=1):
        raise ValueError("Invalid time window")
    if key in instrument_search.PRODUCTS:
        return instrument_search.listing(key, first, stop)
    if key in AIA or key in MDI:
        # Keep each 12 s series request well below the 5000-record limit.
        items = []
        while first < stop:
            until = min(first + timedelta(hours=12), stop)
            items.extend(_jsoc(key, first, until))
            first = until
        return items
    if key in HMI or key in DAILY:
        return list(_jsoc(key, first, stop))
    if key.startswith("phi-"):
        return list(_phi(key, first, stop))
    if key.startswith("fsi-"):
        return list(_fsi(key, first, stop))
    if key.startswith("euvi-"):
        return archive.list_euvi(first, stop, "search", waves=(int(key[5:]),))[0]
    if key == "gong":
        return list(_gong(first, stop))
    return [
        i
        for f, s in collect.periods("year", first, stop)
        for i in archive.list_adapt(ADAPT[key], f, s, "search")[0]
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("product", choices=sorted(PRODUCTS))
    parser.add_argument("start")
    parser.add_argument("stop")
    parser.add_argument("--select")
    parser.add_argument("--by")
    parser.add_argument("--progress", action="store_true", help="Stream JSON transfer progress with --select")
    args = parser.parse_args()
    from .transfer_progress import monitor
    with monitor(args.progress and args.select) as state:
        _execute(args,parser,state)


def _execute(args,parser,state):
    items = {i["name"]: i for i in listing(args.product, args.start, args.stop)}
    if not args.select:
        print(
            json.dumps(
                [
                    dict(
                        name=i["name"],
                        utc=datetime.fromtimestamp(i["observed"], UTC).isoformat(
                            timespec="milliseconds"
                        )[:-6],
                        rotation=i.get("rotation"),
                        distance=i.get("distance"),
                    )
                    for i in items.values()
                ]
            )
        )
        return
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", args.by or "") or args.select not in items:
        parser.error("Require --by and an exact listed file")
    item = items[args.select]
    if state is not None and item.get("exact"):
        state["total"]=item.get("bytes")
    # Use the same product label as the STEREO science collector.
    if args.product.startswith("euvi-"):
        item["key"] = "STEREO-EUVI"
    if "url" in item["source"]:
        collect.require_approved(item["source"]["url"])
    if not item["target"].startswith(collect.on_demand.F_RAW + "/"):
        item["target"] = collect.on_demand.on_f(PurePosixPath(item["target"]))
    # A single verified selection can proceed alongside a bulk run.
    request = argparse.Namespace(
        what="images",
        instrument=args.product,
        quantity="interactive",
        interactive=True,
        by=args.by,
        selected_items=[item],
        plan=False,
        rate_mb=5.0,
        rest=600.0,
        idle_passes=1,
    )
    done = collect.collect(request)["done"]
    if args.product in instrument_search.SOHO:
        try:
            collect.soho_ephemeris(datetime.fromtimestamp(item["observed"], UTC).year)
        except (OSError, ValueError):
            done["orbit"] = "unavailable"
    print(json.dumps(done))


if __name__ == "__main__":
    main()
