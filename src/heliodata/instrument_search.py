"""Search SECCHI, LASCO/EIT, Metis and ASPIICS science archives by UTC."""

import re
from datetime import UTC, datetime, timedelta
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from . import collect, image_sets, sci_archive
from .remote_products import _read_json, soar_filename_url
from .vpn_route import with_vpn_fallback

NRL = "https://lasco-www.nrl.navy.mil/lz/level_05/"
P3SC = "https://p3sc.oma.be/"
EUV = (171, 195, 284, 304)
METIS = {"metis-image": "vl-image", "metis-tb": "vl-tb", "metis-pb": "vl-pb"}
ASPIICS = {
    "aspiics-l1": ("L1", "wb"),
    "aspiics-l2": ("L2", "wb"),
    "aspiics-bt": ("L3", "bt"),
    "aspiics-pb": ("L3", "pb"),
}
SECCHI = {
    **{f"euvib-{w}": ("B", "euvi", w) for w in EUV},
    **{
        f"{ship}-cor{n}": (ship[-1].upper(), f"cor{n}", None)
        for ship in ("sta", "stb")
        for n in (1, 2)
    },
}
SOHO = {
    **{f"eit-{w}": ("c4", w) for w in EUV},
    **{f"lasco-c{n}": (f"c{n}", None) for n in (1, 2, 3)},
}
PRODUCTS = set(METIS) | set(ASPIICS) | set(SECCHI) | set(SOHO)


def _item(key, name, when, url, product, *, kind="http", size=None, day=None):
    collect.require_approved(url)
    day = day or when
    return dict(
        key=key,
        name=name,
        observed=when.timestamp(),
        bytes=size,
        exact=int(size is not None),
        target=f"sci/{product}/{day:%Y/%m/%d}/{name}",
        source=dict(kind=kind, url=url),
        scope="search",
    )


def _summary(url, complete):
    try:
        return with_vpn_fallback(lambda: image_sets._summary(url, complete))
    except HTTPError as exc:
        if exc.code == 404:
            return []
        raise


def _secchi(key, first, stop):
    ship, detector, wave = SECCHI[key]
    code = "eu" if wave else "c" + detector[-1]
    root = image_sets.SECCHI.removesuffix("a/") + ship.lower() + "/"
    channels = ("img",) if wave else ("seq", "img") if detector == "cor2" else ("seq",)
    if (ship == "B" and first.year > 2014) or stop.year < 2006:
        return
    for month, _ in sci_archive.months(first, stop):
        for channel in channels:
            index = f"{root}summary/scc{ship}{month:%Y%m}.{channel}.{code}"
            for line in _summary(
                index, month.strftime("%Y%m") < datetime.now(UTC).strftime("%Y%m")
            ):
                fields = [s.strip() for s in line.split("|")]
                if (
                    len(fields) != 15
                    or fields[2] != detector.upper()
                    or fields[-1] != "0"
                    or not re.fullmatch(
                        r"\d{8}_\d{6}_[nsdm][45]" + code + ship + r"\.fts", fields[0]
                    )
                ):
                    continue
                name = fields[0]
                try:
                    t = datetime.strptime(fields[1], "%Y/%m/%d %H:%M:%S").replace(
                        tzinfo=UTC
                    )
                    if not first <= t < stop or not float(fields[3]) > 0:
                        continue
                    if wave and float(fields[7]) != wave:
                        continue
                    # UTC DATE-OBS in the listing can differ from the paired A/B filename.
                    day = datetime.strptime(name[:8], "%Y%m%d")
                except ValueError:
                    continue
                url = f"{root}{channel}/{detector}/{day:%Y%m%d}/{name}"
                product = (
                    f"st{ship.lower()}/{detector}/L0/"
                    + (f"{wave}/" if wave else "")
                    + "ssc"
                )
                yield _item(key, name, t, url, product, day=day)


def _soho(key, first, stop):
    channel, wave = SOHO[key]
    day = first.replace(hour=0, minute=0, second=0, microsecond=0)
    while day < stop:
        if day.year < 1996 or (
            channel == "c1" and day >= datetime(1998, 7, 1, tzinfo=UTC)
        ):
            day += timedelta(days=1)
            continue
        path = f"{day:%y%m%d}/{channel}/"
        root = NRL
        try:
            lines = _summary(
                root + path + "img_hdr.txt", day.date() < datetime.now(UTC).date()
            )
        except OSError:
            root = image_sets.LASCO
            lines = _summary(
                root + path + "img_hdr.txt", day.date() < datetime.now(UTC).date()
            )
        for line in lines:
            fields = line.split()
            if (
                len(fields) < 10
                or not re.fullmatch(channel[-1] + r"\d{7}\.fts", fields[0])
                or fields[3] != ("EIT" if wave else channel.upper())
            ):
                continue
            if wave and (
                f"{wave}A" not in fields[9:] or fields[5:7] != ["1024", "1024"]
            ):
                continue
            try:
                if not float(fields[4]) > 0:
                    continue
                t = datetime.fromisoformat(
                    fields[1].replace("/", "-") + "T" + fields[2]
                ).replace(tzinfo=UTC)
            except ValueError:
                continue
            if first <= t < stop and t.date() == day.date():
                product = (
                    f"eit/L0.5/{wave}" if wave else f"lasco-{channel}/L0.5/white-light"
                )
                yield _item(
                    key, fields[0], t, root + path + fields[0], f"soho/{product}/nrl"
                )
        day += timedelta(days=1)


def _metis(key, first, stop):
    day = first.replace(hour=0, minute=0, second=0, microsecond=0)
    while day < stop:
        prefix = f"solo_L2_metis-{METIS[key]}_{day:%Y%m%d}T"
        rows, _ = sci_archive._tap(
            "SELECT file_name,file_size FROM v_public_files WHERE instrument='METIS' "
            f"AND processing_level='L2' AND file_name LIKE '{prefix}%'"
        )
        latest = {}
        for row in rows:
            name = row["file_name"]
            m = re.fullmatch(prefix + r"(\d{6})_(V\d+)\.fits", name)
            if not m:
                continue
            t = datetime.strptime(f"{day:%Y%m%d}" + m[1], "%Y%m%d%H%M%S").replace(
                tzinfo=UTC
            )
            version = int(m[2][1:])
            if first <= t < stop and (t not in latest or latest[t][0] < version):
                item = _item(
                    key,
                    name,
                    t,
                    soar_filename_url(name),
                    f"so/metis/L2/{METIS[key]}/soar-{m[2]}",
                    kind="soar",
                    size=int(row["file_size"]),
                )
                latest[t] = version, item
        yield from (item for _, item in latest.values())
        day += timedelta(days=1)


def _published(level, version):
    # P3SC can index reprocessed records before opening the release folder.
    url = P3SC + f"datarepfiles/{level}/{version}/"
    collect.require_approved(url)
    try:
        with urlopen(Request(url, method="HEAD"), timeout=15):
            return True
    except HTTPError as exc:
        if exc.code in (403, 404):
            return False
        raise


def _aspiics(key, first, stop):
    level, product = ASPIICS[key]
    prefix = f"aspiics_{product}_{level.lower()}_"
    params = [
        ("select", "name,version,DATE-OBS"),
        ("DATE-OBS", "gte." + first.replace(tzinfo=None).isoformat()),
        ("DATE-OBS", "lt." + stop.replace(tzinfo=None).isoformat()),
        ("name", "like." + prefix + "*"),
        ("order", "name.asc"),
        ("limit", 500),
    ]
    published = {}
    offset = 0
    latest = {}
    while True:
        url = P3SC + "api/" + level + "?" + urlencode([*params, ("offset", offset)])
        collect.require_approved(url)
        rows = _read_json(url)
        if not isinstance(rows, list):
            raise TypeError("Invalid ASPIICS response")
        for row in rows:
            name = row["name"]
            m = re.fullmatch(prefix + r"(\d{8}T\d{6}_[A-Za-z0-9]+)_(v\d+)\.fits", name)
            if not m or m[2] != row["version"]:
                continue
            if m[2] not in published:
                published[m[2]] = _published(level, m[2])
            if not published[m[2]]:
                continue
            t = datetime.fromisoformat(row["DATE-OBS"])
            t = t.astimezone(UTC) if t.tzinfo else t.replace(tzinfo=UTC)
            version = int(m[2][1:])
            if first <= t < stop and (m[1] not in latest or latest[m[1]][0] < version):
                item = _item(
                    key,
                    name,
                    t,
                    P3SC + f"datarepfiles/{level}/{m[2]}/{name}",
                    f"proba3/aspiics/{level}/{product}/rob",
                )
                latest[m[1]] = version, item
        if len(rows) < 500:
            break
        offset += len(rows)
        if offset >= 50000:
            raise ValueError("Narrow the ASPIICS time window.")
    yield from (item for _, item in latest.values())


def listing(key, first, stop):
    for products, method in (
        (SECCHI, _secchi),
        (SOHO, _soho),
        (METIS, _metis),
        (ASPIICS, _aspiics),
    ):
        if key in products:
            return sorted(method(key, first, stop), key=lambda item: item["observed"])
    raise ValueError("Unsupported imaging product")
