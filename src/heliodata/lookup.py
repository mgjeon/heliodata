"""Find raw originals for other projects: one read-only interface over the raw catalogue (user approval 2026-12-10, board A37).

Projects call these instead of querying the catalogue themselves. Every answer is a list of `Found` (also a dict through
`asdict`): the absolute path, bytes, SHA-256, the identity (DRMS_ID series:recnum:segment for JSOC records, else the provider's
file name), the observation time and the catalogue row's kind, instrument, observation and release.

    scene(time)                         one SDO learning scene (AIA 171/193/304, HMI M_720s, five HMI B_720s segments, the
                                        HMI Mr and Mr_polfil synoptic maps of its Carrington rotation, the AIA pointing table)
    nearest(series, time, tolerance)    the record of `series` observed closest to `time` within `tolerance` seconds
    ephemeris(target, year)             the JPL Horizons table of `target` for `year`

    uv run --locked --no-sync python -m heliodata.lookup scene 2022-03-08T00:00
    uv run --locked --no-sync python -m heliodata.lookup nearest hmi.B_720s 2022-03-08T07:00 --tolerance 720
    uv run --locked --no-sync python -m heliodata.lookup ephemeris sdo 2022

Nothing here writes. The observation time of a JSOC record (whose file name carries no time) comes from the catalogue's
FITS header index, else from the file's own header (T_OBS, else T_REC), read once per process. A SHA-256 the catalogue does
not hold yet is computed from the file (`sha256_source` says which). The catalogue opens read-only (mode=ro).
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path

from . import raw_catalog

# Friendly series names -> (instrument, observation) in the catalogue.
SERIES = {
    "aia.lev1_euv_12s/171": ("AIA", "lev1_euv_12s/171"),
    "aia.lev1_euv_12s/193": ("AIA", "lev1_euv_12s/193"),
    "aia.lev1_euv_12s/211": ("AIA", "lev1_euv_12s/211"),
    "aia.lev1_euv_12s/304": ("AIA", "lev1_euv_12s/304"),
    "hmi.M_720s": ("HMI", "M_720s"),
    "hmi.M_45s": ("HMI", "M_45s"),
    "hmi.S_720s": ("HMI", "S_720s"),
    "hmi.B_720s": ("HMI", "B_720s"),
    "hmi.phasemaps_extended": ("HMI", "phasemaps_extended"),
}
# PHI and EUI: "phi.L2/blos", "phi.LL02/blos", "eui.L2/fsi174-image" ... map to ("PHI"|"EUI", the rest).
INSTRUMENT_PREFIX = {"phi": "PHI", "eui": "EUI"}
B_SEGMENTS = ("field", "inclination", "azimuth", "disambig", "conf_disambig")
JSOC_NAME = re.compile(r"^(?P<series>[a-z]+\.[A-Za-z0-9_]+)\.(?P<recnum>\d+)\.(?P<segment>[A-Za-z0-9_]+)\.fits$")
TAI_UTC = timedelta(seconds=37)


@dataclass(frozen=True)
class Found:
    path: str
    bytes: int
    sha256: str
    sha256_source: str  # "catalogue" or "computed"
    identity: str  # DRMS_ID (series:recnum:segment) or the provider's file name
    observed_utc: str | None
    kind: str
    instrument: str | None
    observation: str | None
    release: str | None
    delta_seconds: float | None = None


def _utc(value) -> datetime:
    moment = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return moment.astimezone(UTC) if moment.tzinfo else moment.replace(tzinfo=UTC)


def _connect(db_path: Path | None = None) -> sqlite3.Connection:
    db = sqlite3.connect((db_path or raw_catalog.database()).as_uri() + "?mode=ro", uri=True, timeout=60)
    db.row_factory = sqlite3.Row
    return db


def _root() -> Path:
    return raw_catalog._root(None)


def identity(name: str) -> str:
    match = JSOC_NAME.match(name)
    return f"{match['series']}:{match['recnum']}:{match['segment']}" if match else name


def _jsoc_time(text: str | None) -> float | None:
    """UTC Unix seconds of a JSOC time keyword: 2022.03.08_07:00:00.000_TAI (HMI, TAI) or 2022-03-07T11:59:58.350 (AIA, UTC)."""
    if not text or str(text).upper() in {"MISSING", "NAN", ""}:
        return None
    text = str(text).strip().rstrip("Z")
    tai = text.endswith("_TAI")
    if tai:
        date, _, clock = text[:-4].partition("_")
        text = date.replace(".", "-") + "T" + clock
    try:
        moment = datetime.fromisoformat(text).replace(tzinfo=UTC)
    except ValueError:
        return None
    return (moment - TAI_UTC if tai else moment).timestamp()


@lru_cache(maxsize=100_000)
def _header_time(path: str, size: int) -> float | None:
    """T_OBS (else T_REC) of the HDU holding DRMS_ID, as UTC Unix seconds; JSOC times are TAI."""
    from astropy.io import fits

    try:
        with fits.open(path, memmap=False, lazy_load_hdus=True) as hdus:
            for hdu in hdus:
                header = hdu.header
                if "T_OBS" in header or "T_REC" in header:
                    return _jsoc_time(header.get("T_OBS")) or _jsoc_time(header.get("T_REC"))
    except (OSError, ValueError):
        return None
    return None


def _observed(db, row) -> float | None:
    if row["observed"] is not None:
        return float(row["observed"])
    indexed = db.execute("SELECT t_obs_utc, t_rec_utc FROM fits_headers WHERE path=? AND bytes=?",
                         (row["path"], row["bytes"])).fetchone()
    if indexed and (indexed[0] or indexed[1]):
        return float(indexed[0] or indexed[1])
    return _header_time(str(_root() / row["path"]), row["bytes"])


def _found(row, observed: float | None, target: datetime | None = None) -> Found:
    path = _root() / row["path"]
    digest, source = row["sha256"], "catalogue"
    if not digest:
        from .files import sha256_file

        digest, source = sha256_file(path), "computed"
    return Found(str(path), int(row["bytes"]), digest, source, identity(row["name"]),
                 datetime.fromtimestamp(observed, UTC).isoformat() if observed is not None else None, row["kind"],
                 row["instrument"], row["observation"], row["release"],
                 None if target is None or observed is None else round(observed - target.timestamp(), 3))


def resolve_series(series: str) -> tuple[str, str]:
    if series in SERIES:
        return SERIES[series]
    prefix, _, rest = series.partition(".")
    if prefix in INSTRUMENT_PREFIX and rest:
        return INSTRUMENT_PREFIX[prefix], rest
    raise ValueError(f"unknown series {series!r}; known: {sorted(SERIES)} or phi.<level>/<product>, eui.<level>/<product>")


def _candidates(db, instrument: str, observation: str, time: datetime, tolerance: float):
    first = time - timedelta(seconds=tolerance)
    last = time + timedelta(seconds=tolerance)
    # An archive folder can be dated by record time even when its observation is across UTC midnight.
    # For files without an indexed observation time, let the FITS header decide within adjoining folders.
    first_day = (first - timedelta(days=1)).date().isoformat()
    last_day = (last + timedelta(days=1)).date().isoformat()
    return db.execute("SELECT * FROM files WHERE kind='observation' AND status='current' AND variant=0 AND instrument=? "
                      "AND observation=? AND (observed BETWEEN ? AND ? OR (observed IS NULL AND day BETWEEN ? AND ?)) "
                      "ORDER BY path", (instrument, observation, first.timestamp(), last.timestamp(), first_day, last_day)).fetchall()


def nearest(series: str, time, tolerance: float = 720.0, *, segment: str | None = None, db_path: Path | None = None) -> list[Found]:
    """Files of the record of `series` observed closest to `time` within `tolerance` seconds (every segment of that record
    unless `segment` names one; every release of that observation for PHI and EUI). Empty when none is close enough."""
    instrument, observation = resolve_series(series)
    target = _utc(time)
    with closing(_connect(db_path)) as db:
        timed = []
        for row in _candidates(db, instrument, observation, target, tolerance):
            if segment is not None and not row["name"].endswith(f".{segment}.fits"):
                continue
            observed = _observed(db, row)
            if observed is not None and abs(observed - target.timestamp()) <= tolerance:
                timed.append((abs(observed - target.timestamp()), observed, row))
        if not timed:
            return []
        best = min(delta for delta, _, _ in timed)
        chosen = [(observed, row) for delta, observed, row in timed if delta == best]
        record = {_record(row["name"]) for _, row in chosen}
        times = {row["path"]: observed for _, observed, row in timed}
        rows = _one_per_record([row for _, _, row in timed if _record(row["name"]) in record])
        return [_found(row, times[row["path"]], target) for row in rows]


def _record(name: str) -> str:
    match = JSOC_NAME.match(name)
    return f"{match['series']}:{match['recnum']}" if match else name


def _one_per_record(rows) -> list:
    """One file per record identity: prefer the E: copy, then a copy in the current archive layout."""
    best = {}
    for row in rows:
        key = identity(row["name"]).lower()
        path = row["path"]
        rank = (not path.startswith("f-raw/"), path.startswith(raw_catalog.LEGACY_EUI))
        if key not in best or rank < best[key][0]:
            best[key] = (rank, row)
    return sorted((row for _, row in best.values()), key=lambda row: row["path"])


def _synoptic(db, observation: str, rotation: int) -> list:
    return _one_per_record(db.execute("SELECT * FROM files WHERE kind='observation' AND status='current' AND variant=0 AND instrument='HMI map' "
                      "AND lower(observation)=lower(?) AND path LIKE ? ORDER BY path",
                      (observation, f"%/CR{rotation:04d}/%")).fetchall())


def _pointing(db, day: datetime) -> list:
    rows = db.execute("SELECT * FROM files WHERE kind='series' AND status='current' AND observation='aia-master-pointing' "
                      "AND name='pointing.ecsv' AND day<=? ORDER BY day DESC LIMIT 1", (day.date().isoformat(),)).fetchall()
    return rows


def scene(time, *, aia_tolerance: float = 60.0, hmi_tolerance: float = 720.0, db_path: Path | None = None) -> dict[str, list[Found]]:
    """One SDO learning scene at `time` (00 or 12 UTC slots): each key a list of `Found` (empty when missing)."""
    from astropy.time import Time
    from sunpy.coordinates import sun

    target = _utc(time)
    out = {f"aia_{wave}": nearest(f"aia.lev1_euv_12s/{wave}", target, aia_tolerance, db_path=db_path) for wave in (171, 193, 304)}
    out["hmi_m_720s"] = nearest("hmi.M_720s", target, hmi_tolerance, segment="magnetogram", db_path=db_path)
    b = nearest("hmi.B_720s", target, hmi_tolerance, db_path=db_path)
    out["hmi_b_720s"] = [item for item in b if item.identity.rsplit(":", 1)[-1] in B_SEGMENTS]
    rotation = int(sun.carrington_rotation_number(Time(target)))
    with closing(_connect(db_path)) as db:
        out["synoptic_mr"] = [_found(row, None) for row in _synoptic(db, "synoptic_mr_720s", rotation)]
        out["synoptic_mr_polfil"] = [_found(row, None) for row in _synoptic(db, "synoptic_mr_polfil_720s", rotation)]
        out["aia_pointing"] = [_found(row, None) for row in _pointing(db, target)]
    return out


def held_names(names, *, db_path=None, root=None):
    """Current provider files with unique basenames, including series outside science layouts."""
    root = root or _root()
    names = sorted(set(names))
    held = set()
    with closing(_connect(db_path)) as db:
        for i in range(0, len(names), 500):
            batch = names[i:i+500]
            marks = ",".join("?" for _ in batch)
            for name, path in db.execute(f"SELECT name,path FROM files WHERE status='current' AND name IN ({marks})", batch):
                if (root / path).is_file():
                    held.add(name)
    return held


def image_candidates(instrument, start, stop, *, db_path=None, root=None):
    """Possible exposure paths from both science and provider layouts; check DATE-OBS in the FITS headers."""
    root = root or _root()
    start, stop = _utc(start), _utc(stop)
    first, last = start.date(), (stop - timedelta(microseconds=1)).date()
    paths = set()
    with closing(_connect(db_path)) as db:
        def add(condition, values):
            for (name,) in db.execute("SELECT path FROM files WHERE status='current' AND " + condition, values):
                path = root / name
                if not path.is_relative_to(root) or ".." in path.parts:
                    raise ValueError("Invalid HELIODATA path")
                paths.add(path)
        if instrument != "c2":
            observation = {"aia":"lev1_euv_12s/193","euvi":"L0/195","cor2":"L0"}[instrument]
            lo = first - timedelta(days=int(start.hour == 0 and first.year > 1))
            hi = last + timedelta(days=int(last.year < 9999 and (stop.hour == 23 or stop.date() != last)))
            add("kind='observation' AND variant=0 AND instrument=? AND observation=? AND day BETWEEN ? AND ?",
                (instrument.upper(), observation, lo.isoformat(), hi.isoformat()))
        for offset in range((last - first).days + 1):
            day = first + timedelta(days=offset)
            for drive in ("f-raw", "f-nrt"):  # requested files on E: and F:
                if instrument == "c2":
                    add("path GLOB ?", (f"{drive}/archive/umbra.nascom.nasa.gov/pub/lasco_level05/{day:%y%m%d}/c2/2???????.fts",))
                elif instrument in ("cor2", "euvi"):
                    for series in ("img", "seq"):
                        add("path GLOB ?", ((f"{drive}/archive/stereo-ssc.nascom.nasa.gov/pub/ins_data/secchi/"
                                            f"L0/a/{series}/{instrument}/{day:%Y%m%d}/*.fts"),))
            if instrument in ("cor2", "euvi"):
                add("name GLOB ?", (f"{day:%Y%m%d}_??????_n4{'c2' if instrument=='cor2' else 'eu'}A.fts",))
    return paths


def ephemeris(target: str, year: int, *, db_path: Path | None = None) -> list[Found]:
    """The JPL Horizons table of `target` (e.g. sdo, stereo-a, ace, psp) for `year`."""
    with closing(_connect(db_path)) as db:
        rows = db.execute("SELECT * FROM files WHERE kind='series' AND status='current' AND observation='horizons' AND name=?",
                          (f"horizons_{target.lower()}_{int(year)}.txt",)).fetchall()
        return [_found(row, None) for row in rows]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    one = sub.add_parser("scene")
    one.add_argument("time")
    near = sub.add_parser("nearest")
    near.add_argument("series")
    near.add_argument("time")
    near.add_argument("--tolerance", type=float, default=720.0)
    near.add_argument("--segment")
    eph = sub.add_parser("ephemeris")
    eph.add_argument("target")
    eph.add_argument("year", type=int)
    args = parser.parse_args(argv)
    if args.command == "scene":
        result = {key: [asdict(item) for item in items] for key, items in scene(args.time).items()}
    elif args.command == "nearest":
        result = [asdict(item) for item in nearest(args.series, args.time, args.tolerance, segment=args.segment)]
    else:
        result = [asdict(item) for item in ephemeris(args.target, args.year)]
    print(json.dumps(result, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
