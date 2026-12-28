"""Collect public originals into the raw archive, run by any project that needs them: list what the request names, leave out
what the raw catalogue already holds, and fetch the rest (heliodata.sci_fetch: a lane per source, the JSOC guard, a byte rate,
catalogue registration). Files go to E:/raw through the f-raw junction, under the canonical rawarchive layout; a request too
large for E: goes to F:/raw through f-nrt with `--drive F`.

HELIODATA is a library, not a service: a project runs this command itself; there is no HELIODATA session to ask or notify.
Only provider addresses in approvals.toml are reached (heliodata.approvals). A request for any other address stops before it
lists anything, naming the address; the user decides whether to add it to approvals.toml.

    uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by PROJECT jsoc \\
        "hmi.M_720s[2011.10.01_12:00:00_TAI]" --segment magnetogram
    ... python -m heliodata.collect --by PROJECT files https://gong.nso.edu/.../file.fits.gz
    ... python -m heliodata.collect --by PROJECT product GONG-zqs --start 2019-08-18 --stop 2019-11-01
    ... python -m heliodata.collect --by PROJECT --plan images euvi --quantity flux --start 2026-06-29T19:00 --stop 2026-06-29T21:00
    ... python -m heliodata.collect products            # the named products and what each lists
    ... python -m heliodata.collect status              # rows per product in the collection listing

`--plan` lists and counts without downloading. One bulk collection downloads at a time. Individual search selections share file locks
with bulk workers and use separate progress records. A bulk request is one scope of `<raw>/manifests/on-demand/on-demand.sqlite3`, the listing
heliodata.on_demand keeps, so the same file asked twice, by one project or two, is one row and one download.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import threading
import time
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

from . import approvals, collect_runs, on_demand, sci_archive
from .nrt_queue_metrics import read_snapshot

MAX_RECORDS = 5000  # records of one JSOC record set; a larger set is split by the caller (by day or month)
LOCKS = Path(os.environ.get("LOCALAPPDATA", Path.home())) / "heliodata" / "locks"
SAFE_PART = re.compile(r"^[A-Za-z0-9._+-]+$")
ASK_USER = ("HELIODATA reaches only the provider prefixes in C:/codes/heliodata/approvals.toml. Ask the user to add a prefix for "
            "this address (provider, what it serves, how many files and why); do not ask a HELIODATA session, there is none.")


class NotApproved(approvals.NotApproved):
    """A requested address outside approvals.toml, with what to do about it."""


def require_approved(url: str) -> None:
    if not approvals.url_allowed(url):
        raise NotApproved(f"not in approvals.toml: {url}\n{ASK_USER}")


# ---------------------------------------------------------------------------------------------------------------- listing


def _observed(row: dict) -> datetime | None:
    from . import jsoc

    for name in ("T_OBS", "DATE-OBS", "T_REC"):
        text = (row.get(name) or "").strip()
        if not text:
            continue
        moment = jsoc._parse_jsoc_tai_utc(text)
        if moment is None:
            try:
                moment = sci_archive._aia_time(text)
            except ValueError:
                continue
        return moment
    return None


def jsoc_items(recordset: str, segments: list[str] | None, scope: str) -> tuple[list[dict], str]:
    """Every record of a DRMS record set, each segment in `segments` (default: all of the series), as listing rows. The fetch
    lists the same record set again with every keyword (sci_fetch.list_group, the row's `ds`), so the files carry them."""
    from . import jsoc

    require_approved(jsoc.jsoc_info_url({"op": "rs_list", "ds": recordset}))
    series = recordset.split("[", 1)[0].strip()
    struct = jsoc.series_struct(series)
    known = [segment["name"] for segment in struct.get("segments", [])]
    segments = segments or known
    unknown = [segment for segment in segments if segment not in known]
    if unknown:
        raise ValueError(f"{series} has no segment {', '.join(unknown)}; it has {', '.join(known)}")
    keywords = {item["name"] for item in struct.get("keywords", [])}
    wave = "WAVELNTH" in keywords and series.lower().startswith("aia.")
    keys = ",".join([name for name in ("T_REC", "T_OBS", "DATE-OBS") if name in keywords] + (["WAVELNTH"] if wave else [])
                    + ["*recnum*"])
    rows = sci_archive._rows(recordset, keys)
    if len(rows) > MAX_RECORDS:
        raise ValueError(f"{recordset} holds {len(rows)} records, more than {MAX_RECORDS}: split it (by day or month) into "
                         "several record sets of one request")
    items, skipped = [], 0
    for row in rows:
        observed = _observed(row)
        if observed is None or not row.get("T_REC"):
            skipped += 1
            continue
        wavelength = int(float(row["WAVELNTH"])) if wave and row.get("WAVELNTH") else None
        for segment in segments:
            try:
                item = sci_archive._jsoc_item(series, series, row["*recnum*"], segment, row["T_REC"], observed, scope,
                                              wavelength=wavelength)
            except ValueError:
                skipped += 1
                break
            item["target"] = on_demand.on_f(PurePosixPath(item["target"]))
            item["source"]["ds"] = recordset
            items.append(item)
    note = f"{len(rows)} records, {len(items)} segment files" + (f", {skipped} records without a T_REC date left out" if skipped else "")
    return items, note


def file_target(url: str) -> PurePosixPath:
    """archive/<host>/<the provider's own path>: a provider file no layout of rawarchive names, under its own name."""
    parts = urlsplit(url)
    path = [unquote(part) for part in parts.path.split("/") if part]
    if not parts.hostname or not path or not all(SAFE_PART.match(part) and part not in {".", ".."} for part in path):
        raise ValueError(f"not a plain provider file address: {url}")
    return PurePosixPath("archive", parts.hostname.lower(), *path)


def file_items(urls: list[str], scope: str) -> tuple[list[dict], str]:
    from .raw_catalog import name_time

    for url in urls:
        require_approved(url)
    items = []
    for url in dict.fromkeys(urls):
        target = file_target(url)
        items.append({"key": f"files:{urlsplit(url).hostname}", "name": target.name, "observed": name_time(target.name) or 0.0,
                      "bytes": None, "exact": 0, "target": on_demand.on_f(target), "source": {"kind": "http", "url": url},
                      "scope": scope})
    return items, f"{len(items)} files"


def _keyed(name: str, items: list[dict], keep=lambda item: True) -> list[dict]:
    out = []
    for item in items:
        if keep(item):
            item = dict(item, key=name)
            if not item["target"].startswith(on_demand.F_RAW + "/"):
                item["target"] = on_demand.on_f(PurePosixPath(item["target"]))
            out.append(item)
    return out


def _gong(kind):
    return lambda name, first, stop, scope: (_keyed(name, sci_archive.list_gong(first, stop, scope)[0],
                                                    lambda item: item["key"] == f"gong-{kind}"), f"GONG mr{kind}")


def _adapt(folder):
    return lambda name, first, stop, scope: (_keyed(name, sci_archive.list_adapt(folder, first, stop, scope)[0]), f"ADAPT {folder}")


def _jsoc_maps(lister, key):
    return lambda name, first, stop, scope: (_keyed(name, lister(first, stop, scope)[0], lambda item: item["key"] == key), key)


def _phi(product):
    def lister(name, first, stop, scope):
        return on_demand.list_phi(product, first, stop, scope, on_demand._catalogue_releases())
    return lister


def _aia_noon(name, first, stop, scope):
    wave = int(re.fullmatch(r"AIA(\d+)-noon", name)[1])
    first = first.replace(hour=0, minute=0, second=0, microsecond=0)
    return on_demand.list_aia_noon(wave, first, stop, scope)


# name -> (how a period is split into listings, lister(name, first, stop, scope), what it lists)
PRODUCTS = {
    "PHI-FDT-V03-observables": ("whole", on_demand.list_phi_fdt_v03, "SOAR PHI-FDT L2 R4/R5 V03, excluding Stokes"),
    "GONG-zqs": ("month", _gong("zqs"), "NSO GONG hourly mrzqs maps"),
    "GONG-nqs": ("month", _gong("nqs"), "NSO GONG rotation mrnqs maps (the folder of the first month)"),
    **{f"ADAPT-{key[len('adapt-'):]}": ("year" if yearly else "whole", _adapt(key), f"NSO ADAPT {folder}/, Carrington frame")
       for key, (folder, yearly) in sci_archive.ADAPT_FOLDERS.items()},
    "ADAPT-gong-noon": ("year", lambda name, f, s, scope: on_demand.list_adapt_gong_noon(f, s, scope),
                        "NSO ADAPT GONG maps made at 12:00 UTC, one a day"),
    **{f"PHI-{product}": ("month", _phi(product), f"SOAR PHI-FDT L2 {product}: latest version, and versions held in a release folder")
       for product in on_demand.PHI_PRODUCTS},
    "PHI-LL02-icnt-soar": ("month", lambda name, f, s, scope: on_demand.list_ll02_icnt(f, s, scope), "SOAR PHI-FDT LL02 icnt"),
    "MDI": ("month", lambda name, f, s, scope: on_demand.list_mdi(f, s, scope), "JSOC mdi.fd_M_96m_lev182, every record"),
    "HMI-daily": ("month", _jsoc_maps(sci_archive.list_daily, "daily"), "JSOC hmi.mrdailysynframe_720s"),
    "HMI-daily-polfil": ("month", _jsoc_maps(sci_archive.list_daily, "polfil"), "JSOC hmi.mrdailysynframe_polfil_720s"),
    "HMI-synoptic": ("whole", _jsoc_maps(sci_archive.list_synoptic, "synoptic"), "JSOC hmi.Synoptic_Mr_720s, rotations overlapping"),
    "HMI-synoptic-polfil": ("whole", _jsoc_maps(sci_archive.list_synoptic, "synoptic-polfil"),
                            "JSOC hmi.synoptic_mr_polfil_720s, rotations overlapping"),
    "STEREO-EUVI": ("month", lambda name, f, s, scope: (_keyed(name, sci_archive.list_euvi(f, s, scope)[0]), "EUVI"),
                    "STEREO-A EUVI 304/195/171 science images without missing blocks, every one"),
}
AIA_NOON = re.compile(r"AIA\d+-noon")  # AIA<wavelength>-noon: aia.lev1_euv_12s nearest 12:00 UTC each day (on_demand.noon_choice)


def product_kind(name: str):
    if name in PRODUCTS:
        return PRODUCTS[name]
    if AIA_NOON.fullmatch(name):
        return ("month", _aia_noon, "aia.lev1_euv_12s image nearest 12:00 UTC each day, QUALITY 0, within 30 s")
    raise ValueError(f"no product {name}; `collect products` lists them, and `collect jsoc` or `collect files` takes any other")


def periods(split: str, start: datetime, stop: datetime) -> list[tuple[datetime, datetime]]:
    if split == "month":
        return sci_archive.months(start, stop)
    if split == "year":
        return [(max(start, datetime(year, 1, 1, tzinfo=UTC)), min(stop, datetime(year + 1, 1, 1, tzinfo=UTC)))
                for year in range(start.year, (stop - timedelta(microseconds=1)).year + 1)]
    return [(start, stop)]


def request_listers(args, scope: str) -> list[tuple[str, object]]:
    """(scope, lister) of every listing of the request."""
    if args.what == "jsoc":
        return [(f"{scope}:{index}", lambda r=recordset, s=f"{scope}:{index}": jsoc_items(r, args.segment, s))
                for index, recordset in enumerate(args.recordset)]
    if args.what == "files":
        return [(scope, lambda: file_items(args.url, scope))]
    if args.what == "images":
        items = [dict(item, scope=scope) for item in args.selected_items]
        return [(scope, lambda: (items, f"{len(items)} selected files"))]
    split, lister, _ = product_kind(args.name)
    return [(f"{scope}:{first:%Y-%m-%d}", lambda f=first, l=last, s=f"{scope}:{first:%Y-%m-%d}": lister(args.name, f, l, s))
            for first, last in periods(split, args.start, args.stop)]


def request_scope(by: str, args) -> str:
    spec = {"jsoc": [args.what, sorted(getattr(args, "recordset", []) or []), sorted(getattr(args, "segment", None) or [])],
            "files": [args.what, sorted(getattr(args, "url", []) or [])],
            "product": [args.what, getattr(args, "name", None), str(getattr(args, "start", "")), str(getattr(args, "stop", ""))]}
    if args.what == "images":
        spec["images"] = ["images", args.instrument, sorted(item["target"] for item in args.selected_items)]
    if args.what == "aia-pointing":
        spec[args.what] = [args.what, sorted({str(day) for day in args.days})]
    digest = hashlib.sha256(json.dumps(spec[args.what]).encode()).hexdigest()[:12]
    return f"collect:{by}:{digest}"


# ---------------------------------------------------------------------------------------------------------------- the run


TURN_S = 600.0  # a long collection lets a waiting one go first after holding the lock this long


@contextmanager
def one_at_a_time(name: str, by: str, progress=print, poll: float = 30.0):
    """A machine-wide lock with its holder written beside it; a second caller waits and says whom it waits for.

    Callers stand in line: the first of them holds `<name>.next.lock` until it has the lock itself. Yields `let_others`, which a
    long holder calls between files (from any thread): once it has held the lock for TURN_S and someone stands in line, that
    caller goes first and the holder stands in line again."""
    import msvcrt

    LOCKS.mkdir(parents=True, exist_ok=True)
    holder = LOCKS / f"{name}.holder.json"
    threads = threading.Lock()

    def locking(stream, mode) -> bool:
        stream.seek(0)
        try:
            msvcrt.locking(stream.fileno(), mode, 1)
        except OSError:
            return False
        return True

    with open(LOCKS / f"{name}.lock", "a+b") as lock, open(LOCKS / f"{name}.next.lock", "a+b") as line:
        for stream in (lock, line):
            if os.fstat(stream.fileno()).st_size == 0:
                stream.write(b"0")
                stream.flush()

        def take(said=False) -> float:
            for stream in (line, lock):
                while not locking(stream, msvcrt.LK_NBLCK):
                    if not said:
                        try:
                            who = holder.read_text(encoding="utf-8")
                        except OSError:
                            who = "unknown"
                        progress(f"waiting: {name} is held by {who}")
                        said = True
                    time.sleep(poll)
            locking(line, msvcrt.LK_UNLCK)
            holder.write_text(json.dumps({"by": by, "pid": os.getpid(), "since": datetime.now(UTC).isoformat(timespec="seconds"),
                                          "command": " ".join(sys.argv), "file_locks": True}), encoding="utf-8")
            return time.monotonic()

        since = take()

        def let_others(update=lambda phase: None) -> None:
            nonlocal since
            with threads:
                if time.monotonic() - since < TURN_S:
                    return
                if locking(line, msvcrt.LK_NBLCK):  # nobody stands in line
                    locking(line, msvcrt.LK_UNLCK)
                    return
                progress(f"{name}: another request goes first")
                update("waiting")
                locking(lock, msvcrt.LK_UNLCK)
                since = take(said=True)
                update("fetching")

        try:
            yield let_others
        finally:
            locking(lock, msvcrt.LK_UNLCK)


def store(path: Path, scope: str, items: list[dict], note: str) -> None:
    stamp = time.time()
    with closing(sci_archive.connect(path)) as db, db:
        for item in items:
            # Preserve legacy keys, but never attach a different provider path
            # to a previously held file (e.g. WSA6 R5.0 and R21.5 have identical names).
            key = item["key"]
            if key.startswith("files:"):
                existing = db.execute("SELECT target FROM items WHERE key=? AND name=?",
                                      (key, item["name"])).fetchone()
                if existing is not None and on_demand.on_drive(existing[0], "E") != on_demand.on_drive(item["target"], "E"):
                    key += ":" + on_demand.on_drive(item["target"], "E")
            db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated) VALUES (?,?,?,?,?,?,?,?,?) "
                       "ON CONFLICT(key,name) DO UPDATE SET observed=excluded.observed, bytes=COALESCE(excluded.bytes, items.bytes), "
                       "exact=MAX(excluded.exact, items.exact), source=excluded.source, scope=excluded.scope, "
                       "target=CASE WHEN items.held THEN items.target ELSE excluded.target END",
                       (key, item["name"], item["observed"], item["bytes"], item["exact"], item["target"],
                        json.dumps(item["source"]), scope, stamp))
        db.execute("INSERT OR REPLACE INTO scopes VALUES (?,?,?,?,NULL)", (scope, stamp, len(items), note))


def mark_present(path: Path, root: Path, scopes: list[str]) -> int:
    """Rows of these scopes whose target file is already in place on E: or F: (a provider file under archive/, which the
    catalogue keeps as kind `series` and on_demand.mark_held does not match by name)."""
    changed = 0
    with closing(sci_archive.connect(path)) as db, db:
        marks = ",".join("?" * len(scopes))
        for key, name, target in db.execute(f"SELECT key, name, target FROM items WHERE held=0 AND scope IN ({marks})",
                                            scopes).fetchall():
            for drive in on_demand.DRIVES:
                place = on_demand.on_drive(target, drive)
                if (root / place).is_file():
                    db.execute("UPDATE items SET held=1, bytes=?, exact=1, state='held', target=? WHERE key=? AND name=?",
                               ((root / place).stat().st_size, place, key, name))
                    changed += 1
                    break
    return changed


def tally(path: Path, scopes: list[str], *, timeout=60) -> dict:
    marks = ",".join("?" * len(scopes))
    with read_snapshot(path, timeout=timeout) as db:
        rows = db.execute(f"SELECT held, state, count(*), sum(CASE WHEN exact THEN bytes ELSE 0 END), sum(NOT exact) FROM items "
                          f"WHERE scope IN ({marks}) GROUP BY held, state", scopes).fetchall()
        errors = db.execute(f"SELECT scope, error FROM scopes WHERE scope IN ({marks}) AND error IS NOT NULL", scopes).fetchall()
    out = {"files": 0, "held": 0, "nofile": 0, "failed": 0, "left": 0, "left_bytes_known": 0, "left_size_unknown": 0}
    for held, state, count, size, unknown in rows:
        out["files"] += count
        if held:
            out["held"] += count
        elif state == "nofile":
            out["nofile"] += count
        else:
            out["left"] += count
            out["left_bytes_known"] += size or 0
            out["left_size_unknown"] += unknown or 0
            out["failed"] += count if state == "failed" else 0
    if errors:
        out["listing_errors"] = dict(errors)
    return out


def _soar_start_gate(interval=1.8):
    """Share ~2,000 starts/hour across the three workers, leaving bulk headroom for SOAR listings."""
    lock = threading.Lock()
    next_start = 0.0

    def wait():
        nonlocal next_start
        with lock:
            delay = next_start - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            next_start = time.monotonic() + interval
    return wait


def _phi_trials(path, scopes, baseline, options, update, progress):
    """Time two bounded batches of real pending files, retaining every successful download."""
    from . import sci_fetch

    best = 3
    trials = []
    speed = baseline
    previous = tally(path, scopes)["left_bytes_known"]
    for workers in (6, 12):
        update("fetching", phi_workers=workers, phi_trials=trials)
        # Match the regular HTTP queue: sample the 2024+ block before the older observations.
        start = time.monotonic()
        result = sci_fetch.run(path, "all", scopes=tuple(scopes), limit=24, workers={"soar": workers},
                               span=(datetime(2024, 1, 1, tzinfo=UTC).timestamp(),
                                     datetime(2026, 8, 16, tzinfo=UTC).timestamp()),
                               progress=progress, **options)
        elapsed = time.monotonic() - start
        current = tally(path, scopes)
        size = previous - current["left_bytes_known"]
        rate = size / elapsed / 1000
        trials.append(dict(workers=workers, seconds=round(elapsed, 2), kBps=round(rate, 2), **result))
        progress(str(trials[-1]))
        if result.get("downloaded") != 24 or result.get("failed") or rate < speed * 1.10:
            break
        best, speed, previous = workers, rate, current["left_bytes_known"]
    update("fetching", phi_workers=best, phi_trials=trials)
    return best


def _legacy_pending(path, name):
    """A bulk collector started before file locking cannot take our transfer lock."""
    from .nrt_dashboard import alive

    holder = LOCKS / "collect.holder.json"
    if not holder.exists() or not path.exists():
        return False
    info = json.loads(holder.read_text(encoding="utf8"))
    if info.get("file_locks") or not alive(info["pid"], datetime.fromisoformat(info["since"]).timestamp()):
        return False
    with read_snapshot(path) as db:
        return bool(db.execute("SELECT 1 FROM items WHERE name=? AND scope GLOB ? AND held=0 "
                               "AND state IN ('listed','failed') LIMIT 1", (name, f"collect:{info['by']}:*")).fetchone())


def held_file_targets(root, items):
    """Resolve provider paths exactly, on either drive, including distinct products with the same basename."""
    from . import lookup

    held = set()
    with closing(lookup._connect()) as db:
        for item in items:
            target = item["target"]
            for place in (on_demand.on_drive(target, drive) for drive in on_demand.DRIVES):
                if db.execute("SELECT 1 FROM files WHERE path=? AND status='current'", (place,)).fetchone():
                    if (root / place).is_file():
                        held.add(target)
    return held


def _interactive(args, progress):
    """Fetch one approved provider file or revalidated search result under its file lock."""
    from . import lookup, raw_catalog, sci_fetch
    from .sci_transfer import ByteLimit
    from .transfer_progress import phase

    if args.what not in ("images", "files") or len(args.selected_items) != 1 or args.plan:
        raise ValueError("Interactive collection needs one selected file")
    item = args.selected_items[0]
    root = sci_archive.archive()
    path = on_demand.database(root)
    name = item["name"]
    relative = PurePosixPath(item["target"])
    if relative.parts[:1] != (on_demand.F_RAW,) or ".." in relative.parts or relative.name != name:
        raise ValueError("Invalid interactive target")
    if "url" in item["source"]:
        require_approved(item["source"]["url"])
    scope = request_scope(args.by, args)
    result = {"files": 1, "held": 0, "nofile": 0, "failed": 0, "left": 1}
    with collect_runs.track(LOCKS, path, args, scope, 1) as update:
        phase("Checking for an existing transfer")
        while _legacy_pending(path, name):
            time.sleep(1)
        with transfer_lock(name):
            update("checking")
            # Provider paths can share a basename. transfer() also recovers a file
            # written but not yet registered by an interrupted collection.
            if args.what == "files":
                held = item["target"] in held_file_targets(root, [item])
            else:
                held = name in lookup.held_names([name], root=root)
            if not held:
                on_demand.ensure_f_raw(root)
                update("fetching", counts=collect_runs.counts(result))
                row = (item["key"], name, item["observed"], item["target"], json.dumps(item["source"]),
                       0, item["bytes"], item["exact"])
                started = time.monotonic()
                phase("Downloading")
                target = sci_fetch.transfer(row, root)
                if target is None:
                    raise ValueError("Provider has no file for this record")
                phase("Registering file")
                if raw_catalog.register([target], root) != 1:
                    raise ValueError("Selected file could not be catalogued")
                delay = ByteLimit(args.rate_mb).delay(target.stat().st_size, started, time.monotonic())
                time.sleep(delay)
            result.update(held=1, left=0)
            update("done", final=True, counts=collect_runs.counts(result))
    return {"request": scope, "done": result}


@contextmanager
def transfer_lock(name):
    """One OS byte-range lock per filename, shared across workers and processes."""
    import msvcrt

    LOCKS.mkdir(parents=True, exist_ok=True)
    # Windows allows locking beyond EOF. Never extend the file or leave per-record files.
    offset = int.from_bytes(hashlib.sha256(name.casefold().encode()).digest()[:6], "little")
    with (LOCKS / "transfers.lock").open("a+b", buffering=0) as stream:
        stream.seek(offset)
        while True:
            try:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                break
            except PermissionError:
                time.sleep(0.2)
        try:
            yield
        finally:
            stream.seek(offset)
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)


def soho_ephemeris(year):
    """Resolve the orbit for a selected SOHO exposure lacking DSUN_OBS."""
    from dataclasses import replace
    from datetime import date

    from . import lookup, raw_catalog, series
    from .transfer_progress import phase

    if not 1996 <= year < datetime.now(UTC).year:
        return
    name = f"horizons_soho_{year}.txt"
    with transfer_lock(name):
        if lookup.ephemeris("soho", year):
            return
        phase("Retrieving SOHO ephemeris")
        item = next(
            i
            for i in series.horizons(date(year, 1, 1), date(year + 1, 1, 1))
            if i.target.endswith("/" + name)
        )
        require_approved(item.url)
        root = sci_archive.archive()
        on_demand.ensure_f_raw(root)
        item = replace(item, target=on_demand.on_f(PurePosixPath(item.target)))
        result = series.collect(iter([item]), root=root, progress=lambda _: None)
        if result["failed"] or raw_catalog.register([root / item.target], root) != 1:
            raise ValueError("SOHO orbit unavailable")


def ips_month(args):
    """One completed month of NASA DONKI interplanetary shocks, with a stable archive name."""
    from . import series

    first = datetime.strptime(args.month, "%Y-%m").date()
    following = date(first.year + (first.month == 12), first.month % 12 + 1, 1)
    if first.year < 2010 or following > datetime.now(UTC).date():
        raise ValueError("Use a completed month since 2010")
    url = (f"https://api.nasa.gov/DONKI/IPS?startDate={first:%Y-%m-%d}"
           f"&endDate={following - timedelta(days=1):%Y-%m-%d}&api_key={series.DONKI_KEY}")
    require_approved(url)
    name = f"donki_ips_{first:%Y%m}.json"
    rel = f"f-raw/series/nasa/donki-ips/{first:%Y}/{name}"
    root = sci_archive.archive()

    def check(raw):
        rows = json.loads(raw)
        if not isinstance(rows, list) or any(
            not isinstance(r, dict) or not r.get("activityID") or not r.get("eventTime") for r in rows
        ):
            raise ValueError("Unexpected DONKI IPS response")
        return raw

    return single_series(args, root, url, rel, f"ips-{first:%Y%m}", check)


def scoreboard_year(args):
    """NASA CCMC Earth Scoreboard. Keep incomplete years dated and data without reported arrivals."""
    start = date(args.year, 1, 1)
    end = min(date(args.year, 12, 31), datetime.now(UTC).date() - timedelta(days=1))
    if start.year < 2013 or start > end:
        raise ValueError("Use a year with a completed UTC day since 2013")
    if args.through:
        if not start <= args.through <= end:
            raise ValueError("End date must be a completed UTC day in the selected year")
        end = args.through
    url = ("https://ccmc.gsfc.nasa.gov/CMESB-Earth/WS/get/predictions"
           f"?CMEtimeStart={start}&CMEtimeEnd={end}"
           "&skipNoArrivalObservedCMEs=false&closeOutCMEsOnly=false")
    require_approved(url)
    name = f"earth_cme_scoreboard_{end:%Y%m%d}.json"
    rel = f"f-raw/series/ccmc/cme-scoreboard/{name}"

    def check(raw):
        rows = json.loads(raw)
        if not isinstance(rows, list) or not rows or not all(
            isinstance(row, dict) and row.get("cmeID") and "arrivalTime" in row
            and "noArrivalObserved" in row and isinstance(row.get("predictions"), list)
            and start.isoformat() <= str(row.get("observedTime"))[:10] <= end.isoformat() for row in rows
        ):
            raise ValueError("Unexpected Earth CME Scoreboard response")
        return raw

    return single_series(args, sci_archive.archive(), url, rel, f"scoreboard-{end:%Y%m%d}", check)


def single_series(args, root, url, rel, label, check):
    from . import raw_catalog, series

    item = series.Item(url, rel, extract=check)
    scope = f"collect:{args.by}:{label}"
    name = PurePosixPath(rel).name
    if args.plan:
        return {"request": scope, "plan": {"files": 1, "left": int(not (root / rel).is_file())}}
    args.url = [url]
    with collect_runs.track(LOCKS, on_demand.database(root), args, scope, 1) as update, transfer_lock(name):
        on_demand.ensure_f_raw(root)
        update("fetching")
        # series.collect may include the query string in error progress.
        result = series.collect(iter([item]), root=root, progress=lambda _: None)
        if result["failed"] or not (root / rel).is_file():
            raise ValueError(f"Could not collect {name}")
        check((root / rel).read_bytes())
        if raw_catalog.register([root / rel], root) != 1:
            raise ValueError(f"Could not collect {name}")
        counts = {"files": 1, "held": 1, "nofile": 0, "failed": 0, "left": 0}
        update("done", final=True, counts=collect_runs.counts(counts))
    return {"request": scope, "done": counts}


def collect(args, progress=print) -> dict:
    if args.what == "files" and getattr(args, "repair_truncated", False):
        from . import adapt_v3
        from . import spdf_cdf

        if any(url.startswith(adapt_v3.ROOTS) for url in args.url):
            return adapt_v3.repair(args, progress)
        return spdf_cdf.repair(args, progress)
    if args.what == "donki-ips":
        return ips_month(args)
    if args.what == "cme-scoreboard":
        return scoreboard_year(args)
    if getattr(args, "interactive", False):
        return _interactive(args, progress)
    root = sci_archive.archive()
    path = on_demand.database(root)
    scope = request_scope(args.by, args)
    drive = getattr(args, "drive", "E")
    if drive != "E" and not (root / on_demand.DRIVES[drive]).is_dir():
        raise ValueError(f"{root / on_demand.DRIVES[drive]} is missing; nothing was downloaded")
    if args.what == "aia-pointing":
        from . import aia_pointing

        # Pointing has no FITS segment. A plan needs only a local day check.
        with collect_runs.track(LOCKS, path, args, scope, len(set(args.days))) as update:
            if args.plan:
                return aia_pointing.run(root, args.days, True, update, progress)
            with one_at_a_time("collect", args.by, progress):
                return aia_pointing.run(root, args.days, False, update, progress)
    listers = request_listers(args, scope)
    with (collect_runs.track(LOCKS, path, args, scope, len(listers)) as update,
          one_at_a_time("collect", args.by, progress) as let_others):
        scopes = []
        for name, lister in listers:
            update("listing", listed=len(scopes))
            try:
                items, note = lister()
            except NotApproved:
                raise
            except Exception as exc:  # noqa: BLE001  one failed listing is kept with its error; the others go on
                with closing(sci_archive.connect(path)) as db, db:
                    db.execute("INSERT OR REPLACE INTO scopes VALUES (?,?,?,?,?)", (name, None, None, None, f"{type(exc).__name__}: {exc}"))
                progress(f"{name} failed: {type(exc).__name__}: {exc}"[:400])
                scopes.append(name)
                continue
            if drive != "E":
                items = [dict(item, target=on_demand.on_drive(item["target"], drive)) for item in items]
            store(path, name, items, f"by {args.by}: {note}")
            progress(f"{name}: {note}")
            scopes.append(name)
        update("checking")
        on_demand.mark_held(path)
        mark_present(path, root, scopes)
        result = {"request": scope, "plan": tally(path, scopes)}
        if args.plan:
            return result
        from . import sci_fetch

        on_demand.ensure_f_raw(root)
        update("fetching", scopes=scopes, counts=collect_runs.counts(result["plan"]))
        soar_start = _soar_start_gate() if getattr(args, "name", None) == "PHI-FDT-V03-observables" else None

        def gate():  # before every download
            let_others(update)
            if soar_start:
                soar_start()

        pacing = {"gate": gate}
        if soar_start and getattr(args, "phi_trial_kbps", None) and not result["plan"].get("listing_errors"):
            options = dict(pacing, root=root, rate_mb=args.rate_mb)
            selected = _phi_trials(path, scopes, args.phi_trial_kbps, options, update, progress)
            pacing["workers"] = {"soar": selected}
        result["fetch"] = sci_fetch.run_until_complete(path, "all", scopes=tuple(scopes), rate_mb=args.rate_mb, root=root,
                                                       progress=progress, rest_s=args.rest, idle_passes=args.idle_passes, **pacing)
        result["done"] = tally(path, scopes)
        counts = collect_runs.counts(result["done"])
        update("incomplete" if counts["left"] or counts["errors"] else "done", final=True, counts=counts)
    return result


def _moment(text: str) -> datetime:
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m heliodata.collect", description=__doc__.split("\n", 1)[0],
                                     formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__.split("\n\n", 1)[1])
    parser.add_argument("--by", help="the project asking (kept with the request)")
    parser.add_argument("--plan", action="store_true", help="list and count only; download nothing")
    parser.add_argument("--drive", choices=on_demand.DRIVES, default="E",
                        help="SSD for the new files: E: (default), or F: for a jsoc, files or product request too large for E:")
    parser.add_argument("--rate-mb", type=float, default=5.0, help="MB/s for the whole download (default 5)")
    parser.add_argument("--rest", type=float, default=600.0, help="seconds between passes that fetched nothing")
    parser.add_argument("--idle-passes", type=int, default=3, help="passes that fetched nothing before giving up")
    sub = parser.add_subparsers(dest="what", required=True)
    jsoc = sub.add_parser("jsoc", help="records of DRMS record sets")
    jsoc.add_argument("recordset", nargs="+", help=f'e.g. "hmi.M_720s[2011.10.01_TAI/1d@12h]"; at most {MAX_RECORDS} records each')
    jsoc.add_argument("--segment", nargs="+", help="segments to fetch (default: every segment of the series)")
    pointing = sub.add_parser("aia-pointing", help="JSOC AIA master pointing for selected UTC days")
    pointing.add_argument("days", nargs="+", type=date.fromisoformat, metavar="YYYY-MM-DD")
    files = sub.add_parser("files", help="provider files by address")
    files.add_argument("url", nargs="+")
    files.add_argument("--repair-truncated", action="store_true", help="validate and extend truncated Wind SWE CDF3 files, one STEREO-A MAG L1 v07 CDF3 or one individually refresh-approved ADAPT v3 HMI FITS")
    files.add_argument("--single", action="store_true", help="one approved provider URL using the per-file transfer lock")
    ips = sub.add_parser("donki-ips", help="one completed month of NASA DONKI shocks")
    ips.add_argument("month", metavar="YYYY-MM")
    sb = sub.add_parser("cme-scoreboard", help="one year of CCMC Earth CME Scoreboard submissions and outcomes")
    sb.add_argument("year", type=int, metavar="YYYY")
    sb.add_argument("--through", type=date.fromisoformat, metavar="YYYY-MM-DD")
    product = sub.add_parser("product", help="a named product over a period")
    product.add_argument("name")
    product.add_argument("--phi-trial-kbps", type=float,
                         help="PHI-FDT-V03-observables only: test 6/12 workers against measured 3-worker kB/s")
    product.add_argument("--start", type=_moment, required=True, help="UTC, e.g. 2019-08-18")
    product.add_argument("--stop", type=_moment, required=True, help="UTC, exclusive")
    images = sub.add_parser("images", help="list exposures, then fetch only --select file names",
                            description="See docs/IMAGES.md. First use --plan, then --select names from that list.")
    images.add_argument("instrument", choices=("aia", "euvi", "cor2", "c2"))
    images.add_argument("--start", type=_moment, required=True)
    images.add_argument("--stop", type=_moment, required=True)
    images.add_argument("--quantity", required=True)
    images.add_argument("--select", nargs="+", help="file names from --plan, including any needed calibration files")
    sub.add_parser("products", help="the named products")
    sub.add_parser("status", help="rows per product in the collection listing")
    args = parser.parse_args(argv)
    sys.stdout.reconfigure(line_buffering=True)  # progress reaches a redirected log as it happens
    if args.what == "products":
        for name, (split, _, what) in PRODUCTS.items():
            print(f"{name:22} {what} (listed per {split})")
        print(f"{'AIA<wave>-noon':22} {product_kind('AIA211-noon')[2]} (listed per month)")
        return 0
    if args.what == "status":
        print(json.dumps(on_demand.status(on_demand.database(sci_archive.archive())), indent=1))
        return 0
    if not args.by or not re.fullmatch(r"[A-Za-z0-9_.-]+", args.by):
        parser.error("--by PROJECT is required (letters, digits, '.', '_', '-')")
    if args.drive != "E" and (args.what not in ("jsoc", "files", "product") or getattr(args, "single", False)
                              or getattr(args, "repair_truncated", False)):
        parser.error("--drive F takes a jsoc, files or product request, without --single or --repair-truncated")
    if args.what == "product":
        product_kind(args.name)
        if args.phi_trial_kbps is not None and (args.name != "PHI-FDT-V03-observables" or not args.phi_trial_kbps > 0):
            parser.error("--phi-trial-kbps requires PHI-FDT-V03-observables and a positive baseline")
        if args.stop <= args.start:
            parser.error("--stop must be after --start")
    try:
        if args.what == "files" and args.single:
            if args.repair_truncated:
                parser.error("--repair-truncated uses its own file lock, omit --single")
            if not 0 < args.rate_mb <= 5:
                parser.error("--single needs 0 < --rate-mb <= 5")
            args.selected_items, _ = file_items(args.url, request_scope(args.by, args))
            if args.plan:
                targets = {i["target"] for i in args.selected_items}
                held = held_file_targets(sci_archive.archive(), args.selected_items)
                print(json.dumps({"request": request_scope(args.by, args),
                                  "plan": {"files": len(targets), "held": len(held), "left": len(targets - held)}}))
                return 0
            if len(args.url) != 1:
                parser.error("--single transfer needs one URL")
            args.interactive = True
        if args.what == "images":
            from . import image_sets, lookup

            if not args.plan and not args.select:
                parser.error("images needs --plan or an explicit --select list")
            plan, items = image_sets.listing(args.instrument, args.start, args.stop, args.quantity)
            if args.plan:
                print(json.dumps(plan))
                return 0
            selected = set(args.select)
            if not selected <= items.keys():
                parser.error("Files outside the current provider listing. Run --plan again.")
            args.selected_items = [items[name] for name in sorted(selected.difference(plan["held"]))]
            result = collect(args) if args.selected_items else {}
            result["held"] = sorted(lookup.held_names(selected))
            print(json.dumps(result))
            return 0
        result = collect(args)
    except (NotApproved, approvals.NotApproved) as exc:
        print(exc, file=sys.stderr)
        return 2
    print(json.dumps(result, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
