"""Download the SCI listing of heliodata.sci_archive into its canonical raw-archive targets (D:/raw), resumably.

Rows not yet held are fetched oldest first. EUVI rows follow the hourly choice; EUI rows follow the summary's rule: all of them, or
only those within ±1 day of a PHI L2 observation when the whole listing does not fit the archive volume. JSOC records are listed in groups (one rs_list with every
keyword and the segment for all wanted records of one series, day and wavelength), so a file costs one JSOC request besides its
download; the file is written with the same keyword normalization as heliodata.sci_transfer. SOAR and HTTP files are streamed and
checked as FITS. Transfers average at most `rate_mb` MB/s (sci_transfer.ByteLimit), so the NRT collectors keep their bandwidth, and
JSOC requests go through heliodata.jsoc and its guard (bulk work stops at its share of the machine-wide limit).
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
from collections import defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from .sci_archive import (  # noqa: F401  (SIDC_L2 for callers)
    SIDC_L2,
    START,
    archive,
    connect,
    is_eui,
    kept,
    phi_flags,
    sidc_url,
)

PRIMARY = {"hmi.M_720s": "T_REC, CAMERA", "aia.lev1_euv_12s": "T_REC, WAVELNTH", "hmi.mrdailysynframe_720s": "T_REC",
           "hmi.mrdailysynframe_polfil_720s": "T_REC", "hmi.mrdailysynframe_polfil_720s_nrt": "T_REC",
           "hmi.Synoptic_Mr_720s": "CAR_ROT", "hmi.synoptic_mr_polfil_720s": "CAR_ROT",
           "mdi.fd_M_96m_lev182": "T_REC"}  # MDI: heliodata.on_demand


def primary_keys(series: str) -> str:
    """PRIMARYK of a series' files: PRIMARY, else JSOC's prime keys joined as the old SOLRES export wrote them."""
    from . import jsoc

    return PRIMARY.get(series) or ", ".join(jsoc.series_struct(series).get("primekeys", []))


# A failed row is fetched again on every pass, however often it failed: only a source that keeps no such file (no_data) ends
# its row, as `nofile`. Timeouts, dropped connections and short transfers are the network's, not the file's (2026-11-13: a
# standby and an unstable link failed some hundred rows in an hour, and four tries would have dropped them from the plan).
# Each source has its own workers, so a slow server or the JSOC request guard holds back only its own files: JSOC (HMI, AIA and
# the HMI maps), SOAR (PHI, EUI), the STEREO Science Center (EUVI) and the other HTTP hosts (GONG, ADAPT).
# EUI L2 comes from the SIDC (the EUI team's own archive, EUI Data Release 7.0 and the data appended to it), with SOAR, which
# serves the same files under the same names, only when SIDC has no such file: on 2026-11-13 SOAR reset every connection from
# anywhere while SIDC answered, an FSI file at 0.86 MB/s on one connection outside the VPN against 0.03-0.25 MB/s from SOAR.
LANES = {"jsoc": 6, "soar": 3, "sidc": 4, "stereo": 6, "http": 3}

JSOC_AHEAD = 50  # JSOC records listed but not yet settled, per JSOC worker
GUARD_PAUSE_S = 300  # how long the JSOC lane waits when the machine-wide JSOC limit (request_guard) refuses a request
# A lane whose last LANE_STREAK files all failed rests LANE_PAUSE_S before its workers start another: a server that drops every
# connection (SOAR, 2026-11-13: 305 EUI files failed "Remote end closed connection" in a minute) is not asked thousands of
# times in a row, and its rows wait for the next pass instead of failing in a burst.
LANE_STREAK = 10
LANE_PAUSE_S = 600


def forgive_guard_refusals(db) -> int:
    """Rows that failed only because the machine-wide JSOC limit refused their request go back to `listed` with that try taken
    back: the limit is a wait, not a fault of the file (an earlier run marked whole groups failed while it lasted)."""
    with db:
        return db.execute("UPDATE items SET state='listed', error=NULL, tries=MAX(tries-1, 0) WHERE held=0 AND state='failed' "
                          "AND (error LIKE '%JsocLimitExceeded%' OR error LIKE '%JSOC requests in the last hour%')").rowcount


def restore_misread_nofile(db) -> int:
    """Rows marked `nofile` without a no-data reason (no_data: HTTP 404/410, a JSOC record absent from its listing, JSOC keeping
    no file) go back to `listed`: on 2026-11-13 a SOAR connection reset raised while falling back from a SIDC 404 was read as
    the 404 and ended EUI rows."""
    with db:
        return db.execute("UPDATE items SET state='listed', error=NULL WHERE held=0 AND state='nofile' AND COALESCE(error,'') "
                          "NOT LIKE '%404%' AND COALESCE(error,'') NOT LIKE '%410%' AND COALESCE(error,'') NOT LIKE "
                          "'%record not in its group listing%' AND COALESCE(error,'') NOT LIKE '%JSOC keeps no file%'").rowcount


def lane_of(row) -> str:
    """The source lane of a listing row (LANES)."""
    source = json.loads(row[4])
    if source["kind"] == "jsoc":
        return "jsoc"
    if source["kind"] == "sidc" or source["kind"] == "soar" and is_eui(row[0]):
        return "sidc"
    host = urlsplit(source.get("url", "")).hostname or ""
    return "soar" if source["kind"] == "soar" or host.endswith("esac.esa.int") else "stereo" if "stereo" in host else "http"


JSOC_KEYS = {"HMI", "AIA304", "AIA193", "AIA171", "daily", "polfil", "polfil-nrt", "synoptic", "synoptic-polfil", "MDI",
             "HMI-S_720s", "HMI-B_720s", "HMI-phasemaps"}  # the last three: heliodata.on_demand


def key_lane(key: str) -> str:
    """The source lane of a product (LANES), as lane_of gives for its rows."""
    if key in JSOC_KEYS:
        return "jsoc"
    if key.startswith("EUVI"):
        return "stereo"
    return "sidc" if is_eui(key) else "soar" if key.startswith("PHI") else "http"


def finish(left: dict[str, float], rates: dict[str, float], now: float) -> tuple[dict, float | None]:
    """Expected finish of each lane with bytes left at its own rate, and of the whole: the latest lane (None while a lane with bytes
    left has no rate). One average over all lanes would end when the fast lanes do and leave the slow lane's files behind."""
    lanes = {}
    for name, bytes_left in left.items():
        rate = rates.get(name, 0.0)
        lanes[name] = {"left_bytes": bytes_left, "rate_bytes_s": rate,
                       "eta": now if bytes_left <= 0 else now + bytes_left / rate if rate > 0 else None}
    etas = [lane["eta"] for lane in lanes.values()]
    return lanes, (now if not etas else max(etas) if None not in etas else None)


def http_order(row) -> tuple:
    """HTTP rows in download order: the plan from START (2024-01-01) first, then the earlier years added to it (2022-2023 since
    2026-11-14, user request 2026-11-16); oldest first within each."""
    return (row[2] < START.timestamp(), row[2])


def jsoc_order(item) -> tuple:
    """JSOC groups in download order: HMI LOS (hmi.M_720s) first, then the rest; oldest first within each."""
    (series, *_), rows = item
    return (series != "hmi.M_720s", rows[0][2])


def lane_workers(workers=None) -> dict:
    """Workers per lane: LANES, each set to `workers` when it is a number, or updated from a mapping."""
    if workers is None:
        return dict(LANES)
    if isinstance(workers, int):
        return {name: workers for name in LANES}
    return {**LANES, **workers}


def _aia_rec(t_rec: str) -> str:
    """AIA T_REC 2023-12-31T23:59:11Z as DRMS accepts it in a comma list: 2023.12.31_23:59:11_UTC."""
    return t_rec.replace("-", ".").replace("T", "_").replace("Z", "_UTC")


def wanted(db, rule: str, keys: tuple[str, ...] | None = None, limit: int | None = None, stage: int = 1,
           span: tuple[float, float] | None = None, scopes: tuple[str, ...] | None = None) -> list[tuple]:
    """Rows not yet held that the plan keeps (sci_archive.kept: EUVI by the hourly choice, EUI by `rule`), oldest first:
    (key, name, observed, target, source, tries, bytes, exact). `span` (Unix seconds, [start, stop)) keeps one period, `scopes`
    the rows of these listings (heliodata.collect: one request)."""
    flags_of = phi_flags(db)
    clause, values = ("AND observed >= ? AND observed < ? ", tuple(span)) if span else ("", ())
    if scopes:
        clause += f"AND scope IN ({','.join('?' * len(scopes))}) "
        values += tuple(scopes)
    rows = db.execute("SELECT key, name, observed, target, source, tries, hourly, bytes, exact FROM items WHERE held=0 "
                      f"AND state IN ('listed','failed') {clause}ORDER BY observed", values).fetchall()
    out = [row[:6] + row[7:] for row in rows if (keys is None or row[0] in keys)
           and kept(row[0], row[6], flags_of(row[0], row[2]) if is_eui(row[0]) else {}, rule, stage)]
    return out[:limit] if limit else out


def jsoc_groups(rows: list[tuple]) -> dict[tuple, list[tuple]]:
    """(series, segment, wavelength, day or rotation) -> rows, for one listing each."""
    groups = defaultdict(list)
    for row in rows:
        source = json.loads(row[4])
        if source["kind"] != "jsoc":
            continue
        # the AIA wavelength is the number after "AIA" in the product key (AIA193, or AIA211-noon of heliodata.on_demand)
        named = re.match(r"AIA(\d+)", row[0])  # a record set of its own (heliodata.collect) names no wavelength in its key
        wave = source["series"] == "aia.lev1_euv_12s" and named and named[1]
        tag = source["t_rec"][:10] if not source["series"].lower().startswith("hmi.synoptic") else source["t_rec"]
        tag = source.get("ds", tag)
        groups[(source["series"], source["segment"], wave or "", tag)].append(row)
    return groups


def list_group(series: str, segment: str, wave: str, rows: list[tuple]) -> dict[str, dict]:
    """recnum -> listed record (every keyword and the segment) of the group's rows."""
    from . import jsoc

    t_recs = [json.loads(row[4])["t_rec"] for row in rows]
    own = json.loads(rows[0][4]).get("ds")  # a record set of its own, for a series whose first prime key is not T_REC
    if own:
        ds = own
    elif series == "aia.lev1_euv_12s":
        ds = f"{series}[{','.join(_aia_rec(t) for t in t_recs)}][{wave}]"
    elif series.lower().startswith("hmi.synoptic"):
        ds = f"{series}[{','.join(t_recs)}]"
    else:
        ds = f"{series}[{','.join(t_recs)}]"
    payload = jsoc._jsoc_info({"op": "rs_list", "ds": ds, "key": "**ALL**,*recnum*", "seg": segment, "M": "1"})
    if int(payload.get("status", 0)):
        raise RuntimeError(f"JSOC list failed for {ds[:120]}: {payload.get('error', payload)}")
    return {jsoc._keyword_map(record).get("*recnum*"): record for record in jsoc._record_rows_from_payload(payload)}


FITS_NAMES = (".fits", ".fts", ".fit", ".fits.gz", ".fts.gz", ".fz")


def fetch_http(kind: str, url: str, path: Path) -> dict:
    from astropy.io import fits

    from .remote_products import _fetch_soar_fits
    from .sci_transfer import fetch_map_file

    # A file already at its canonical place (moved from the former Science owner, or fetched by an earlier run) is never fetched again:
    # the HTTP map download below would replace it, and `held` in the database lags until `sci-archive.py list` runs.
    if path.is_file():
        return {"status": "present", "file": str(path)}
    if kind == "soar" or path.suffix == ".fts" and "stereo" in url:
        try:
            return _fetch_soar_fits(url, path)
        except OSError as exc:
            other = euvi_l0_url(url)
            if other is None or not no_data(exc):
                raise
        # Outside the handler, so a failure here is never read as the first path's 404 (no_data follows only explicit causes).
        return _fetch_soar_fits(other, path)
    fetch_map_file(url, path)
    if not path.name.lower().endswith(FITS_NAMES):  # a table, CDF or archive a project asked for (heliodata.collect files)
        return {"status": "downloaded", "file": str(path)}
    try:
        with fits.open(path, memmap=False) as hdus:
            hdus.verify("ignore")
    except (OSError, ValueError):
        path.unlink(missing_ok=True)
        raise
    return {"status": "downloaded", "file": str(path)}


def euvi_l0_url(url: str) -> str | None:
    """The same STEREO SSC EUVI file in the L0 tree (.../L0/a/img/euvi/YYYYMMDD/<name>) for an L0_YMD address
    (.../L0_YMD/a/img/euvi/YYYY/MM/DD/<name>), None for another address. L0_YMD lacks some days the L0 tree keeps
    (2022-04-09 to 04-13: 404 for the day folders, while L0/.../20220409/ lists 721 files)."""
    found = re.match(r"(.*/secchi/)L0_YMD/(.+?/img/euvi/)(\d{4})/(\d{2})/(\d{2})/([^/]+)$", url)
    return f"{found[1]}L0/{found[2]}{found[3]}{found[4]}{found[5]}/{found[6]}" if found else None


def restore_euvi_l0_gaps(db) -> int:
    """EUVI rows ended as nofile by an L0_YMD 404 go back to `listed`: fetch_http now tries the L0 tree for them."""
    with db:
        return db.execute("UPDATE items SET state='listed', error=NULL WHERE held=0 AND state='nofile' AND key LIKE 'EUVI%' "
                          "AND json_extract(source, '$.url') LIKE '%/L0_YMD/%'").rowcount


def check_eui(path: Path, datasum: str | None = None) -> str | None:
    """None when an EUI L2 file is whole and, given the SIDC catalogue's `datasum`, the same image: every HDU passes its FITS
    CHECKSUM and DATASUM, and the image's ZDATASUM (DATASUM of an uncompressed file) is the catalogue's. Else the problem."""
    from astropy.io import fits

    try:
        with fits.open(path, memmap=False, disable_image_compression=True) as hdus:
            for index, hdu in enumerate(hdus):
                if hdu.verify_datasum() == 0 or hdu.verify_checksum() == 0:
                    return f"FITS checksum fails in HDU {index}"
            if len(hdus) < 2:
                return "no image HDU"
            header = hdus[1].header
            mine = str(header.get("ZDATASUM", header.get("DATASUM", "")))
    except (OSError, ValueError) as exc:
        return f"unreadable: {type(exc).__name__}: {exc}"[:300]
    if datasum is not None and mine != str(datasum):
        return f"image DATASUM {mine} differs from the SIDC catalogue's {datasum}"
    return None


def fetch_eui(name: str, soar_url: str | None, path: Path, size: int | None, datasum: str | None = None) -> dict:
    """One EUI L2 file from the SIDC, kept only when check_eui passes (with the catalogue's `datasum` when known) and, for a row
    listed from SOAR, at the exact size SOAR lists (`size`); from SOAR (`soar_url`) when the SIDC keeps no such file or serves
    another size. A row listed from the SIDC has no SOAR address: the SIDC's 404 then ends it as no data."""
    from .remote_products import _fetch_soar_fits
    from .sci_transfer import fetch_map_file

    if path.is_file():
        return {"status": "present", "file": str(path)}
    url = sidc_url(name)
    if url is None:
        return _fetch_soar_fits(soar_url, path)
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".sidc.part")
    try:
        try:
            fetch_map_file(url, partial)
        except OSError as exc:
            if not no_data(exc) or soar_url is None:
                raise
            missing = True  # the SIDC keeps no such file (an older version SOAR still lists, e.g. V01 beside V02)
        else:
            missing = False
            if size is None or partial.stat().st_size == size:
                problem = check_eui(partial, datasum)
                if problem:
                    raise ValueError(f"SIDC file {name}: {problem}")
                partial.replace(path)
                return {"status": "downloaded", "file": str(path), "source": "sidc"}
            if soar_url is None:
                raise ValueError(f"SIDC file {name} is {partial.stat().st_size} B, listed {size} B")
    finally:
        partial.unlink(missing_ok=True)
    # Outside the handler above, so a SOAR failure is never read as the SIDC's 404 (no_data follows only explicit causes).
    result = _fetch_soar_fits(soar_url, path)
    return {**result, "source": "soar", "sidc": "missing" if missing else "other size"}


def verify_eui(path: Path, *, root: Path | None = None, gate=None, progress=print, report: Path | None = None) -> dict:
    """check_eui on every held EUI file listed from the SIDC, against the catalogue's DATASUM where it has one. A file that fails
    moves to root/quarantine/ under its layout path and its row is listed again, so the next fetch takes the SIDC's file. Each
    result goes to `report` (JSON lines); `gate` (a DiskGate) is passed before every file."""
    root = root or archive()
    tally: dict[str, int] = defaultdict(int)
    with closing(connect(path)) as db:
        rows = db.execute("SELECT key, name, target, source FROM items WHERE key IN ('EUI304','EUI174') AND held=1 "
                          "AND json_extract(source, '$.kind')='sidc' ORDER BY observed").fetchall()
        out = report.open("a", encoding="utf-8") if report else None
        try:
            for index, (key, name, target, source) in enumerate(rows, 1):
                if gate:
                    gate()
                datasum = json.loads(source).get("datasum")
                problem = check_eui(root / target, datasum)
                verdict = "ok" if problem is None else "moved"
                if problem is None:
                    tally["same as the SIDC" if datasum else "whole (after the catalogue)"] += 1
                else:
                    aside = root / "quarantine" / target
                    aside.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(root / target, aside)
                    with db:
                        db.execute("UPDATE items SET held=0, state='listed', error=? WHERE key=? AND name=?", (problem, key, name))
                    tally["moved to quarantine"] += 1
                if out:
                    out.write(json.dumps({"name": name, "target": target, "verdict": verdict, "problem": problem}) + "\n")
                if index % 1000 == 0:
                    progress(f"{datetime.now(UTC):%H:%M:%S} verified {index:,}/{len(rows):,} {dict(tally)}")
        finally:
            if out:
                out.close()
    return {"files": len(rows), **tally}




def no_data(exc: BaseException) -> bool:
    """The source keeps no such file: HTTP 404 or 410 (urllib, or curl --fail), or a JSOC record absent from its own day's
    listing. Every other failure is worth another pass."""
    from urllib.error import HTTPError

    while exc is not None:
        if isinstance(exc, HTTPError):
            return exc.code in (404, 410)
        text = str(exc)
        if "returned error: 404" in text or "returned error: 410" in text or text == "record not in its group listing":
            return True
        exc = exc.__cause__  # an explicit `raise ... from`; never the error a fallback was handling (its __context__)
    return False


def run_until_complete(path: Path, rule: str, *, stage: int = 1, rest_s: float = 1800.0, idle_passes: int = 3, progress=print,
                       sleep=time.sleep, **options) -> dict:
    """Passes of `run` until nothing of the stage is left to fetch (every row held or `nofile`), so the next stage starts on a
    complete one. After a pass that fetched nothing while rows are still left (the network or a server down) it rests `rest_s`;
    `idle_passes` such passes in a row stop it, incomplete."""
    passes = idle = 0
    while True:
        tally = run(path, rule, stage=stage, progress=progress, **options)
        passes += 1
        with closing(connect(path)) as db:
            left = len(wanted(db, rule, options.get("keys"), None, stage, options.get("span"), options.get("scopes")))
        if not left:
            return {"complete": True, "passes": passes, "left": 0}
        idle = 0 if tally.get("downloaded") or tally.get("nofile") else idle + 1
        if idle >= idle_passes:
            return {"complete": False, "passes": passes, "left": left}
        progress(f"{datetime.now(UTC):%H:%M:%S} stage {stage} pass {passes}: {left:,} files left, next pass"
                 + (f" in {rest_s:.0f} s" if idle else ""))
        if idle:
            sleep(rest_s)


class DiskGate:
    """Yield the archive disk to the live collectors before a download starts: none during the hourly NRT jobs (minutes
    `quiet`, local clock) and none while the disk queue of `disk` stays above `max_queue` (rawarchive.apply.wait_for_disk, a
    few calm readings in a row). The byte rate of `run` bounds only the bytes received, and every file is read again after it
    lands (a JSOC segment about four times: hash, FITS read, validation of the normalized copy, its hash), so the queue is what
    tells whether NRT can still read D: (2026-11-13: 24 MB/s read against 7 MB/s written held the queue at 7-9 and stalled the
    NRT collectors' start). Checked by one worker at most every `every` seconds while the others wait on it; `max_queue` None
    turns the gate off."""

    def __init__(self, disk: str = "D:", max_queue: float | None = 2.0, quiet: tuple[int, int] = (0, 10), every: float = 20.0,
                 queue=None, clock=None, sleep=time.sleep):
        self.disk, self.max_queue, self.quiet, self.every = disk, max_queue, quiet, every
        self.queue, self.clock, self.sleep = queue, clock or datetime.now, sleep
        self.lock = threading.Lock()
        self.checked = None

    def __call__(self) -> None:
        if self.max_queue is None:
            return
        with self.lock:
            if self.checked is not None and time.monotonic() - self.checked < self.every:
                return
            from rawarchive.apply import disk_queue, wait_for_disk, wait_outside

            queue = self.queue or disk_queue
            wait_outside(self.quiet, clock=self.clock, sleep=self.sleep)
            wait_for_disk(lambda: (queue(self.disk) or 0) > self.max_queue, sleep=self.sleep)
            self.checked = time.monotonic()


def write_snapshot(target: Path, report: dict) -> None:
    """Write a progress report (progress_report's fields) atomically, stamped with the time it was written."""
    temp = target.with_name(target.name + ".tmp")
    temp.write_text(json.dumps({**report, "written": time.time()}), encoding="utf-8")
    os.replace(temp, target)


class Progress:
    """The progress_report of the plan kept current in memory while `run` downloads: the report taken at the start, updated by
    every settled row (a download replaces the row's planned size by its real size), with the last-hour rate from the downloads
    of this run, so `sci-archive.py status` reads a small JSON instead of scanning the listing."""

    def __init__(self, base: dict, window: float = 3600.0):
        self.base, self.window, self.started = dict(base), window, time.time()
        self.left = {name: lane["left_bytes"] for name, lane in base.get("lanes", {}).items()}
        self.recent: deque[tuple[float, float, str]] = deque()

    def settle(self, row, state: str, size: float | None, before: str) -> None:
        b = self.base
        planned = float(row[6]) if row[6] is not None and row[7] else b.get("sizes", {}).get(row[0]) or 0.0
        b["failed"] -= before == "failed"
        if state == "downloaded":
            b["held"] += 1
            b["held_bytes"] += size
            b["bytes"] += size - planned
            lane = key_lane(row[0])
            self.left[lane] = self.left.get(lane, 0.0) - planned
            self.recent.append((time.time(), size, lane))
        elif state == "nofile":
            b["nofile"] += 1
            self.left[key_lane(row[0])] = self.left.get(key_lane(row[0]), 0.0) - planned
        else:
            b["failed"] += 1

    def report(self, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        while self.recent and self.recent[0][0] < now - self.window:
            self.recent.popleft()
        b = self.base
        elapsed = min(self.window, max(now - self.started, 60.0))
        recent_bytes = sum(size for _, size, _ in self.recent)
        rates = defaultdict(float)
        for _, size, lane in self.recent:
            rates[lane] += size / elapsed
        lanes, eta = finish(self.left, rates, now)
        left = b["bytes"] - b["held_bytes"]
        return {**{k: v for k, v in b.items() if k != "sizes"}, "now": now, "recent": len(self.recent), "recent_bytes": recent_bytes,
                "left_files": b["files"] - b["held"], "left_bytes": left, "percent": 100 * b["held_bytes"] / b["bytes"] if b["bytes"] else 100.0,
                "rate_bytes_s": recent_bytes / elapsed, "lanes": lanes, "eta": eta, "running": True}


def transfer(row, root, listed=None):
    """Fetch and verify one record under the caller's file lock."""
    from .sci_transfer import fetch_listed

    source, target = json.loads(row[4]), root / row[3]
    if target.is_file():
        return target
    if source["kind"] == "jsoc":
        if listed is None:
            (series, segment, wave, _), members = next(iter(jsoc_groups([row]).items()))
            listed = list_group(series, segment, wave, members)
        found = listed.get(source["recnum"])
        if found is None:
            raise ValueError("record not in its group listing")
        result = fetch_listed(source["series"], found, source["segment"], primary_keys(source["series"]), source["recnum"], target)
        if result["status"] == "no file":
            return None
    elif source["kind"] == "sidc":
        fetch_eui(row[1], None, target, None, source.get("datasum"))
    elif lane_of(row) == "sidc":
        fetch_eui(row[1], source["url"], target, int(row[6]) if row[6] is not None and row[7] else None)
    else:
        fetch_http(source["kind"], source["url"], target)
    return target


def run(path: Path, rule: str, *, keys: tuple[str, ...] | None = None, rate_mb: float = 20.0, workers=None, limit: int | None = None,
        progress=print, root: Path | None = None, snapshot: Path | None = None, every: float = 60.0, stage: int = 1,
        gate=None, span: tuple[float, float] | None = None, scopes: tuple[str, ...] | None = None) -> dict:
    """Download the rows `wanted` gives, each source lane (LANES, lane_workers) in its own workers under one byte rate. With `snapshot`, the overall progress (Progress) is written there at least every `every`
    seconds and once at the end (`running` false). `gate` (a DiskGate; none by default) is passed before every download starts."""
    from .sci_transfer import FAILURES, ByteLimit, over_jsoc_limit

    root = root or archive()
    limiter = ByteLimit(rate_mb)
    tally: dict[str, int] = defaultdict(int)
    with closing(connect(path)) as db:  # before the progress report, so it counts these rows as listed, not failed
        forgiven = forgive_guard_refusals(db)
        restored = restore_misread_nofile(db) + restore_euvi_l0_gaps(db)
    if restored:
        progress(f"{restored:,} rows marked nofile without a no-data reason are listed again")
    if forgiven:
        progress(f"{forgiven:,} rows refused by the JSOC limit earlier are listed again")
    meter = Progress(progress_report(path, rule, root=root, stage=stage)) if snapshot else None
    last = [0.0]
    pause = [0.0]  # the JSOC lane lists nothing before this time (request_guard refused a request)
    streak: dict[str, int] = defaultdict(int)  # failures in a row per lane
    resting: dict[str, float] = defaultdict(float)  # the lane starts no file before this time

    def rest(lane: str) -> None:
        while (left := resting[lane] - time.time()) > 0:
            time.sleep(min(30.0, left))
    with closing(connect(path)) as db:
        rows = wanted(db, rule, keys, limit, stage, span, scopes)
        # The rows failed before this run, as the progress report counted them (tries alone also counts rows listed again).
        failed_before = {(key, name) for key, name in db.execute("SELECT key, name FROM items WHERE held=0 AND state='failed'")}
        progress(f"stage {stage}: {len(rows):,} files to fetch (EUI rule {rule})")

        def record(row, state, size=None, error=None):
            with db:
                if state == "waiting":  # refused by the JSOC limit: left for the next pass, no try spent
                    db.execute("UPDATE items SET state='listed', updated=? WHERE key=? AND name=?", (time.time(), row[0], row[1]))
                    tally[state] += 1
                    return
                if state == "downloaded":
                    db.execute("UPDATE items SET held=1, bytes=?, exact=1, state='downloaded', error=NULL, updated=? WHERE key=? AND name=?",
                               (size, time.time(), row[0], row[1]))
                else:
                    db.execute("UPDATE items SET state=?, error=?, tries=tries+1, updated=? WHERE key=? AND name=?",
                               (state, error, time.time(), row[0], row[1]))
            tally[state] += 1
            if meter:
                meter.settle(row, state, size, "failed" if (row[0], row[1]) in failed_before else "listed")
                if time.time() - last[0] >= every:
                    write_snapshot(snapshot, meter.report())
                    last[0] = time.time()
            done = sum(tally.values())
            if done % 200 == 0:
                progress(f"{datetime.now(UTC):%H:%M:%S} {done:,}/{len(rows):,} {dict(tally)}")

        def pace(target: Path, started: float):
            try:
                time.sleep(limiter.delay(target.stat().st_size, started, time.monotonic()))
            except OSError:
                pass

        def one_file(row, listed=None):
            from .collect import transfer_lock

            rest(lane_of(row))
            if gate:
                gate()
            with transfer_lock(row[1]):
                started = time.monotonic()
                target = transfer(row, root, listed)
            if target is not None:
                pace(target, started)
            return target

        def settle(future, row):
            try:
                target = future.result()
            except FAILURES as exc:
                if over_jsoc_limit(exc):
                    pause[0] = time.time() + GUARD_PAUSE_S
                    record(row, "waiting")
                    again.append(row)  # listed again after the pause, in this pass
                elif no_data(exc):
                    record(row, "nofile", error=f"{type(exc).__name__}: {exc}"[:500])
                else:
                    record(row, "failed", error=f"{type(exc).__name__}: {exc}"[:500])
                    lane = lane_of(row)
                    streak[lane] += 1
                    if streak[lane] >= LANE_STREAK and resting[lane] <= time.time():
                        streak[lane] = 0
                        resting[lane] = time.time() + LANE_PAUSE_S
                        progress(f"{datetime.now(UTC):%H:%M:%S} {lane}: {LANE_STREAK} failures in a row ({type(exc).__name__}); "
                                 f"the lane rests {LANE_PAUSE_S} s")
                return
            streak[lane_of(row)] = 0
            if target is None:
                record(row, "nofile", error="JSOC keeps no file for this record")
            else:
                record(row, "downloaded", size=Path(target).stat().st_size)
                try:  # the raw catalogue learns the file now; its 5-minute sync would catch up anyway
                    from .raw_catalog import register

                    register([target], root)
                except Exception:  # noqa: BLE001, S110  a download never fails on the catalogue
                    pass

        counts = lane_workers(workers)
        pools = {name: ThreadPoolExecutor(max_workers=n, thread_name_prefix=f"sci-{name}") for name, n in counts.items()}
        try:
            http = sorted((row for row in rows if json.loads(row[4])["kind"] != "jsoc"), key=http_order)
            futures = {pools[lane_of(row)].submit(one_file, row): row for row in http}
            groups = iter(sorted(jsoc_groups(rows).items(), key=jsoc_order))
            ahead = JSOC_AHEAD * counts["jsoc"]
            jsoc_pending = set()
            group = next(groups, None)
            again: list = []  # JSOC rows the limit refused; this pass lists them again once it allows (2026-11-14: 728 HMI
            # maps waited for the next pass, which starts only when the STEREO lane is done, days later)
            while futures or group is not None or again:
                # Workers may be waiting on DiskGate for hours. Keep the snapshot's
                # timestamp and rolling rates current even when no file settles.
                if meter and time.time() - last[0] >= every:
                    write_snapshot(snapshot, meter.report())
                    last[0] = time.time()
                if group is None and again and time.time() >= pause[0]:
                    groups = iter(sorted(jsoc_groups(again).items(), key=jsoc_order))
                    again = []
                    group = next(groups, None)
                # List the next JSOC group only while few of its records wait, so listings keep just ahead of the downloads, and
                # not while the machine-wide JSOC limit holds the lane: the refused group is listed again after the pause.
                while group is not None and len(jsoc_pending) < ahead and time.time() >= pause[0]:
                    (series, segment, wave, _), members = group
                    try:
                        listed = list_group(series, segment, wave, members)
                    except FAILURES as exc:
                        if over_jsoc_limit(exc):
                            pause[0] = time.time() + GUARD_PAUSE_S
                            progress(f"JSOC limit reached; the JSOC lane waits {GUARD_PAUSE_S} s")
                            break
                        group = next(groups, None)
                        for row in members:
                            record(row, "failed", error=f"listing: {type(exc).__name__}: {exc}"[:500])
                        continue
                    group = next(groups, None)
                    for row in members:
                        future = pools["jsoc"].submit(one_file, row, listed)
                        futures[future] = row
                        jsoc_pending.add(future)
                if not futures:
                    time.sleep(min(5.0, max(0.0, pause[0] - time.time())))
                    continue
                done, _ = wait(list(futures), timeout=5, return_when=FIRST_COMPLETED)
                for future in done:
                    jsoc_pending.discard(future)
                    settle(future, futures.pop(future))
        finally:
            for pool in pools.values():
                pool.shutdown(wait=True, cancel_futures=True)
    if meter:
        write_snapshot(snapshot, {**meter.report(), "running": False})
    return dict(tally)


def progress_report(path: Path, rule: str, *, now: float | None = None, window: float = 3600.0, root: Path | None = None,
                    stage: int = 1) -> dict:
    """Overall progress of the plan under `rule` (sci_archive.kept): files and bytes kept, held and left (sizes as in
    sci_archive.summary: exact where known, else the product's typical size), the files that will not be fetched (no source keeps
    them, no_data; a failed row stays left), the transfer rate over the last `window` seconds (from the rows downloaded in it, over the time
    since the first of them when that is shorter), and the expected finish of each source lane at its own rate and of the whole
    (finish: the latest lane; None while a lane with bytes left has downloaded nothing)."""
    from .sci_archive import typical_sizes

    now = time.time() if now is None else now
    root = root or archive()
    out = {"files": 0, "bytes": 0.0, "held": 0, "held_bytes": 0.0, "nofile": 0, "failed": 0, "recent": 0, "recent_bytes": 0.0}
    first = None
    left, recent = defaultdict(float), defaultdict(float)
    with closing(connect(path)) as db:
        sizes = typical_sizes(db, root)
        flags_of = phi_flags(db)
        for key, observed, size, exact, held, state, hourly, tries, updated in db.execute(
                "SELECT key, observed, bytes, exact, held, state, hourly, tries, updated FROM items"):
            if not kept(key, hourly, flags_of(key, observed) if is_eui(key) else {}, rule, stage):
                continue
            size = float(size) if size is not None and exact else (sizes.get(key) or 0.0)
            out["files"] += 1
            out["bytes"] += size
            if held:
                out["held"] += 1
                out["held_bytes"] += size
                if state == "downloaded" and updated and updated >= now - window:
                    out["recent"] += 1
                    out["recent_bytes"] += size
                    recent[key_lane(key)] += size
                    first = updated if first is None else min(first, updated)
                continue
            if state != "nofile":
                left[key_lane(key)] += size
            if state == "nofile":
                out["nofile"] += 1
            elif state == "failed":
                out["failed"] += 1
    elapsed = min(window, max(now - first, 60.0)) if first is not None else window
    lanes, eta = finish(dict(left), {name: value / elapsed for name, value in recent.items()}, now)
    return {**out, "sizes": sizes, "now": now, "rule": rule, "stage": stage, "left_files": out["files"] - out["held"],
            "left_bytes": out["bytes"] - out["held_bytes"], "percent": 100 * out["held_bytes"] / out["bytes"] if out["bytes"] else 100.0,
            "rate_bytes_s": out["recent_bytes"] / elapsed, "lanes": lanes, "eta": eta}
