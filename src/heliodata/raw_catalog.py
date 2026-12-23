"""The one catalogue of what the canonical raw archive (D:/raw) holds, for fast lookups by kind, time and name.

Every observation file under sci/, nrt/, map/ and superseded/ is one row, classified from its layout path the same way for
SCI and NRT (heliodata.raw_overview.classify: stream, spacecraft, instrument, observation, provider, release, status) with its
UTC day, its observation time from the file name where the name carries one, its size and modification time. Unfinished
downloads are rows of kind `unfinished`. The plan of what should exist stays in the SCI listing (sci-archive.sqlite3) and the
NRT queue; this catalogue says what does exist, so "already held" is one indexed lookup instead of a stat per planned file.

`sync` walks the archive, inserts new files, updates changed ones and deletes rows of files
that are gone; `register` adds or refreshes single files as writers place them. `find` answers queries such as "EUI 304
NRT between two times" from indexes.

Watch and CLI sync budget twice the estimated duration before local :55, capped to leave a start opportunity after
:12 even for a slow survey. A fresh process uses 900 seconds. Watch commits each finished top-level directory and
resumes at the next unfinished directory after an interruption. Each folder checks the report window and E3 mutex.
A CLI sync that defers or stops exits with code 75.

    uv run --locked --no-sync python -m heliodata.raw_catalog sync
    uv run --locked --no-sync python -m heliodata.raw_catalog find --instrument EUI --observation L2/fsi304-image --stream nrt \\
        --start 2026-11-01T00:00Z --stop 2026-11-02T00:00Z
    uv run --locked --no-sync python -m heliodata.raw_catalog stats
    uv run --locked --no-sync python -m heliodata.raw_catalog watch    # every 5 min: sync and rewrite raw-overview.json
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

ARCHIVE = Path("D:/raw")
DEFAULT_SYNC_SECONDS = 900
SYNC_MARGIN = 2
REPORT_OPEN_MINUTE = 12
REPORT_CLOSE_MINUTE = 55
SYNC_WINDOW_SECONDS = (REPORT_CLOSE_MINUTE - REPORT_OPEN_MINUTE) * 60
DEFAULT_WATCH_INTERVAL = 300


def _root(root=None) -> Path:
    """The archive root: `root`, else heliodata.raw_moves.ARCHIVE read at call time (tests point it at a temporary folder)."""
    from . import raw_moves

    return Path(root) if root is not None else Path(raw_moves.ARCHIVE)
TOPS = ("sci", "nrt", "map", "series", "archive", "index", "e-sdo", "f-raw", "f-nrt", "superseded", "legacy")
# e-sdo: a junction to E:/sdo, the AIA and HMI science set AISFM Next fetched (12 h steps, 2010-2025), kept in place.
# f-raw: a junction to E:/raw (F:/raw until 2026-12-09, when F: became NRT only), the same layout as the archive root for
# requested originals kept off D: (D: is nearly full; user decision 2026-12-08: D:, E: and F: hold data). Its files are classified by the path below f-raw/ and keep the f-raw/ path.
F_RAW = "f-raw/"
# f-nrt: a junction to F:/raw, where new NRT originals and maps go (heliodata.nrt_cutover.F_NRT), and since 2026-12-23 requests
# too large for E: (heliodata.collect --drive F); classified like f-raw.
F_NRT = "f-nrt/"
OBSERVATION = (".fits", ".fts", ".fits.gz", ".fts.gz", ".fit", ".fz", ".cdf", ".nc")
LEGACY_EUI = "legacy/solres/solar-orbiter/eui/"
LEGACY_EUI_NAME = re.compile(r"solo_L2_eui-([a-z0-9-]+)_(\d{8}T\d{9})_(V\d+)\.fits", re.IGNORECASE)
MDI_CONTINUUM_EXPORT = "sci/soho/mdi/rwbin_Ic/continuum/sha/"
UNFINISHED = (".part", ".tmp", ".incomplete")
TINY_BYTES = 20_000  # smaller than any image this archive keeps (a FITS header alone, or a stub)
SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
  path TEXT PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL, stream TEXT, spacecraft TEXT, instrument TEXT,
  observation TEXT, provider TEXT, release TEXT, status TEXT, variant INTEGER NOT NULL DEFAULT 0, day TEXT, observed REAL,
  bytes INTEGER NOT NULL, mtime REAL NOT NULL, sha256 TEXT, source TEXT, registered REAL NOT NULL);
CREATE INDEX IF NOT EXISTS files_kind_time ON files (instrument, observation, stream, status, observed);
CREATE INDEX IF NOT EXISTS files_kind_day ON files (instrument, observation, stream, status, day);
CREATE INDEX IF NOT EXISTS files_name ON files (name);
CREATE TABLE IF NOT EXISTS syncs (started REAL PRIMARY KEY, seconds REAL, files INTEGER, added INTEGER, changed INTEGER,
  removed INTEGER);
CREATE INDEX IF NOT EXISTS files_sha256 ON files (sha256);
CREATE TABLE IF NOT EXISTS sets (name TEXT NOT NULL, original TEXT NOT NULL, sha256 TEXT, path TEXT, note TEXT,
  PRIMARY KEY (name, original));
CREATE INDEX IF NOT EXISTS sets_sha256 ON sets (sha256);
"""
# A set names the originals one piece of work used (for example the AISFM 4.1 training inputs). Members are found by
# SHA-256, so they survive moves and de-duplication, and by catalogue path until their SHA-256 is known.
# Observation times carried by provider file names (UTC). JSOC names (series.recnum.segment) carry none: day only.
NAME_TIMES = (
    (re.compile(r"_(\d{8}T\d{6})"), "%Y%m%dT%H%M%S"),          # Solar Orbiter EUI, PHI
    (re.compile(r"^AIA(\d{8}_\d{6})_"), "%Y%m%d_%H%M%S"),        # AIA synoptic
    (re.compile(r"^(\d{8}_\d{6})_"), "%Y%m%d_%H%M%S"),           # STEREO EUVI
    (re.compile(r"_(\d{12})_[ai]\d"), "%Y%m%d%H%M"),             # ADAPT
    (re.compile(r"^mr[a-z]qs(\d{6}t\d{4})c"), "%y%m%dt%H%M"),    # GONG QR
)


# The catalogue of the canonical archive lives on an SSD (user approval 2026-12-10, board A37): on the D: USB disk every
# lookup competed with the NRT collectors. Its rows still name D:/raw paths. Another root (tests) keeps it under its manifests/.
CATALOGUE = Path("E:/raw/manifests/raw-catalog.sqlite3")


def database(root: Path | None = None) -> Path:
    root = _root(root)
    if root == ARCHIVE:
        return CATALOGUE
    return root / "manifests" / "raw-catalog.sqlite3"


def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=120)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


def name_time(name: str) -> float | None:
    """UTC observation time (Unix seconds) from a provider file name, or None."""
    for pattern, fmt in NAME_TIMES:
        match = pattern.search(name)
        if match:
            try:
                return datetime.strptime(match[1], fmt).replace(tzinfo=UTC).timestamp()
            except ValueError:
                return None
    return None


_RELEASES: dict[str, str] | None = None


def _releases() -> dict[str, str]:
    """SIDC release of each EUI name (heliodata.sidc_releases.index), read once per process."""
    global _RELEASES
    if _RELEASES is None:
        from .sidc_releases import index

        _RELEASES = index()
    return _RELEASES


def describe(root: Path, relative: str, size: int, mtime: float) -> tuple | None:
    """One `files` row (as a tuple in SCHEMA order) for the archive file at `relative`, or None when it is not catalogued."""
    from .raw_overview import classify, eui_release

    name = relative.rsplit("/", 1)[-1]
    lowered = name.lower()
    unfinished = any(tag in lowered for tag in UNFINISHED)
    # archive/<provider>/<record>/ (provider bundles such as Zenodo records) and index/<provider>/ (catalogue tables such as
    # SILSO) are non-image products like series/ (MERONA request 2026-12-09).
    if relative.startswith(("series/", "superseded/series/", "archive/", "index/")):
        return _describe_series(relative, name, unfinished, size, mtime)
    if relative.startswith("e-sdo/"):
        return _describe_e_sdo(relative, name, unfinished, size, mtime)
    if relative.startswith((F_RAW, F_NRT)):
        row = describe(root, relative.split("/", 1)[1], size, mtime)
        return row and (relative, *row[1:])
    if relative.startswith(LEGACY_EUI):
        # The preserved contact L2 files are producer FITS originals. Their folders encode contacts, not dates or releases.
        match = LEGACY_EUI_NAME.fullmatch(name)
        if match is None:
            return None
        product, stamp, version = match.groups()
        try:
            observed = datetime.strptime(stamp, "%Y%m%dT%H%M%S%f").replace(tzinfo=UTC)
        except ValueError:
            return None
        return (relative, name, "observation", "sci", "Solar Orbiter", "EUI", f"L2/{product.lower()}", "", version.upper(),
                "current", 0, observed.date().isoformat(), observed.timestamp(), size, mtime, None, None, time.time())
    is_mdi_export = relative.startswith(MDI_CONTINUUM_EXPORT) and lowered.endswith(".tar")
    if not unfinished and not lowered.endswith(OBSERVATION) and not is_mdi_export:
        return None
    row = classify(relative.split("/variants/")[0] + "/" + name if "/variants/" in relative else relative)
    if row is None:
        return None
    if row["spacecraft"] == "Solar Orbiter" and row["instrument"] == "EUI":
        row["release"] = eui_release(row, _releases())
    day = row["day"].isoformat() if row["day"] else None
    return (relative, name, "unfinished" if unfinished else "observation", row["stream"], row["spacecraft"], row["instrument"],
            row["observation"], row["provider"], row["release"], row["status"], int("/variants/" in relative), day,
            name_time(name), size, mtime, None, None, time.time())


def _describe_series(relative: str, name: str, unfinished: bool, size: int, mtime: float) -> tuple:
    """A non-image product of heliodata.series: series/<provider>/<product>/..., kind 'series'."""
    superseded = relative.startswith("superseded/")
    parts = relative.split("/")[1 if superseded else 0:]
    provider, product = (parts[1], parts[2]) if len(parts) > 3 else (parts[1] if len(parts) > 2 else None, None)
    stamp = (re.search(r"(?<!\d)(\d{4})(\d{2})(\d{2})?(?!\d)", name)
             or re.search(r"(?<!\d)(\d{4})(\d{2})(\d{2})?(?!\d)", relative.rsplit("/", 1)[0]))
    day = None
    if stamp:
        try:
            day = datetime(int(stamp.group(1)), int(stamp.group(2)), int(stamp.group(3) or 1)).date().isoformat()
        except ValueError:
            day = None
    kind = "unfinished" if unfinished else "series"
    return (relative, name, kind, "series", None, None, product, provider, None,
            "superseded" if superseded else "current", int("/variants/" in relative), day, None, size, mtime, None, None,
            time.time())


E_SDO_STEP = re.compile(r"^e-sdo/disk/(\d{8})_(\d{6})/(aia|hmi)_([a-z0-9_]+)\.fits$")
E_SDO_MAP = re.compile(r"^e-sdo/map/CR(\d+)/(mr|mr_polfil)\.fits$")


def _describe_e_sdo(relative: str, name: str, unfinished: bool, size: int, mtime: float) -> tuple | None:
    """E:/sdo held in place: disk/<YYYYMMDD_HHMMSS>/<aia|hmi>_<channel>.fits and map/CR<n>/<mr|mr_polfil>.fits."""
    if unfinished:
        return (relative, name, "unfinished", "sci", "SDO", None, None, "JSOC", None, "current", 0, None, None, size,
                mtime, None, None, time.time())
    step = E_SDO_STEP.match(relative)
    if step:
        moment = datetime.strptime(step.group(1) + step.group(2), "%Y%m%d%H%M%S").replace(tzinfo=UTC)
        return (relative, name, "observation", "sci", "SDO", step.group(3).upper(), step.group(4), "JSOC", None, "current",
                0, moment.date().isoformat(), moment.timestamp(), size, mtime, None, None, time.time())
    rotation = E_SDO_MAP.match(relative)
    if rotation:
        observation = "synoptic-" + rotation.group(2).replace("_", "-")
        return (relative, name, "observation", "sci", "SDO", "HMI", observation, "JSOC", f"CR{rotation.group(1)}",
                "current", 0, None, None, size, mtime, None, None, time.time())
    return None


class _SyncInterrupted(Exception):
    pass


def _check_sync_gate(gate):
    if gate is not None and gate() is False:
        raise _SyncInterrupted


def _walk(root: Path, tops, gate=None):
    for top in tops:
        stack = [root / top]
        while stack:
            _check_sync_gate(gate)
            folder = stack.pop()
            try:
                entries = list(os.scandir(folder))
            except OSError:
                continue
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    stack.append(Path(entry.path))
                elif entry.is_file(follow_symlinks=False):
                    stat = entry.stat()
                    yield Path(entry.path).relative_to(root).as_posix(), stat.st_size, stat.st_mtime


def sync(root: Path | None = None, db_path: Path | None = None, progress=print, *, gate=None, top=None) -> dict:
    """Sync the whole catalogue or one archive top atomically. A closed gate returns interrupted."""
    if top is not None and top not in TOPS:
        raise ValueError(f"unknown archive top: {top}")
    try:
        return _sync(root, db_path, progress, gate, top)
    except _SyncInterrupted:
        scope = f" in {top}/" if top else ""
        progress(f"raw catalogue sync interrupted by disk gate{scope}")
        return {"interrupted": True}


def _sync(root, db_path, progress, gate, top):
    _check_sync_gate(gate)
    root = _root(root)
    started = time.time()
    with closing(connect(db_path or database(root))) as db:
        query = "SELECT path, bytes, mtime FROM files"
        existing = db.execute(query) if top is None else db.execute(query + " WHERE path GLOB ?", (f"{top}/*",))
        known = {path: (size, mtime) for path, size, mtime in existing}
        seen, fresh = set(), []
        for relative, size, mtime in _walk(root, (top,) if top else TOPS, gate):
            if relative in known and known[relative] == (size, mtime):
                seen.add(relative)
                continue
            row = describe(root, relative, size, mtime)
            if row is not None:
                seen.add(relative)
                fresh.append(row)
        gone = [(path,) for path in known if path not in seen]
        added = sum(1 for row in fresh if row[0] not in known)
        _check_sync_gate(gate)
        with db:
            db.executemany(f"INSERT OR REPLACE INTO files VALUES ({','.join('?' * 18)})", fresh)
            db.executemany("DELETE FROM files WHERE path=?", gone)
            result = {"files": len(seen), "added": added, "changed": len(fresh) - added, "removed": len(gone)}
            db.execute("INSERT INTO syncs VALUES (?,?,?,?,?,?)", (started, round(time.time() - started, 1), result["files"],
                                                                  result["added"], result["changed"], result["removed"]))
            _check_sync_gate(gate)
    scope = f" {top}/" if top else ""
    progress(f"raw catalogue{scope}: {result} in {time.time() - started:.0f} s")
    return result


def register(paths, root: Path | None = None, db_path: Path | None = None, source: str | None = None,
             sha256: str | None = None) -> int:
    """Add or refresh the rows of files a writer has just placed (absolute paths under `root`); a missing file's row is removed."""
    root = _root(root)
    rows, gone = [], []
    for path in map(Path, paths):
        try:  # a path through a junction under root (f-raw, e-sdo) keeps it; resolve() would follow it off root
            relative = Path(os.path.abspath(path)).relative_to(os.path.abspath(root)).as_posix()
        except ValueError:
            relative = path.resolve().relative_to(root.resolve()).as_posix()
        if path.is_file():
            stat = path.stat()
            row = describe(root, relative, stat.st_size, stat.st_mtime)
            if row is not None:
                rows.append(row[:15] + (sha256, source) + row[17:])
        else:
            gone.append((relative,))
    with closing(connect(db_path or database(root))) as db, db:
        db.executemany(f"INSERT OR REPLACE INTO files VALUES ({','.join('?' * 18)})", rows)
        db.executemany("DELETE FROM files WHERE path=?", gone)
    return len(rows)


def find(root: Path | None = None, db_path: Path | None = None, *, spacecraft=None, instrument=None, observation=None,
         stream=None, release=None, provider=None, status="current", start=None, stop=None, name=None, kind="observation",
         limit=None, member_of: str | None = None) -> list[dict]:
    """Catalogue rows matching every given condition, oldest first. `observation` may use SQL LIKE wildcards; `start` and
    `stop` (datetime or ISO text, UTC) bound the observation time, half-open [start, stop), falling back to the UTC day for
    names without a time."""
    root = _root(root)
    clauses, values = ["kind=?"], [kind]
    for column, value in (("spacecraft", spacecraft), ("instrument", instrument), ("stream", stream), ("release", release),
                          ("provider", provider), ("status", status), ("name", name)):
        if value is not None:
            clauses.append(f"{column}=?")
            values.append(value)
    if observation is not None:
        clauses.append("observation LIKE ?")
        values.append(observation)
    if member_of is not None:
        clauses.append("(sha256 IN (SELECT sha256 FROM sets WHERE name=? AND sha256 IS NOT NULL)"
                       " OR path IN (SELECT path FROM sets WHERE name=? AND path IS NOT NULL))")
        values += [member_of, member_of]
    for bound, op, day_op in ((start, ">=", ">="), (stop, "<", "<=")):
        if bound is None:
            continue
        moment = datetime.fromisoformat(str(bound)) if not isinstance(bound, datetime) else bound
        moment = moment if moment.tzinfo else moment.replace(tzinfo=UTC)
        clauses.append(f"(CASE WHEN observed IS NOT NULL THEN observed {op} ? ELSE day {day_op} ? END)")
        values += [moment.timestamp(), moment.astimezone(UTC).date().isoformat()]
    query = f"SELECT * FROM files WHERE {' AND '.join(clauses)} ORDER BY COALESCE(observed, 0), day, path"
    if limit:
        query += f" LIMIT {int(limit)}"
    with closing(sqlite3.connect((db_path or database(root)).as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute(query, values)]


def add_to_set(name: str, members, root: Path | None = None, db_path: Path | None = None, note: str | None = None) -> int:
    """Record the members of a set: (original path, SHA-256 or None, catalogue path or None) triples."""
    rows = [(name, original, sha256, path, note) for original, sha256, path in members]
    with closing(connect(db_path or database(_root(root)))) as db, db:
        db.executemany("INSERT OR REPLACE INTO sets VALUES (?, ?, ?, ?, ?)", rows)
    return len(rows)


def held(names, root: Path | None = None, db_path: Path | None = None) -> set[str]:
    """The given file names that the archive holds as current observation files."""
    root = _root(root)
    names = list(names)
    found: set[str] = set()
    with closing(sqlite3.connect((db_path or database(root)).as_uri() + "?mode=ro", uri=True)) as db:
        for index in range(0, len(names), 900):
            chunk = names[index:index + 900]
            found |= {name for (name,) in db.execute(
                f"SELECT name FROM files WHERE kind='observation' AND status='current' AND name IN ({','.join('?' * len(chunk))})",
                chunk)}
    return found


HEADER_TIME = {"HMI": "hmi", "MDI": "hmi", "AIA": "aia"}  # names without a time (JSOC) or with only the slot (AIA synoptic)
FITS_SUFFIXES = (".fits", ".fts", ".fit", ".fz", ".fits.gz", ".fts.gz")


def disk_gate(*, clock=datetime.now, mutex_busy=None, queue=None, monotonic=time.monotonic, sleep=time.sleep):
    """Return a gate for the local report window and E3, optionally sampling the disk queue for watch enrichment."""
    if mutex_busy is None:
        from .locking import d_drive_mutex_exists

        mutex_busy = d_drive_mutex_exists
    next_sample = 0.0
    queue_busy = False

    def blocked():
        # E3 uses the existence of the named object as its lock. Probing leaves the name
        # available for E3 to create. An admitted folder or file can overlap E3 or :55 until its next check.
        return not REPORT_OPEN_MINUTE <= clock().minute < REPORT_CLOSE_MINUTE or mutex_busy()

    def allow():
        nonlocal next_sample, queue_busy
        if blocked():
            return False
        if queue is not None and monotonic() >= next_sample:
            for index in range(3):
                if index:
                    sleep(2)
                    if blocked():
                        return False
                length = queue()
                if blocked():
                    return False
                queue_busy = length is not None and length > 2
                if queue_busy:
                    break
            next_sample = monotonic() + 20
        return not queue_busy

    return allow


def _allow_sync_start(gate, previous_seconds, progress, *, clock, interval=DEFAULT_WATCH_INTERVAL):
    if not gate():
        progress("raw catalogue sync deferred by disk gate")
        return False
    now = clock()
    remaining = (now.replace(minute=REPORT_CLOSE_MINUTE, second=0, microsecond=0) - now).total_seconds()
    estimated = previous_seconds * SYNC_MARGIN
    required = min(estimated, SYNC_WINDOW_SECONDS - interval)
    if remaining <= required:
        progress(f"raw catalogue sync deferred: {remaining:.1f} s until :55, needs more than {required:.1f} s")
        return False
    if estimated > required:
        progress(f"warning: raw catalogue sync budget {estimated:.1f} s exceeds the start window; capped at {required:.1f} s")
    return True


def fill_times(root: Path | None = None, db_path: Path | None = None, *, prefix: str | None = None, progress=print) -> dict:
    """Observation times from the FITS header of current observation files that have none (JSOC and MDI records, cubes, other
    instruments whose names carry no time). Rows that stay without one are returned in `missing` (path, reason)."""
    from .fits_time import native_time

    root = _root(root)
    filled, missing = 0, []
    with closing(connect(db_path or database(root))) as db:
        where, values = ("AND path GLOB ? ", (prefix + "*",)) if prefix else ("", ())
        rows = db.execute("SELECT path, instrument FROM files WHERE kind='observation' AND status='current' AND observed IS NULL "
                          f"{where}ORDER BY path", values).fetchall()
        for relative, instrument in rows:
            if not relative.lower().endswith(FITS_SUFFIXES):
                missing.append((relative, "not FITS: the provider file is a series with its own time column"))
                continue
            try:
                observed = native_time(root / relative, HEADER_TIME.get(instrument, "other"))[0].timestamp()
            except Exception as exc:  # noqa: BLE001  each one is reported
                missing.append((relative, f"{type(exc).__name__}: {exc}"[:200]))
                continue
            with db:
                db.execute("UPDATE files SET observed=? WHERE path=?", (observed, relative))
            filled += 1
    progress(f"times filled {filled}, still missing {len(missing)}")
    return {"filled": filled, "missing": missing}


def enrich(root: Path | None = None, db_path: Path | None = None, limit: int = 300, gate=None, progress=print, *,
           prefix: str | None = None, max_rate_mb: float | None = 50) -> dict:
    """Fill the SHA-256 of up to `limit` current observation files that have none, NRT first and newest first, and for HMI
    and AIA the actual observation time from the FITS header (phomap.native_observations.native_time, the time the receipts
    record). `gate` runs before each file. Returning False ends the pass with `deferred=True`. Gates returning None
    still allow the file."""
    from .files import sha256_file
    from .fits_time import native_time

    root = _root(root)
    done = failed = 0
    deferred = False
    with closing(connect(db_path or database(root))) as db:
        # `prefix` keeps one archive top (one drive): f-raw/ is E:, f-nrt/ is F:, anything else is D:.
        where, values = ("AND path GLOB ? ", (prefix + "*",)) if prefix else ("", ())
        rows = db.execute("SELECT path, instrument FROM files WHERE kind='observation' AND status='current' AND sha256 IS NULL "
                          f"{where}ORDER BY stream='nrt' DESC, COALESCE(observed, 0) DESC, day DESC LIMIT ?",
                          (*values, int(limit) if limit else -1)).fetchall()
        for relative, instrument in rows:
            if gate is not None and gate() is False:
                progress("enrich deferred by disk gate")
                deferred = True
                break
            path = root / relative
            try:
                digest = sha256_file(path, max_rate_mb=max_rate_mb)
                observed = None
                if instrument in HEADER_TIME:
                    try:  # a file without an observation time (phasemaps cubes) still gets its SHA-256
                        observed = native_time(path, HEADER_TIME[instrument])[0].timestamp()
                    except Exception as exc:  # noqa: BLE001  e.g. non-standard cards (OSCNMEAN = nan, 2011 AIA)
                        progress(f"enrich {relative}: no header time ({type(exc).__name__}: {exc})")
            except Exception as exc:  # noqa: BLE001  an unreadable file is left for the next pass and reported
                failed += 1
                progress(f"enrich {relative}: {type(exc).__name__}: {exc}")
                continue
            with db:
                if observed is None:
                    db.execute("UPDATE files SET sha256=? WHERE path=?", (digest, relative))
                else:
                    db.execute("UPDATE files SET sha256=?, observed=? WHERE path=?", (digest, observed, relative))
            done += 1
        left = db.execute("SELECT COUNT(*) FROM files WHERE kind='observation' AND status='current' AND sha256 IS NULL").fetchone()[0]
    result = {"enriched": done, "failed": failed, "left": left}
    if deferred:
        result["deferred"] = True
    return result


def names(instrument: str, stream: str = "nrt", root: Path | None = None, db_path: Path | None = None) -> set[str]:
    """Names of the current observation files of one instrument and stream: what a collector already holds."""
    root = _root(root)
    with closing(sqlite3.connect((db_path or database(root)).as_uri() + "?mode=ro", uri=True)) as db:
        return {name for (name,) in db.execute(
            "SELECT name FROM files WHERE kind='observation' AND status='current' AND instrument=? AND stream=?",
            (instrument, stream))}


def under(prefix: str, root: Path | None = None, db_path: Path | None = None) -> list[Path]:
    """Absolute paths of the current observation files whose archive path starts with `prefix` (e.g. 'map/'), from the
    catalogue instead of a folder walk."""
    root = _root(root)
    with closing(sqlite3.connect((db_path or database(root)).as_uri() + "?mode=ro", uri=True)) as db:
        return [root / path for (path,) in db.execute(
            "SELECT path FROM files WHERE kind='observation' AND status='current' AND path LIKE ? ESCAPE '!'",
            (prefix.replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%",))]


PERIODS = {"year": 4, "month": 7}  # leading characters of the file's UTC day (YYYY-MM-DD) that name the period


def stats(root: Path | None = None, db_path: Path | None = None, by: str | None = None) -> list[dict]:
    """Files and bytes per product, and per UTC year or month of the file's day when `by` is 'year' or 'month'."""
    root = _root(root)
    period = f", substr(day, 1, {PERIODS[by]}) period" if by else ""
    groups = ",".join(str(column) for column in range(1, 9 if by else 8))
    with closing(sqlite3.connect((db_path or database(root)).as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute(
            f"SELECT spacecraft, instrument, observation, stream, release, status, kind{period}, COUNT(*) files, "
            f"SUM(bytes) bytes, MIN(day) first, MAX(day) last FROM files GROUP BY {groups} ORDER BY {groups}")]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["sync", "watch", "enrich", "find", "stats"])
    parser.add_argument("--interval", type=int, default=DEFAULT_WATCH_INTERVAL, help="watch: seconds between syncs")
    parser.add_argument("--enrich", type=int, default=300, help="watch, enrich: files per pass to give a SHA-256 (and header time)")
    parser.add_argument("--root", type=Path, default=ARCHIVE)
    parser.add_argument("--prefix", help="enrich: only catalogue paths under this prefix (f-raw/ E:, f-nrt/ F:), all of them")
    for option in ("spacecraft", "instrument", "observation", "stream", "release", "provider", "name", "start", "stop"):
        parser.add_argument(f"--{option}")
    parser.add_argument("--status", default="current", help="current, superseded, or 'any'")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--paths", action="store_true", help="find: print absolute paths only")
    parser.add_argument("--by", choices=sorted(PERIODS), help="stats: also group by UTC year or month of the file day")
    args = parser.parse_args()
    clock = datetime.now
    if args.command in {"sync", "enrich"}:
        gate = disk_gate(clock=clock)
        if args.command == "sync":
            result = (sync(args.root, gate=gate) if _allow_sync_start(gate, DEFAULT_SYNC_SECONDS, print, clock=clock)
                      else {"deferred": True})
        elif args.prefix is None and not gate():
            result = {"deferred": True}
        elif args.prefix is not None:  # stabilization (user, 2026-12-10): one drive, every file, no disk gate or rate cap
            result = enrich(args.root, limit=0, prefix=args.prefix, max_rate_mb=None,
                            progress=lambda line: print(line, flush=True))
        else:
            result = enrich(args.root, limit=args.enrich, gate=gate)
        print(json.dumps(result))
        if result.get("deferred") or result.get("interrupted"):
            raise SystemExit(75)
    elif args.command == "watch":
        # The supervised service (scripts/keep-nrt-running.ps1 -Service raw-catalog): sync, rewrite the overview page data.
        from rawarchive.apply import disk_queue

        from .fits_catalog import index_headers
        from .raw_overview import survey, write

        gate = disk_gate(clock=clock)
        allow_enrich = disk_gate(clock=clock, queue=lambda: disk_queue("D:"))
        interval = min(args.interval, SYNC_WINDOW_SECONDS - 1)
        previous_seconds = DEFAULT_SYNC_SECONDS
        pending_tops = list(TOPS)
        sweep_seconds = 0.0

        def say(line):
            print(datetime.now(UTC).isoformat(timespec="seconds"), line, flush=True)

        while True:
            try:
                if _allow_sync_start(gate, previous_seconds, say, clock=clock, interval=interval):
                    started = time.monotonic()
                    report = survey(args.root, progress=say, sync_gate=gate, pending_tops=pending_tops)
                    sweep_seconds += time.monotonic() - started
                    if not report.get("interrupted"):
                        if gate():
                            write(report)
                            previous_seconds = sweep_seconds
                            pending_tops = list(TOPS)
                            sweep_seconds = 0.0
                            if gate():
                                # The viewer and dedupe use these SHA-256 and header times.
                                say(f"daily FITS headers: {index_headers(args.root, limit=args.enrich, gate=allow_enrich)}")
                                say(f"enrich: {enrich(args.root, limit=args.enrich, gate=allow_enrich, progress=say)}")
                            else:
                                say("enrich deferred by disk gate")
                        else:
                            say("raw overview publication interrupted by disk gate")
            except (OSError, sqlite3.Error) as exc:
                say(f"cycle failed: {type(exc).__name__}: {exc}")
            time.sleep(interval)
    elif args.command == "stats":
        for row in stats(args.root, by=args.by):
            print(json.dumps(row, ensure_ascii=False))
    else:
        rows = find(args.root, spacecraft=args.spacecraft, instrument=args.instrument, observation=args.observation,
                    stream=args.stream, release=args.release, provider=args.provider, name=args.name, start=args.start,
                    stop=args.stop, status=None if args.status == "any" else args.status, limit=args.limit)
        for row in rows:
            print(str(args.root / row["path"]) if args.paths else json.dumps(row, ensure_ascii=False))


if __name__ == "__main__":
    main()
