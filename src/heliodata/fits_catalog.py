"""Incremental FITS header index inside the canonical raw catalogue."""
import argparse
import csv
import json
import sqlite3
import sys
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from .raw_catalog import database, disk_gate
from .roots import roots


DAILY = "mrdailysynframe_720s_nrt"
SCHEMA = """
CREATE TABLE IF NOT EXISTS fits_headers (
    path TEXT PRIMARY KEY, bytes INTEGER NOT NULL, mtime REAL NOT NULL, image_hdu INTEGER,
    headers_json TEXT NOT NULL, t_obs_utc REAL, t_rec_utc REAL, date_raw TEXT,
    drms_id TEXT, recnum INTEGER, issue TEXT
);
CREATE INDEX IF NOT EXISTS fits_headers_obs ON fits_headers(t_obs_utc);
CREATE VIEW IF NOT EXISTS current_fits_headers AS
SELECT h.* FROM fits_headers h JOIN files f
ON f.path=h.path AND f.bytes=h.bytes AND f.mtime=h.mtime
WHERE f.kind='observation' AND f.status='current' AND f.variant=0;
CREATE TRIGGER IF NOT EXISTS remove_fits_header AFTER DELETE ON files
BEGIN DELETE FROM fits_headers WHERE path=OLD.path; END;
CREATE TRIGGER IF NOT EXISTS restore_daily_header_time AFTER INSERT ON files
WHEN NEW.instrument='HMI map' AND NEW.observation='mrdailysynframe_720s_nrt'
AND EXISTS (SELECT 1 FROM fits_headers h WHERE h.path=NEW.path AND h.bytes=NEW.bytes AND h.mtime=NEW.mtime)
BEGIN UPDATE files SET observed=(SELECT t_obs_utc FROM fits_headers WHERE path=NEW.path) WHERE path=NEW.path; END;
"""
DAILY_FILTER = ("f.instrument='HMI map' AND f.spacecraft='SDO' AND f.stream='nrt' "
                "AND f.observation='mrdailysynframe_720s_nrt' AND f.status='current' "
                "AND f.kind='observation' AND f.variant=0")


def jsoc_epoch(value):
    from .jsoc import _parse_jsoc_tai_utc

    parsed = _parse_jsoc_tai_utc(str(value or ""))
    return parsed.timestamp() if parsed else None


def read_file(path, daily):
    from astropy.io import fits

    with fits.open(path, memmap=True, disable_image_compression=True) as hdus:
        headers = [hdu.header for hdu in hdus]  # Access headers only, including physical compressed extensions.
    cards = json.dumps([h.tostring(sep="\n", padding=False) for h in headers], ensure_ascii=True)
    images = [(i, h) for i, h in enumerate(headers) if h.get("ZIMAGE") or
              (h.get("NAXIS") == 2 and h.get("XTENSION", "IMAGE").strip() == "IMAGE")]
    if len(images) != 1:
        return (None, cards, None, None, None, None, None, f"expected one image HDU, found {len(images)}")
    index, header = images[0]
    # An extension may inherit JSOC metadata from the primary header.
    def keyword(key):
        return header.get(key, headers[0].get(key))

    obs, rec = jsoc_epoch(keyword("T_OBS")), jsoc_epoch(keyword("T_REC"))
    drms, recnum = keyword("DRMS_ID"), keyword("RECNUM")
    issues = []
    if daily and obs is None:
        issues.append("missing/invalid T_OBS")
    if daily and rec is None:
        issues.append("missing/invalid T_REC")
    if daily and (str(drms).lower() != f"hmi.{DAILY}:{recnum}:data" or
                  path.name.lower() != f"hmi.{DAILY}.{recnum}.data.fits"):
        issues.append("unverified DRMS identity")
    return (index, cards, obs, rec, keyword("DATE"), drms, recnum, "; ".join(issues) or None)


def index_headers(root, *, gate=None, limit=None, relative_path=None):
    """Read only new/replaced files; commit per file, rechecking the catalogue identity before publication."""
    result = dict(indexed=0, issues=0, unreadable=0, changed=0, deferred=False)
    if gate and not gate():
        return result | {"deferred": True}
    with closing(sqlite3.connect(database(root).resolve().as_uri() + "?mode=rw", uri=True, timeout=30)) as db:
        db.executescript(SCHEMA)
        condition, params = DAILY_FILTER, []
        if relative_path is not None:
            relative = Path(relative_path)
            if relative.is_absolute() or relative.drive or ".." in relative.parts:
                raise ValueError("Expected an archive-relative catalogue path")
            condition = "f.path=? AND f.kind='observation' AND f.status='current' AND f.variant=0"
            params.append(relative.as_posix())
            if not db.execute("SELECT 1 FROM files f WHERE " + condition, params).fetchone():
                raise ValueError(f"No current observation at {relative}")
        pending = db.execute("SELECT f.path,f.bytes,f.mtime,(" + DAILY_FILTER + ") FROM files f LEFT JOIN fits_headers h "
                             "ON h.path=f.path AND h.bytes=f.bytes AND h.mtime=f.mtime WHERE " + condition +
                             " AND h.path IS NULL ORDER BY f.path LIMIT ?", (*params, -1 if limit is None else limit)).fetchall()
        for relative, size, mtime, daily in pending:
            if gate and not gate():
                result["deferred"] = True
                break
            path = root / relative
            try:
                before = path.stat()
                if (before.st_size, before.st_mtime) != (size, mtime):
                    result["changed"] += 1
                    continue
                row = read_file(path, daily)
                after = path.stat()
            except (OSError, ValueError) as exc:
                print(f"{relative}: {exc}", file=sys.stderr)
                result["unreadable"] += 1
                continue
            if (after.st_size, after.st_mtime_ns) != (size, before.st_mtime_ns):
                result["changed"] += 1
                continue
            with db:
                saved = db.execute("INSERT OR REPLACE INTO fits_headers"
                                   "(path,bytes,mtime,image_hdu,headers_json,t_obs_utc,t_rec_utc,date_raw,"
                                   "drms_id,recnum,issue) SELECT ?,?,?,?,?,?,?,?,?,?,? "
                                   "WHERE EXISTS (SELECT 1 FROM files WHERE path=? AND bytes=? AND mtime=?)",
                                   (relative, size, mtime, *row, relative, size, mtime)).rowcount
                if saved and daily:
                    db.execute("UPDATE files SET observed=? WHERE path=?", (row[2], relative))
            result["indexed"] += saved
            result["changed"] += 1 - saved
            result["issues"] += int(bool(saved and row[-1]))
    return result


def utc(epoch):
    return datetime.fromtimestamp(epoch, UTC).isoformat() if epoch is not None else None


def daily_times(db):
    """Include unindexed files in holdings and return no substitute clock for them."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='view' AND name='current_fits_headers'").fetchone():
        return db.execute("SELECT NULL,NULL,NULL,NULL FROM files f WHERE " + DAILY_FILTER).fetchall()
    return db.execute("SELECT h.t_obs_utc,h.t_rec_utc,h.image_hdu,h.issue FROM files f "
                      "LEFT JOIN current_fits_headers h ON f.path=h.path WHERE " + DAILY_FILTER).fetchall()


def export_daily(root, stream):
    with closing(sqlite3.connect(database(root).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        out = csv.writer(stream, delimiter="\t", lineterminator="\n")
        out.writerow(("path", "image_hdu", "T_OBS_UTC", "T_REC_UTC", "DATE", "DRMS_ID", "RECNUM", "issue"))
        for path, hdu, obs, rec, date, drms, num, issue in db.execute(
                "SELECT f.path,h.image_hdu,h.t_obs_utc,h.t_rec_utc,h.date_raw,h.drms_id,h.recnum,"
                "CASE WHEN h.path IS NULL THEN 'not indexed' ELSE h.issue END FROM files f LEFT JOIN "
                "current_fits_headers h ON f.path=h.path WHERE " + DAILY_FILTER + " ORDER BY f.path"):
            out.writerow((path, hdu, utc(obs), utc(rec), date, drms, num, issue))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("index", "list", "show"))
    parser.add_argument("--root", type=Path)
    parser.add_argument("--path", help="index/show: one exact archive-relative path")
    args = parser.parse_args()
    root = args.root or roots().raw
    if args.command == "list":
        export_daily(root, sys.stdout)
    elif args.command == "show":
        if not args.path:
            parser.error("show requires --path")
        with closing(sqlite3.connect(database(root).resolve().as_uri() + "?mode=ro", uri=True)) as db:
            row = db.execute("SELECT headers_json FROM current_fits_headers WHERE path=?",
                             (Path(args.path).as_posix(),)).fetchone()
        if row is None:
            parser.exit(1, "No current header for this path\n")
        for i, cards in enumerate(json.loads(row[0])):
            print(f"HDU {i}\n{cards}")
    else:
        result = index_headers(root, gate=disk_gate(), relative_path=args.path)
        print(json.dumps(result))
        raise SystemExit(75 if result["deferred"] else int(bool(result["unreadable"] or result["changed"])))
