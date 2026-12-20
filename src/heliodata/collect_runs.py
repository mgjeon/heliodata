"""Short-lived progress for the Paseo panel. Never used to decide what to fetch."""
from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlsplit

from .nrt_queue_metrics import read_snapshot

HISTORY = 3600
DB_NAME = "collect-runs.sqlite3"


def label(args):
    """Do not expose full URLs, query parameters, or the process command line."""
    if args.what == "images":
        return f"{args.instrument.upper()} · {args.quantity}"
    if args.what == "product":
        return args.name
    if args.what == "aia-pointing":
        return "aia.master_pointing3h"
    if args.what == "jsoc":
        names = [item.partition("[")[0] for item in args.recordset]
    else:
        names = [urlsplit(url).hostname or "files" for url in args.url]
    return ", ".join(dict.fromkeys(names))[:120]


def counts(tally):
    return {key: tally[key] for key in ("files", "held", "nofile", "failed", "left")} | {
        "errors": len(tally.get("listing_errors", {}))
    }


@contextmanager
def track(folder: Path, path: Path, args, scope: str, parts: int):
    """One ID per invocation, even for two callers waiting to fetch the exact same request."""
    if args.plan:
        yield lambda *a, **kw: None
        return

    started = time.time()
    run = dict(id=uuid.uuid4().hex, project=args.by, request=scope, label=label(args),
               pid=os.getpid(), started=started, parts=parts)
    database = folder / DB_NAME
    last = 0.0

    def update(phase, *, final=False, **fields):
        nonlocal last
        now = time.time()
        if phase == "listing" and run.get("phase") == phase and now - last < 2:
            return
        last = now
        run.update(fields, phase=phase)
        if final:
            run.pop("scopes", None)
            if "counts" not in fields:
                run.pop("counts", None)  # The initial plan is not a final tally after interruption.
            run["ended"] = now
        try:
            folder.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(database, timeout=1)) as db, db:
                if phase == "waiting":
                    db.execute("CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, listing TEXT, ended REAL, data TEXT)")
                    db.execute("DELETE FROM runs WHERE ended < ?", (now - HISTORY,))
                db.execute("INSERT OR REPLACE INTO runs VALUES (?,?,?,?)",
                           (run["id"], str(path), run.get("ended"), json.dumps(run)))
        except (OSError, sqlite3.Error):
            logging.getLogger(__name__).warning("Cannot update collection progress", exc_info=True)

    update("waiting")
    try:
        yield update
    except (KeyboardInterrupt, SystemExit):
        update("stopped", final=True)
        raise
    except Exception:
        update("error", final=True)
        raise


def remaining_seconds(path, scopes, started, now, left):
    """Estimate from recent completions of this invocation, excluding pre-existing holdings."""
    if not left:
        return None
    marks = ",".join("?" * len(scopes))
    with read_snapshot(path, timeout=2) as db:
        count, first, last = db.execute(
            f"SELECT count(*), min(updated), max(updated) FROM items WHERE scope IN ({marks}) "
            "AND state IN ('downloaded','nofile') AND updated BETWEEN ? AND ?",
            (*scopes, max(started, now - 900), now),
        ).fetchone()
    if count < 2 or last - first < 10 or now - last > 300:
        return None
    return round(left * (now - first) / (count - 1))


def recent(folder: Path, path: Path, now: float):
    from .collect import tally
    from .nrt_dashboard import alive

    database = folder / DB_NAME
    if not database.is_file():
        return []
    with read_snapshot(database, timeout=1) as db:
        rows = db.execute("SELECT data FROM runs WHERE listing=? AND (ended IS NULL OR ended>=?)",
                          (str(path), now - HISTORY)).fetchall()
    runs = []
    for (data,) in rows:
        run = json.loads(data)
        scopes = run.pop("scopes", None)
        pid = run.pop("pid")
        if not run.get("ended"):
            if not alive(pid, run["started"]):
                continue
            if scopes:
                run["counts"] = counts(tally(path, scopes, timeout=2))
                run["remaining_seconds"] = remaining_seconds(path, scopes, run["started"], now, run["counts"]["left"])
        runs.append(run)

    def order(run):
        if "ended" in run:
            return (2, -run["ended"])
        return (1 if run["phase"] == "waiting" else 0, run["started"])

    return sorted(runs, key=order)
