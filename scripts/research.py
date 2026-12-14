"""HELIODATA research panel. Read local reports and SQLite snapshots only."""

import argparse
import json
import logging
import os
import sqlite3
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import nrt_status_report as report

from heliodata import nrt_dashboard, on_demand, raw_catalog, raw_overview
from heliodata.nrt_queue_metrics import read_snapshot
from heliodata.roots import roots

HERE = Path(__file__).resolve().parent
ASSETS = {"/": ("research.html", "text/html"), "/panel.js": ("panel.js", "text/javascript"),
          "/panel.css": ("panel.css", "text/css")}


def nrt(root, now):
    value = report.collect_snapshot(root, now, include_jsoc=False)
    # Match the report's error filtering. Only send a short category, never raw URLs.
    statuses = nrt_dashboard.collector_statuses(root)
    specs = {key: (priority, source, channel) for key, _, priority, source, channel, _ in nrt_dashboard.SPECS}
    for row in value["rows"]:
        key = row["id"]
        priority, source, channel = specs[key]
        row["collector"] = priority
        if row["state"] != "오류":
            continue
        status = statuses.get(key, statuses.get(priority)) or {}
        errors = nrt_dashboard.product_errors(priority, source, channel, status.get("errors", []))
        for error in reversed(nrt_dashboard.lasting_errors(errors, now)):
            message = str(error.get("error", ""))
            if "soar.esac.esa.int/downtime_page.html" in message:
                row["reason"] = "SOAR 점검 페이지로 연결"
            elif "not in approvals.toml" in message:
                row["reason"] = "승인 목록 밖 주소로 연결"
            else:
                row["reason"] = "목록 조회 오류" if error.get("stage") == "listing" else "수집 오류"
            break
    return value


def history(root, now):
    """One count per hourly report, leaving gaps rather than shifting the time axis."""
    path = root / "manifests/operations/status-reports/nrt-status.jsonl"
    hours = {hour: None for hour in range(int(now // 3600) - 23, int(now // 3600) + 1)}
    with path.open("rb") as log:
        # Only read the tail, even when the hourly log spans years.
        log.seek(max(0, log.seek(0, os.SEEK_END) - 512 * 1024))
        for line in log:
            try:
                value = json.loads(line)
                hour = int(datetime.fromisoformat(value["utc"]).timestamp() // 3600)
                if hour in hours and value["rows"]:
                    hours[hour] = sum(r["recent_downloads"] for r in value["rows"])
            except (ValueError, KeyError, TypeError):
                continue  # A truncated first line or a report still being appended.
    return [{"at": h * 3600, "count": count} for h, count in hours.items()]


def projects(raw):
    """Current association only. collect.store can reassign an item to a later scope."""
    groups = {}
    order = {"phomap": 0, "merona": 1, "aisfm-next": 2}

    def project(scope):
        name = scope.split(":")[1]
        return groups.setdefault(name, dict(name=name, errors=0, items={}, checked=checked))

    with read_snapshot(on_demand.database(raw), timeout=2) as db:
        # Different provider paths can share a filename. Report matches separately, never mark them held.
        try:
            db.execute("ATTACH DATABASE ? AS catalog", (raw_catalog.database(raw).as_uri() + "?mode=ro",))
            db.execute("SELECT name, status FROM catalog.files LIMIT 0")
            checked = True
        except sqlite3.Error:
            checked = False
        match = """sum(CASE WHEN held=0 AND state!='nofile' THEN EXISTS (
            SELECT 1 FROM catalog.files f WHERE f.name=items.name AND f.status='current'
        ) ELSE 0 END)""" if checked else "0"
        for (scope,) in db.execute("SELECT scope FROM scopes WHERE scope GLOB 'collect:*:*' AND error IS NOT NULL"):
            project(scope)["errors"] += 1
        for scope, key, total, held, missing, failed, updated, matched in db.execute(f"""
                SELECT scope, key, count(*), sum(held),
                       sum(held=0 AND state='nofile'), sum(held=0 AND state='failed'), max(updated), {match}
                FROM items WHERE scope GLOB 'collect:*:*' GROUP BY scope, key ORDER BY max(updated) DESC"""):
            if key.startswith("files:"):
                key = key.split(":")[1]  # combine paths at the same host
            items = project(scope)["items"]
            row = items.setdefault(key, dict(name=key, total=0, held=0, missing=0, failed=0, updated=updated, matched=0))
            row["matched"] += matched
            row["total"] += total
            row["held"] += held
            row["missing"] += missing
            row["failed"] += failed
    for group in groups.values():
        group["items"] = list(group["items"].values())
    return sorted(groups.values(), key=lambda g: (order.get(g["name"].lower(), len(order)), g["name"].lower()))


def catalog(raw):
    # raw_watch already computes the expensive totals hourly, including earlier observations.
    data = json.loads((raw / raw_overview.OUTPUT).read_text(encoding="utf-8"))
    earlier = data["before_first_day"]
    with read_snapshot(raw_catalog.database(raw), timeout=2) as db:
        beat = db.execute("SELECT value FROM watch_state WHERE key='heartbeat'").fetchone()
        recent = [dict(path=path, observed=observed, registered=registered, size=size)
                  for path, observed, registered, size in db.execute(
                      "SELECT path, observed, registered, bytes FROM files ORDER BY rowid DESC LIMIT 8")]
    return dict(utc=data["written_utc"], files=data["files"] + earlier["files"],
                size=data["bytes"] + earlier["bytes"], heartbeat=beat and beat[0], recent=recent,
                unfinished=len(data["issues"]["unfinished"]))


def notes():
    text = (HERE.parent / "docs/STABILITY.md").read_text(encoding="utf-8")
    lines = text.split("## 확인 기록\n", 1)[1].splitlines()
    return [line[2:] for line in reversed(lines) if line.startswith("- 20")]


def snapshot():
    now = time.time()
    raw = roots().raw
    root = roots().collection("nrt")
    value = {"at": now}
    for name, read, args in (("nrt", nrt, (root, now)), ("history", history, (root, now)),
                             ("projects", projects, (raw,)), ("catalog", catalog, (raw,)), ("notes", notes, ())):
        try:
            value[name] = read(*args)
        except (OSError, sqlite3.Error, ValueError, LookupError, TypeError):
            logging.getLogger(__name__).exception("Cannot read %s", name)
            value[name] = None
    return value


class Panel(ThreadingHTTPServer):
    def __init__(self, port):
        super().__init__(("127.0.0.1", port), Handler)
        self.lock = threading.Lock()
        self.expires = 0

    def status(self):
        with self.lock:
            if time.monotonic() >= self.expires:
                self.data = json.dumps(snapshot(), ensure_ascii=False, allow_nan=False).encode()
                self.expires = time.monotonic() + 10
            return self.data


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        host = self.headers.get("Host", "").split(":")[0].lower()
        if host not in ("localhost", "127.0.0.1") and not host.endswith(".localhost"):
            return self.send_error(403)
        path = urlsplit(self.path).path
        if path == "/status.json":
            content, mime = self.server.status(), "application/json"
        elif path in ASSETS:
            asset, mime = ASSETS[path]
            content = (HERE / asset).read_bytes()
        else:
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", "default-src 'self'; img-src data:; object-src 'none'; "
                         "base-uri 'none'; frame-ancestors 'none'")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(content)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=os.environ.get("PASEO_PORT", "8765"))
    with Panel(parser.parse_args().port) as server:
        print(f"http://127.0.0.1:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
