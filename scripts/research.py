"""HELIODATA research panel. Read local reports and SQLite snapshots only."""

import argparse
import json
import logging
import os
import shutil
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import nrt_status_report as report

from heliodata import nrt_dashboard, on_demand, raw_catalog, raw_watch
from heliodata.nrt_queue import queue_path
from heliodata.nrt_queue_metrics import read_snapshot
from heliodata.roots import roots

HERE = Path(__file__).resolve().parent
ASSETS = {"/": ("research.html", "text/html"), "/panel.js": ("panel.js", "text/javascript"),
          "/panel.css": ("panel.css", "text/css")}


def listing_reason(message):
    if "soar.esac.esa.int/downtime_page.html" in message:
        return "SOAR 점검 페이지로 연결"
    if "not in approvals.toml" in message:
        return "승인 목록 밖 주소로 연결"
    return "목록 조회 오류"


def phi_providers(root, now, active):
    """Compare the two listings independently. A successful empty day is still a valid response."""
    providers = {name: dict(state="미확인", at=None) for name in ("SOAR", "MPS")}
    if not active:
        return providers
    try:
        with read_snapshot(queue_path(root), timeout=2) as db:
            rows = db.execute("""
                SELECT scope, listed, error FROM scopes
                WHERE product='PHI' AND listed>=? ORDER BY listed DESC
            """, (now - 900,)).fetchall()
    except (OSError, sqlite3.Error):
        return providers
    for name, provider in providers.items():
        checks = [(stamp, error) for scope, stamp, error in rows if scope.startswith(name.lower() + "-")]
        if not checks:
            continue
        # The worker sleeps 300 s between passes. Include errors from other days of this pass.
        latest = checks[0][0]
        batch = [error for stamp, error in checks if latest - stamp < 300]
        failures = [error for error in batch if error is not None]
        provider.update(at=latest, state="정상")
        if failures:
            provider.update(state="비정상" if len(failures) == len(batch) else "일부 오류",
                            reason=listing_reason(failures[0]))
    return providers


def nrt(root, now):
    value = report.collect_snapshot(root, now, include_jsoc=False)
    # Match the report's error filtering. Only send a short category, never raw URLs.
    statuses = nrt_dashboard.collector_statuses(root)
    specs = {key: (priority, source, channel) for key, _, priority, source, channel, _ in nrt_dashboard.SPECS}
    for row in value["rows"]:
        key = row["id"]
        priority, source, channel = specs[key]
        row["collector"] = priority
        if key == "so-phi":
            row["providers"] = phi_providers(root, now, row["active"])
        if row["state"] != "오류":
            continue
        status = statuses.get(key, statuses.get(priority)) or {}
        errors = nrt_dashboard.product_errors(priority, source, channel, status.get("errors", []))
        for error in reversed(nrt_dashboard.lasting_errors(errors, now)):
            message = str(error.get("error", ""))
            if error.get("stage") == "listing":
                if key == "so-phi" and str(error.get("scope", "")).startswith(("soar-", "mps-")):
                    continue  # Historical errors in the worker log must not override fresh listings.
                row["reason"] = listing_reason(message)
            elif "not in approvals.toml" in message:
                row["reason"] = "승인 목록 밖 주소로 연결"
            else:
                row["reason"] = "수집 오류"
            break
    return value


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


def drives():
    """Disk space is volume-wide, independent of the availability of the catalogue on E:."""
    rows = []
    for folder, _ in raw_watch.ROOTS:
        try:
            total, used, free = shutil.disk_usage(folder)
        except OSError:
            total = used = free = None
        rows.append(dict(drive=folder.drive, total=total, used=used, free=free))
    return rows


def file_counts(raw):
    # Count indexed paths once, without walking D: or following its junctions.
    with read_snapshot(raw_catalog.database(raw), timeout=2) as db:
        total = db.execute("SELECT count(*) FROM files").fetchone()[0]
        counts = {folder.drive: db.execute("SELECT count(*) FROM files WHERE path GLOB ?", (prefix + "*",)).fetchone()[0]
                  for folder, prefix in raw_watch.ROOTS if prefix}
        counts[raw_catalog.ARCHIVE.drive] = total - sum(counts.values())
    return counts


def snapshot():
    now = time.time()
    raw = roots().raw
    root = roots().collection("nrt")
    value = {"at": now, "drives": drives()}
    for name, read, args in (("nrt", nrt, (root, now)),
                             ("projects", projects, (raw,)), ("counts", file_counts, (raw,))):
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
