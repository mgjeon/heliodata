import json
import sqlite3
import threading
from contextlib import closing
from datetime import UTC, datetime
from http.client import HTTPConnection
from pathlib import Path

import pytest


@pytest.fixture
def panel(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "scripts"))
    import research

    return research


def test_nrt_explains_listing_error_even_when_queue_is_complete(panel, tmp_path, monkeypatch):
    now = 100000
    row = dict(id="so-phi", state="오류", active=True, done=10, listed=10, failed=0)
    monkeypatch.setattr(panel.report, "collect_snapshot", lambda root, stamp, include_jsoc: {"rows": [row]})
    error = dict(at=datetime.fromtimestamp(now, UTC).isoformat(), stage="listing", scope="soar-20261214",
                 error="not in approvals.toml: http://soar.esac.esa.int/downtime_page.html")
    path = panel.queue_path(tmp_path)
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE scopes(product, scope, listed, count, error)")
        db.executemany("INSERT INTO scopes VALUES ('PHI', ?, ?, ?, ?)", [
            ("soar-20261214", now - 5, None, error["error"]),
            ("mps-20261214", now - 7, 0, None),
            ("mps-20261213", now - 310, None, "old failure"),
        ])
    monkeypatch.setattr(panel.nrt_dashboard, "collector_statuses", lambda root: {"so-phi": {"errors": [error]}})
    result = panel.nrt(tmp_path, now)["rows"][0]
    assert result["providers"] == {
        "SOAR": dict(state="비정상", at=now - 5, reason="SOAR 점검 페이지로 연결"),
        "MPS": dict(state="정상", at=now - 7),
    }
    assert result["collector"] == "phi"
    assert result["failed"] == 0
    assert "http" not in str(result)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE scopes SET error=NULL WHERE scope LIKE 'soar-%'")
        db.execute("UPDATE scopes SET listed=? WHERE scope='mps-20261213'", (now - 4,))
    refreshed = panel.nrt(tmp_path, now)
    assert refreshed["rows"][0]["providers"]["SOAR"]["state"] == "정상"
    assert refreshed["rows"][0]["providers"]["MPS"]["state"] == "일부 오류"
    assert "reason" not in refreshed["rows"][0]
    for stamp, active in [(now + 901, True), (now, False)]:
        assert all(p["state"] == "미확인" for p in panel.phi_providers(tmp_path, stamp, active).values())


def test_projects_count_current_assignments_and_keep_failures_in_backlog(panel, tmp_path):
    path = panel.on_demand.database(tmp_path)
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE scopes (scope, error)")
        db.execute("INSERT INTO scopes VALUES ('collect:test:hash:0', 'private error')")
        db.execute("INSERT INTO scopes VALUES ('legacy', 'old error')")
        db.execute("CREATE TABLE items (scope, key, held, state, updated, name)")
        db.executemany("INSERT INTO items VALUES (?, ?, ?, ?, ?, 'example.cdf')", [
            ("collect:test:x:1", "files:example.org", 1, "held", 5),
            ("collect:test:y", "files:example.org:path", 0, "failed", 4),
            ("collect:test:y", "files:example.org", 0, "nofile", 3),
            ("collect:test:y", "files:example.org", 0, "listed", 2),
            ("legacy", "EUI", 1, "held", 1),
            ("collect:merona:x", "EUI", 1, "held", 9),
            ("collect:PHOMAP:x", "HMI", 1, "held", 1),
            ("collect:aisfm-next:x", "MDI", 1, "held", 7),
        ])
    data = panel.projects(tmp_path)
    assert [group["name"] for group in data] == ["PHOMAP", "merona", "aisfm-next", "test"]
    assert data[-1] == dict(name="test", errors=1, checked=False, items=[
        dict(name="example.org", total=4, held=1, missing=1, failed=1, updated=5, matched=0)
    ])
    catalog = panel.raw_catalog.database(tmp_path)
    assert not catalog.exists()
    with closing(sqlite3.connect(catalog)) as db, db:
        db.execute("CREATE TABLE files (name, status)")
        db.execute("INSERT INTO files VALUES ('example.cdf', 'current'), ('example.cdf', 'current')")
    group = panel.projects(tmp_path)[-1]
    assert group["checked"]
    assert group["items"][0]["matched"] == 2  # listed and failed, never held or nofile
    assert group["items"][0]["held"] == 1


def test_catalog_counts_junctions_only_on_their_physical_drive(panel, tmp_path):
    path = panel.raw_catalog.database(tmp_path)
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE files (path TEXT PRIMARY KEY)")
        db.executemany("INSERT INTO files VALUES (?)", [
            ("sci/a",), ("f-raw/series/b",), ("f-nrt/map/c",), ("f-nrt/nrt/d",), ("f-raw-old/e",)
        ])
    assert panel.file_counts(tmp_path) == {"D:": 2, "E:": 1, "F:": 2}


def test_unavailable_drive_does_not_hide_other_volumes(panel, monkeypatch):
    def space(folder):
        if folder.drive == "E:":
            raise OSError
        return 400, 250, 150

    monkeypatch.setattr(panel.shutil, "disk_usage", space)
    assert panel.drives() == [
        dict(drive="D:", total=400, used=250, free=150),
        dict(drive="E:", total=None, used=None, free=None),
        dict(drive="F:", total=400, used=250, free=150),
    ]


def test_no_archive_reports_unavailable_not_empty_and_creates_nothing(panel, tmp_path, monkeypatch):
    monkeypatch.setattr(panel.shutil, "disk_usage", lambda _: (400, 250, 150))
    monkeypatch.setenv("HELIODATA_ROOT_RAW", str(tmp_path))
    panel.roots.cache_clear()
    data = panel.snapshot()
    assert all(data[key] is None for key in ("nrt", "projects", "counts"))
    assert "notes" not in data and "catalog" not in data
    assert len(data["drives"]) == 3
    assert not list(tmp_path.iterdir())


def test_server_only_serves_dashboard_and_shares_snapshot(panel, monkeypatch):
    calls = []

    def fake():
        calls.append(1)
        return {"calls": len(calls)}

    monkeypatch.setattr(panel, "snapshot", fake)
    with panel.Panel(0) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=3)) as client:
                for path in ("/", "/panel.css", "/panel.js", "/status.json", "/status.json"):
                    client.request("GET", path)
                    r = client.getresponse()
                    assert r.status == 200
                    assert r.getheader("Cache-Control") == "no-store"
                    content = r.read()
                    if path == "/status.json":
                        assert json.loads(content) == {"calls": 1}
                for path, headers, status in [("/../approvals.toml", {}, 404), ("/", {"Host": "external.test"}, 403)]:
                    client.request("GET", path, headers=headers)
                    assert client.getresponse().status == status
        finally:
            server.shutdown()
            worker.join()
