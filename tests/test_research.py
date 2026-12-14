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
    error = dict(at=datetime.fromtimestamp(now, UTC).isoformat(), stage="listing",
                 error="not in approvals.toml: http://soar.esac.esa.int/downtime_page.html")
    monkeypatch.setattr(panel.nrt_dashboard, "collector_statuses", lambda root: {"so-phi": {"errors": [error]}})
    result = panel.nrt(tmp_path, now)["rows"][0]
    assert result["reason"] == "SOAR 점검 페이지로 연결"
    assert result["collector"] == "phi"
    assert result["failed"] == 0
    assert "http" not in str(result)


def test_projects_count_current_assignments_and_keep_failures_in_backlog(panel, tmp_path):
    path = panel.on_demand.database(tmp_path)
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE scopes (scope, error)")
        db.execute("INSERT INTO scopes VALUES ('collect:test:hash:0', 'private error')")
        db.execute("CREATE TABLE items (scope, key, held, state, updated)")
        db.executemany("INSERT INTO items VALUES (?, ?, ?, ?, ?)", [
            ("collect:test:x:1", "files:example.org", 1, "held", 5),
            ("collect:test:y", "files:example.org:path", 0, "failed", 4),
            ("collect:test:y", "files:example.org", 0, "nofile", 3),
            ("collect:test:y", "files:example.org", 0, "listed", 2),
            ("legacy", "EUI", 1, "held", 1),
        ])
    data = panel.projects(tmp_path)
    assert data[0] == dict(name="test", errors=1, items=[
        dict(name="example.org", total=4, held=1, missing=1, failed=1, updated=5)
    ])
    assert data[1]["name"] == "이전 요청"
    assert data[1]["items"][0]["total"] == 1


def test_history_keeps_zero_missing_and_partial_reports_distinct(panel, tmp_path):
    log = tmp_path / "manifests/operations/status-reports/nrt-status.jsonl"
    log.parent.mkdir(parents=True)

    def report(hour, *values):
        return json.dumps(dict(utc=datetime.fromtimestamp(hour * 3600, UTC).isoformat(),
                               rows=[dict(recent_downloads=v) for v in values])) + "\n"

    log.write_text(report(10, 30) + report(33, 2, 4) + report(35, 0) + '{"utc":', encoding="utf-8")
    series = panel.history(tmp_path, 36 * 3600 + 1)
    assert len(series) == 24
    assert [h["count"] for h in series] == [None] * 20 + [6, None, 0, None]


def test_catalog_uses_overview_and_latest_insertions(panel, tmp_path):
    overview = tmp_path / panel.raw_overview.OUTPUT
    overview.parent.mkdir(parents=True)
    overview.write_text(json.dumps(dict(written_utc="2026-12-10T00:00:00Z", files=45, bytes=456,
                                        before_first_day=dict(files=3, bytes=100), issues=dict(unfinished=[]))),
                        encoding="utf-8")
    with closing(sqlite3.connect(panel.raw_catalog.database(tmp_path))) as db, db:
        db.execute("CREATE TABLE watch_state (key, value)")
        db.execute("INSERT INTO watch_state VALUES ('heartbeat', 123)")
        db.execute("CREATE TABLE files (path, observed, registered, bytes)")
        db.execute("INSERT INTO files VALUES ('a', 10, 20, 30), ('b', NULL, 40, 50)")
    data = panel.catalog(tmp_path)
    assert (data["files"], data["size"], data["heartbeat"]) == (48, 556, 123)
    assert [f["path"] for f in data["recent"]] == ["b", "a"]


def test_no_archive_reports_unavailable_not_empty_and_creates_nothing(panel, tmp_path, monkeypatch):
    monkeypatch.setenv("HELIODATA_ROOT_RAW", str(tmp_path))
    panel.roots.cache_clear()
    data = panel.snapshot()
    assert all(data[key] is None for key in ("nrt", "projects", "catalog", "history"))
    assert data["notes"]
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
