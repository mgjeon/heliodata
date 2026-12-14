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
    monkeypatch.setattr(panel.collect, "LOCKS", tmp_path / "locks")
    panel.roots.cache_clear()
    data = panel.snapshot()
    assert data["nrt"] is None and data["counts"] is None
    assert data["requests"] == [] and "projects" not in data
    assert "notes" not in data and "catalog" not in data
    assert len(data["drives"]) == 3
    assert not list(tmp_path.iterdir())


def test_panel_refreshes_only_the_running_request(panel, _isolated_raw_archive, monkeypatch):
    from heliodata import sci_fetch

    raw = _isolated_raw_archive
    (raw / "f-raw").mkdir()
    panel.raw_catalog.register([], raw)
    monkeypatch.setenv("HELIODATA_ROOT_RAW", str(raw))
    panel.roots.cache_clear()
    monkeypatch.setattr(panel.collect, "LOCKS", raw / "locks")
    monkeypatch.setattr(panel, "nrt", lambda *args: {})
    base = "https://spdf.gsfc.nasa.gov/pub/data/omni/low_res_omni/"
    path = panel.on_demand.database(raw)
    items, note = panel.collect.file_items([base + "omni2_2018.dat"], "previous")
    panel.collect.store(path, "previous", items, note)

    with panel.Panel(0) as server:
        def read():
            server.expires = 0
            [run] = json.loads(server.status())["requests"]
            return run

        def fetch(path, rule, *, scopes, **kwargs):
            assert read()["counts"]["left"] == 2
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("UPDATE items SET state='nofile' WHERE name='omni2_2019.dat'")
                db.execute("UPDATE items SET state='failed' WHERE name='omni2_2020.dat'")
            run = read()
            assert run["project"] == "aisfm-next" and run["phase"] == "fetching"
            assert run["counts"] == dict(files=2, held=0, nofile=1, failed=1, left=1, errors=0)

        monkeypatch.setattr(sci_fetch, "run_until_complete", fetch)
        assert panel.collect.main(["--by", "aisfm-next", "files", base + "omni2_2019.dat", base + "omni2_2020.dat"]) == 0
        assert read()["phase"] == "incomplete"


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
