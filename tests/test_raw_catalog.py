import os
import sqlite3
import sys
from contextlib import closing
from datetime import datetime
from types import SimpleNamespace

import pytest

import heliodata.raw_catalog as catalog


def _write(root, relative, size=30_000):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(os.urandom(size))
    return path


def test_sync_find_register_and_held(tmp_path, monkeypatch):
    monkeypatch.setattr(catalog, "_RELEASES", {"solo_L2_eui-fsi304-image_20261101T000020000_V02.fits": "R7"})
    eui = "nrt/so/eui/L2/fsi304-image/sidc-V00/2026/11/01"
    early = _write(tmp_path, f"{eui}/solo_L2_eui-fsi304-image_20261101T000020000_V00.fits")
    _write(tmp_path, f"{eui}/solo_L2_eui-fsi304-image_20261101T120020000_V00.fits")
    _write(tmp_path, "sci/so/eui/L2/fsi304-image/sidc-V02/2026/11/01/solo_L2_eui-fsi304-image_20261101T000020000_V02.fits")
    _write(tmp_path, "sci/sdo/hmi/M_720s/jsoc/2026/11/01/hmi.M_720s.1.magnetogram.fits")
    _write(tmp_path, f"superseded/{eui}/variants/0123456789ab/solo_L2_eui-fsi304-image_20261101T000020000_V00.fits")
    _write(tmp_path, f"{eui}/x.fits.part", size=10)
    _write(tmp_path, f"{eui}/solo_L2_eui-fsi304-image_20261101T000020000_V00.fits.json", size=10)
    assert catalog.sync(tmp_path, progress=lambda line: None) == {"files": 6, "added": 6, "changed": 0, "removed": 0}
    assert catalog.sync(tmp_path, progress=lambda line: None) == {"files": 6, "added": 0, "changed": 0, "removed": 0}

    rows = catalog.find(tmp_path, instrument="EUI", stream="nrt", start="2026-11-01T00:00Z", stop="2026-11-01T06:00Z")
    assert [r["path"] for r in rows] == [early.relative_to(tmp_path).as_posix()]
    assert rows[0]["release"] == "sidc-lastDayFSI·lastWeekFSI" and rows[0]["observed"] is not None
    sci = catalog.find(tmp_path, instrument="EUI", stream="sci")
    assert sci[0]["release"] == "sidc-R7"
    hmi = catalog.find(tmp_path, instrument="HMI", start="2026-11-01T12:00Z", stop="2026-11-02T00:00Z")
    assert len(hmi) == 1 and hmi[0]["observed"] is None  # a JSOC name carries no time: the UTC day bounds it
    superseded = catalog.find(tmp_path, instrument="EUI", status="superseded")
    assert len(superseded) == 1 and superseded[0]["variant"] == 1
    assert len(catalog.find(tmp_path, kind="unfinished")) == 1
    assert catalog.held(["solo_L2_eui-fsi304-image_20261101T000020000_V00.fits", "missing.fits"], tmp_path) == {
        "solo_L2_eui-fsi304-image_20261101T000020000_V00.fits"}

    added = _write(tmp_path, f"{eui}/solo_L2_eui-fsi304-image_20261101T180020000_V00.fits")
    assert catalog.register([added], tmp_path, source="https://example/x") == 1
    assert catalog.find(tmp_path, name=added.name)[0]["source"] == "https://example/x"
    early.unlink()
    catalog.register([early], tmp_path)
    assert not catalog.find(tmp_path, name=early.name)
    assert catalog.sync(tmp_path, progress=lambda line: None)["removed"] == 0


def test_names_and_a_done_queue_item_reopens_when_its_original_is_gone(tmp_path):
    from heliodata.nrt_queue import Queue

    held = _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/20261101_001545_n7euA.fts")
    catalog.sync(tmp_path, progress=lambda line: None)
    assert catalog.names("EUVI", "nrt", tmp_path) == {held.name}
    queue = Queue(tmp_path / "queue.sqlite3")
    queue.add_many([("EUVI304", held.name, 0.0, {}, "done")])
    queue.add_many([("EUVI304", held.name, 0.0, {}, "pending")])  # a later listing no longer finds it held
    assert queue.db().execute("SELECT state FROM items").fetchone()[0] == "pending"
    queue.add_many([("EUVI304", held.name, 0.0, {}, "done")])
    queue.add_many([("EUVI304", held.name, 0.0, {}, "done")])
    assert queue.db().execute("SELECT state FROM items").fetchone()[0] == "done"


def test_stats_groups_files_and_bytes_by_year_or_month(tmp_path):
    hmi = "sci/sdo/hmi/M_720s/jsoc"
    _write(tmp_path, f"{hmi}/2025/03/01/hmi.M_720s.1.magnetogram.fits", size=100)
    _write(tmp_path, f"{hmi}/2025/03/02/hmi.M_720s.2.magnetogram.fits", size=200)
    _write(tmp_path, f"{hmi}/2025/04/01/hmi.M_720s.3.magnetogram.fits", size=400)
    _write(tmp_path, f"{hmi}/2026/01/01/hmi.M_720s.4.magnetogram.fits", size=800)
    catalog.sync(tmp_path, progress=lambda line: None)

    total = [row for row in catalog.stats(tmp_path) if row["instrument"] == "HMI"]
    assert [(row["files"], row["bytes"]) for row in total] == [(4, 1500)] and "period" not in total[0]
    years = [row for row in catalog.stats(tmp_path, by="year") if row["instrument"] == "HMI"]
    assert [(row["period"], row["files"], row["bytes"]) for row in years] == [("2025", 3, 700), ("2026", 1, 800)]
    months = [row for row in catalog.stats(tmp_path, by="month") if row["instrument"] == "HMI"]
    assert [(row["period"], row["files"], row["bytes"], row["first"], row["last"]) for row in months] == [
        ("2025-03", 2, 300, "2025-03-01", "2025-03-02"), ("2025-04", 1, 400, "2025-04-01", "2025-04-01"),
        ("2026-01", 1, 800, "2026-01-01", "2026-01-01")]


def test_under_lists_current_files_below_a_prefix(tmp_path):
    held = _write(tmp_path, "map/gong/mrzqs/2026/11/01/mrzqs261101t0004c2317_055.fits.gz")
    _write(tmp_path, "sci/sdo/hmi/M_720s/jsoc/2026/11/01/hmi.M_720s.1.magnetogram.fits")
    catalog.sync(tmp_path, progress=lambda line: None)
    assert catalog.under("map/", tmp_path) == [held]


def test_enrich_fills_sha_and_keeps_name_times(tmp_path):
    held = _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/20261101_001545_n7euA.fts")
    catalog.sync(tmp_path, progress=lambda line: None)
    assert catalog.enrich(tmp_path, progress=lambda line: None) == {"enriched": 1, "failed": 0, "left": 0}
    from heliodata.files import sha256_file
    row = catalog.find(tmp_path, name=held.name)[0]
    assert row["sha256"] == sha256_file(held) and row["observed"] is not None


@pytest.mark.parametrize(
    ("minute", "second", "busy", "allowed"),
    [(54, 59, False, True), (55, 0, False, False), (11, 59, False, False),
     (12, 0, False, True), (12, 0, True, False)],
)
def test_enrich_obeys_report_window_and_e3_mutex(tmp_path, minute, second, busy, allowed):
    _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/20261101_001545_n7euA.fts")
    catalog.sync(tmp_path)
    gate = catalog.disk_gate(clock=lambda: datetime(2026, 12, 1, 9, minute, second), mutex_busy=lambda: busy)

    result = catalog.enrich(tmp_path, gate=gate)

    expected = {"enriched": int(allowed), "failed": 0, "left": int(not allowed)}
    if not allowed:
        expected["deferred"] = True
    assert result == expected
    assert (catalog.find(tmp_path)[0]["sha256"] is not None) == allowed


@pytest.mark.parametrize("interruption", ["mutex", "report window"])
def test_enrich_stops_between_files_and_resumes_next_pass(tmp_path, monkeypatch, interruption):
    from heliodata import files

    first = _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/20261101_011545_n7euA.fts")
    second = _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/20261101_001545_n7euA.fts")
    catalog.sync(tmp_path)
    now = datetime(2026, 12, 1, 9, 54, 59)
    busy = False
    gate = catalog.disk_gate(clock=lambda: now, mutex_busy=lambda: busy)
    read = []
    sha256_file = files.sha256_file

    def hash_and_interrupt(path, **kwargs):
        nonlocal now, busy
        assert kwargs["max_rate_mb"] == 50
        digest = sha256_file(path, **kwargs)
        read.append(path)
        if interruption == "mutex":
            busy = True
        else:
            now = datetime(2026, 12, 1, 9, 55)
        return digest

    monkeypatch.setattr(files, "sha256_file", hash_and_interrupt)

    assert catalog.enrich(tmp_path, gate=gate) == {"enriched": 1, "failed": 0, "left": 1, "deferred": True}
    assert read == [first]
    busy = False
    now = datetime(2026, 12, 1, 10, 12)
    assert catalog.enrich(tmp_path, gate=gate) == {"enriched": 1, "failed": 0, "left": 0}
    assert read == [first, second]


def test_disk_gate_defers_on_busy_sample_and_reuses_result_for_20_seconds():
    samples = iter([2, 3, None, 0, 2])
    sampled_at = []
    elapsed = 0

    def sample():
        sampled_at.append(elapsed)
        return next(samples)

    def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    gate = catalog.disk_gate(clock=lambda: datetime(2026, 12, 1, 9, 12), mutex_busy=lambda: False,
                             queue=sample, monotonic=lambda: elapsed, sleep=sleep)

    assert not gate()
    assert sampled_at == [0, 2]
    elapsed = 21
    assert not gate()
    assert sampled_at == [0, 2]
    elapsed = 22
    assert gate()
    assert sampled_at == [0, 2, 22, 24, 26]
    elapsed = 45
    assert gate()
    assert sampled_at == [0, 2, 22, 24, 26]


@pytest.mark.parametrize("interruption", ["mutex", "report window"])
def test_disk_gate_rechecks_protection_after_slow_queue_sample(interruption):
    now = datetime(2026, 12, 1, 9, 54, 59)
    busy = False
    sleeps = []

    def sample():
        nonlocal now, busy
        if interruption == "mutex":
            busy = True
        else:
            now = datetime(2026, 12, 1, 9, 55)
        return 0

    gate = catalog.disk_gate(clock=lambda: now, mutex_busy=lambda: busy, queue=sample, sleep=sleeps.append)

    assert not gate()
    assert not sleeps


@pytest.mark.parametrize("interruption", ["mutex", "report window"])
def test_survey_interrupts_between_folders_without_applying_partial_scan(tmp_path, monkeypatch, interruption):
    from heliodata.raw_overview import survey

    day = "sta/euvi/L0/304/ssc/2026/11/01"
    old = _write(tmp_path, f"nrt/{day}/old.fts")
    catalog.sync(tmp_path)
    before = catalog.find(tmp_path)
    old.rename(old.with_suffix(".bak"))
    _write(tmp_path, f"sci/{day}/new.fts")
    _write(tmp_path, f"nrt/{day}/later.fts")
    now = datetime(2026, 12, 1, 9, 12)
    busy = False
    gate = catalog.disk_gate(clock=lambda: now, mutex_busy=lambda: busy)
    describe = catalog.describe
    described = []
    logs = []

    def describe_and_interrupt(root, relative, size, mtime):
        nonlocal now, busy
        row = describe(root, relative, size, mtime)
        described.append(relative)
        if interruption == "mutex":
            busy = True
        else:
            now = datetime(2026, 12, 1, 9, 55)
        return row

    monkeypatch.setattr(catalog, "describe", describe_and_interrupt)

    assert survey(tmp_path, progress=logs.append, sync_gate=gate) == {"interrupted": True}
    assert described == [f"sci/{day}/new.fts"]
    assert any("interrupted" in line for line in logs)
    assert catalog.find(tmp_path) == before
    with closing(sqlite3.connect(catalog.database(tmp_path))) as db:
        assert db.execute("SELECT COUNT(*) FROM syncs").fetchone() == (1,)

    # Ordinary survey calls still sync with no gate, even during the same interruption.
    assert survey(tmp_path)["files"] == 2
    assert {row["name"] for row in catalog.find(tmp_path)} == {"new.fts", "later.fts"}


def test_sync_rolls_back_when_gate_closes_inside_transaction(tmp_path, monkeypatch):
    old = _write(tmp_path, "sci/sta/euvi/L0/304/ssc/2026/11/01/old.fts")
    catalog.sync(tmp_path)
    old.rename(old.with_suffix(".bak"))
    _write(tmp_path, "sci/sta/euvi/L0/304/ssc/2026/11/01/new.fts")
    connect = catalog.connect
    transaction_checked = False
    db = None

    def open_db(path):
        nonlocal db
        db = connect(path)
        return db

    def gate():
        nonlocal transaction_checked
        if db is None or not db.in_transaction:
            return True
        assert db.execute("SELECT name FROM files").fetchall() == [("new.fts",)]
        assert db.execute("SELECT COUNT(*) FROM syncs").fetchone() == (2,)
        transaction_checked = True
        return False

    monkeypatch.setattr(catalog, "connect", open_db)

    assert catalog.sync(tmp_path, gate=gate) == {"interrupted": True}
    assert transaction_checked
    assert [row["name"] for row in catalog.find(tmp_path)] == ["old.fts"]
    with closing(sqlite3.connect(catalog.database(tmp_path))) as committed:
        assert committed.execute("SELECT COUNT(*) FROM syncs").fetchone() == (1,)


def test_survey_checks_gate_after_sync_before_opening_overview_db(tmp_path, monkeypatch):
    from heliodata.raw_overview import survey

    held = _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/new.fts")
    busy = False
    logs = []
    gate = catalog.disk_gate(clock=lambda: datetime(2026, 12, 1, 9, 12), mutex_busy=lambda: busy)
    connect = sqlite3.connect

    def open_db(path, *args, **kwargs):
        assert not kwargs.get("uri"), "overview opened the database despite a closed gate"
        return connect(path, *args, **kwargs)

    def progress(line):
        nonlocal busy
        logs.append(line)
        if line.startswith("raw catalogue:"):
            busy = True

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", open_db)
        assert survey(tmp_path, progress=progress, sync_gate=gate) == {"interrupted": True}

    assert "raw overview aggregation interrupted by disk gate" in logs
    assert catalog.find(tmp_path, name=held.name)


@pytest.mark.parametrize(("command", "allowed_checks"), [("sync", 0), ("enrich", 0), ("enrich", 1)])
def test_manual_catalog_command_exits_75_when_deferred(tmp_path, monkeypatch, capsys, command, allowed_checks):
    if allowed_checks:
        _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/20261101_001545_n7euA.fts")
        catalog.sync(tmp_path, progress=lambda _: None)
    checks = iter([True] * allowed_checks + [False])
    monkeypatch.setattr(catalog, "disk_gate", lambda **_: lambda: next(checks))
    monkeypatch.setattr(sys, "argv", ["raw_catalog", command, "--root", str(tmp_path)])

    with pytest.raises(SystemExit) as exc:
        catalog.main()

    assert exc.value.code == 75
    assert '"deferred": true' in capsys.readouterr().out


def test_manual_sync_exits_75_when_interrupted(tmp_path, monkeypatch, capsys):
    now = datetime(2026, 12, 1, 9, 12)
    checks = iter([True, True, False])
    monkeypatch.setattr(catalog, "datetime", SimpleNamespace(now=lambda: now))
    monkeypatch.setattr(catalog, "disk_gate", lambda **_: lambda: next(checks))
    monkeypatch.setattr(sys, "argv", ["raw_catalog", "sync", "--root", str(tmp_path)])

    with pytest.raises(SystemExit) as exc:
        catalog.main()

    assert exc.value.code == 75
    assert '"interrupted": true' in capsys.readouterr().out


@pytest.mark.parametrize(
    ("duration", "defer_minute", "retry_minute", "budget"), [(600, 35, 34, 1200), (2400, 17, 16, 2280)],
)
def test_watch_requires_time_for_sync_and_uses_previous_duration(
    tmp_path, monkeypatch, capsys, duration, defer_minute, retry_minute, budget,
):
    from rawarchive import apply

    from heliodata import raw_overview

    held = _write(tmp_path, "nrt/sta/euvi/L0/304/ssc/2026/11/01/20261101_001545_n7euA.fts")
    now = datetime(2026, 12, 1, 9, 54)
    ticks = iter([0, duration, 3000, 3000 + duration])
    next_cycle = iter([
        datetime(2026, 12, 1, 9, 55),
        datetime(2026, 12, 1, 10, 12),
        datetime(2026, 12, 1, 10, defer_minute),
        datetime(2026, 12, 1, 11, retry_minute),
    ])
    disk_gate = catalog.disk_gate
    monkeypatch.setattr(catalog, "datetime", SimpleNamespace(
        now=lambda tz=None: now.replace(tzinfo=tz), strptime=datetime.strptime,
    ))
    monkeypatch.setattr(catalog, "disk_gate",
                        lambda **kwargs: disk_gate(mutex_busy=lambda: False, sleep=lambda _: None, **kwargs))
    monkeypatch.setattr(apply, "disk_queue", lambda _: 0)
    monkeypatch.setattr(sys, "argv", ["raw_catalog", "watch", "--root", str(tmp_path)])

    def advance_cycle(interval):
        nonlocal now
        assert interval == 300
        if now.hour == 9:
            assert not catalog.database(tmp_path).exists()
            assert not (tmp_path / raw_overview.OUTPUT).exists()
        else:
            assert catalog.find(tmp_path, name=held.name)[0]["sha256"]
            assert (tmp_path / raw_overview.OUTPUT).is_file()
            with closing(sqlite3.connect(catalog.database(tmp_path))) as db:
                assert db.execute("SELECT COUNT(*) FROM syncs").fetchone() == (len(catalog.TOPS) if now.hour == 10 else 2 * len(catalog.TOPS),)
        now = next(next_cycle, None)
        if now is None:
            raise KeyboardInterrupt

    monkeypatch.setattr(catalog, "time", SimpleNamespace(
        time=catalog.time.time, monotonic=lambda: next(ticks), sleep=advance_cycle,
    ))
    with pytest.raises(KeyboardInterrupt):
        catalog.main()
    output = capsys.readouterr().out
    assert "60.0 s until :55, needs more than 1800.0 s" in output
    assert f"{budget:.1f} s until :55, needs more than {budget:.1f} s" in output
    assert ("exceeds the start window" in output) == (duration == 2400)


def test_watch_resumes_committed_tops_and_keeps_last_complete_duration(tmp_path, monkeypatch, capsys):
    from rawarchive import apply

    from heliodata import raw_overview

    day = "sta/euvi/L0/304/ssc/2026/11/01"
    old_sci = _write(tmp_path, f"sci/{day}/old-sci.fts")
    old_nrt = _write(tmp_path, f"nrt/{day}/old-nrt.fts")
    now = datetime(2026, 12, 1, 9, 12)
    busy = False
    ticks = iter([0, 600, 1000, 1010, 2000, 2100])
    disk_gate = catalog.disk_gate
    describe = catalog.describe
    sync = catalog.sync
    scanned, written, enriched = [], [], []

    def sync_top(*args, **kwargs):
        scanned.append(kwargs["top"])
        return sync(*args, **kwargs)

    def describe_and_interrupt(root, relative, size, mtime):
        nonlocal busy
        if now.hour == 10 and relative.startswith("nrt/"):
            busy = True
        return describe(root, relative, size, mtime)

    def advance_cycle(_):
        nonlocal now, busy
        names = {row["name"] for row in catalog.find(tmp_path)}
        if now.hour == 9:
            assert names == {"old-sci.fts", "old-nrt.fts"}
            old_sci.rename(old_sci.with_suffix(".bak"))
            old_nrt.rename(old_nrt.with_suffix(".bak"))
            _write(tmp_path, f"nrt/{day}/new-nrt.fts")
            now = datetime(2026, 12, 1, 10, 12)
        elif now.hour == 10:
            assert names == {"old-nrt.fts"}
            assert len(written) == len(enriched) == 1
            assert scanned == [*catalog.TOPS, "sci", "nrt"]
            busy = False
            now = datetime(2026, 12, 1, 11, 36)
        elif now.minute == 36:
            assert len(written) == len(enriched) == 1
            assert scanned == [*catalog.TOPS, "sci", "nrt"]
            now = datetime(2026, 12, 1, 12, 34)
        else:
            assert names == {"new-nrt.fts"}
            assert len(written) == len(enriched) == 2
            assert scanned == [*catalog.TOPS, "sci", "nrt", *catalog.TOPS[1:]]
            raise KeyboardInterrupt

    monkeypatch.setattr(sys, "argv", ["raw_catalog", "watch", "--root", str(tmp_path)])
    monkeypatch.setattr(catalog, "datetime", SimpleNamespace(
        now=lambda tz=None: now.replace(tzinfo=tz), strptime=datetime.strptime,
    ))
    monkeypatch.setattr(catalog, "disk_gate", lambda **kwargs: disk_gate(mutex_busy=lambda: busy, **kwargs))
    monkeypatch.setattr(catalog, "describe", describe_and_interrupt)
    monkeypatch.setattr(catalog, "sync", sync_top)
    monkeypatch.setattr(catalog, "time", SimpleNamespace(
        time=catalog.time.time, monotonic=lambda: next(ticks), sleep=advance_cycle,
    ))
    monkeypatch.setattr(apply, "disk_queue", lambda _: 0)
    monkeypatch.setattr(raw_overview, "write", written.append)
    monkeypatch.setattr(catalog, "enrich", lambda *args, **kwargs: enriched.append(now))

    with pytest.raises(KeyboardInterrupt):
        catalog.main()

    output = capsys.readouterr().out
    assert "sync interrupted by disk gate in nrt/" in output
    assert "1140.0 s until :55, needs more than 1200.0 s" in output


def test_watch_rechecks_gate_after_aggregation_before_publication(tmp_path, monkeypatch, capsys):
    from rawarchive import apply

    from heliodata import raw_overview

    now = datetime(2026, 12, 1, 9, 12)
    disk_gate = catalog.disk_gate

    def survey(*args, **kwargs):
        nonlocal now
        assert kwargs["sync_gate"]()
        now = datetime(2026, 12, 1, 9, 55)
        return {"root": str(tmp_path)}

    def unexpected(*args, **kwargs):
        pytest.fail("watch published or enriched after the gate closed")

    def stop(_):
        raise KeyboardInterrupt

    monkeypatch.setattr(sys, "argv", ["raw_catalog", "watch", "--root", str(tmp_path)])
    monkeypatch.setattr(catalog, "datetime", SimpleNamespace(now=lambda tz=None: now.replace(tzinfo=tz)))
    monkeypatch.setattr(catalog, "disk_gate", lambda **kwargs: disk_gate(mutex_busy=lambda: False, **kwargs))
    monkeypatch.setattr(catalog, "time", SimpleNamespace(monotonic=catalog.time.monotonic, sleep=stop))
    monkeypatch.setattr(apply, "disk_queue", unexpected)
    monkeypatch.setattr(raw_overview, "survey", survey)
    monkeypatch.setattr(raw_overview, "write", unexpected)
    monkeypatch.setattr(catalog, "enrich", unexpected)

    with pytest.raises(KeyboardInterrupt):
        catalog.main()

    assert "overview publication interrupted by disk gate" in capsys.readouterr().out




def test_psp_cdf_zenodo_archive_and_silso_index_are_catalogued():
    import heliodata.raw_catalog as catalog

    psp = catalog.describe(None, "sci/psp/fields/L2/mag-rtn/spdf/2018/10/02/psp_fld_l2_mag_rtn_2018100200_v02.cdf", 9, 1.0)
    assert psp[2] == "observation" and psp[4] == "Parker Solar Probe" and psp[5] == "FIELDS" and psp[11] == "2018-10-02"
    zenodo = catalog.describe(None, "archive/zenodo/11205509/flow_files_conflow_1cr_340cut.tar.gz", 9, 1.0)
    assert zenodo[2] == "series" and zenodo[7] == "zenodo" and zenodo[6] == "11205509" and zenodo[9] == "current"
    silso = catalog.describe(None, "index/silso/SN_m_tot_V2.0.csv", 9, 1.0)
    assert silso[2] == "series" and silso[7] == "silso"
    enlil = catalog.describe(None, "f-raw/series/noaa-nodd/wsa-enlil/wsa_enlil.20260119_57874/tim.0001.nc", 9, 1.0)
    assert enlil[0].startswith("f-raw/") and enlil[2] == "series" and enlil[7] == "noaa-nodd" and enlil[6] == "wsa-enlil"


def test_goes_netcdf_is_an_observation():
    import heliodata.raw_catalog as catalog

    row = catalog.describe(None, "sci/goes16/xrs/L2/avg1m/ncei/2024/05/08/dn_xrsf-l2-avg1m_g16_d20240508_v2-2-2.nc", 9, 1.0)
    assert row[2] == "observation" and row[5] == "XRS" and row[11] == "2024-05-08"


def test_mdi_continuum_provider_export_is_catalogued():
    import heliodata.raw_catalog as catalog

    path = "sci/soho/mdi/rwbin_Ic/continuum/sha/2007/08/31/mdi_rwbin_Ic_642654_642654.tar"
    row = catalog.describe(None, path, 40448, 1.0)
    assert row[2] == "observation" and row[5:8] == ("MDI", "rwbin_Ic/continuum", "sha")
    assert row[11] == "2007-08-31"
    assert catalog.describe(None, path.replace("rwbin_Ic", "other_product", 1), 40448, 1.0) is None
