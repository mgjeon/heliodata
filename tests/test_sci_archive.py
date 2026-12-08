import json
import time
from datetime import datetime, timezone

from heliodata import sci_archive
from heliodata.sci_archive import connect, list_sdo, mark_held, months, near_phi, phi_release, summary, within_phi
UTC = timezone.utc


def test_local_euvi304_checks_disk_and_uses_half_open_utc_range(tmp_path):
    from contextlib import closing

    from rawarchive.layout import euvi

    start = datetime(2024, 10, 1, tzinfo=UTC)
    stop = start.replace(hour=3)
    db = tmp_path / "catalog.sqlite3"
    with closing(connect(db)) as connection, connection:
        connection.executemany(
            "INSERT INTO items (key,name,observed,exact,target,source,scope,held,updated) "
            "VALUES ('EUVI304',?,?,1,'unused','unused','test',?,0)",
            [("20240930_235950_n4euA.fts", start.timestamp() + 5, 0),
             ("20241001_020000_n4euA.fts", start.timestamp() + 7200, 1)],
        )

    for name, content in [
        ("20240930_235950_n4euA.fts", b"abc"),
        ("20241001_005955_n5euA.fts", b"def"),
        ("20241001_020001_n4euA.fts", b""),
        ("20241001_020002_n7euA.fts", b"beacon"),
        ("20241001_030000_n4euA.fts", b"end"),
    ]:
        file = tmp_path / euvi(name, 304)
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(content)

    report = sci_archive.local_euvi304(db, tmp_path, start, stop)
    assert report["files"] == 2
    assert report["bytes"] == 6
    assert report["filename_times"] == 1
    assert report["first_observation"] == "2024-10-01T00:00:05+00:00"
    assert report["monthly"] == [{"month": "2024-10", "files": 2, "bytes": 6,
                                  "hourly_slots": 3, "filled_slots": 2, "empty_slots": 1}]
    assert report["gaps"] == [{"hour_utc": "2024-10-01T02:00:00+00:00",
                               "catalog_file": "20241001_020000_n4euA.fts",
                               "catalog_observed_utc": "2024-10-01T02:00:00+00:00", "catalog_state": "listed"}]


def test_verify_euvi304_gaps_distinguishes_download_candidates_and_missing_data(monkeypatch):
    from heliodata import stereo_catalog

    def row(hour, missing=0, supported=True):
        return {"observed_at": f"2024-10-01T{hour}:00:00+00:00", "wavelength": 304,
                "filename": f"20241001_{hour}0000_n4euA.fts", "supported_filename": supported,
                "missing_blocks_catalog": missing}

    def lookup(start, stop, stream, *, timeout):
        if start.month == 11:
            raise TimeoutError("provider timeout")
        return {"records": [row("00"), row("01", missing=2)], "excluded": [row("02", supported=False)], "catalogs": []}

    monkeypatch.setattr(stereo_catalog, "discover_euvi", lookup)
    report = {"start_utc": "2024-10-01T00:00:00+00:00", "stop_utc_exclusive": "2024-11-02T00:00:00+00:00",
              "gaps": [{"hour_utc": row(f"0{i}")["observed_at"]} for i in range(4)]
                      + [{"hour_utc": "2024-11-01T02:00:00+00:00"}]}
    sci_archive.verify_euvi304_gaps(report)
    assert [gap["provider_status"] for gap in report["gaps"]] == [
        "eligible_science", "excluded_science", "excluded_science", "no_science_in_summary", "unverified",
    ]
    assert report["gaps"][0]["provider_file"] == "20241001_000000_n4euA.fts"
    assert report["gaps"][1]["provider_with_missing_blocks"] == 1
    assert report["gaps"][2]["provider_unsupported_name"] == 1
    assert len(report["provider_check"]["failures"]) == 1


def test_status_source_counts_respects_selection_and_counts_unavailable(monkeypatch):
    import runpy
    import sqlite3
    from pathlib import Path
    from heliodata import sci_fetch  # Load its imported helpers before patching sci_archive.

    assert callable(sci_fetch.key_lane)
    monkeypatch.setattr(sci_archive, "phi_flags", lambda db: lambda key, observed: {"phi-nearest": observed == 2})
    status = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "sci-archive.py"))
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE items (key TEXT, observed REAL, held INTEGER, hourly INTEGER, state TEXT)")
        db.executemany("INSERT INTO items VALUES (?, ?, ?, ?, ?)", [
            ("EUVI304", 0, 1, 1, "downloaded"), ("EUVI195", 0, 0, 1, "failed"),
            ("EUVI171", 0, 0, 0, "listed"), ("EUI304", 1, 0, 0, "listed"),
            ("EUI174", 2, 0, 0, "listed"), ("HMI", 0, 0, 1, "nofile"),
            ("AIA304", 0, 0, 1, "listed"),
        ])
        assert status["source_counts"](db, "hourly+phi-nearest", 1) == {
            "stereo": {"files": 2, "left_files": 1}, "sidc": {"files": 1, "left_files": 1},
            "jsoc": {"files": 1, "left_files": 1},
        }
        assert status["source_counts"](db, "hourly+phi-nearest", 2) == {"jsoc": {"files": 1, "left_files": 1}}


def test_quick_status_timeout_keeps_snapshot_age_log_and_labels_cached_counts(tmp_path, monkeypatch):
    import runpy
    import subprocess
    from pathlib import Path

    status = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "sci-archive.py"))
    saved = tmp_path / "sci-fetch-progress.json"
    saved.write_text(json.dumps({"written": 0, "rule": "hourly", "stage": 1}), encoding="utf-8")
    (tmp_path / "fetch.log").write_text("00:00:00 source STEREO starts\n00:01:00 200/400 {'downloaded': 200}\n", encoding="utf-8")

    def blocked(*args, **kwargs):
        assert kwargs["timeout"] == 15.0
        raise subprocess.TimeoutExpired(args[0], kwargs["timeout"])

    monkeypatch.setattr(subprocess, "run", blocked)
    lines = status["quick_lines"](tmp_path / "db.sqlite3", saved, 120)
    assert "스냅샷: 2.0분 전" in lines
    assert any("최신 개수 확인 불가" in line for line in lines)
    assert any("fetch.log 진행:" in line for line in lines)
    cache = tmp_path / "sci-status-counts.json"
    cache.write_text(json.dumps({"written": time.time(), "rule": "hourly", "stage": 1, "failed": 3, "nofile": 0,
                                 "database": str((tmp_path / "db.sqlite3").resolve()),
                                 "counts": {"stereo": {"files": 400, "left_files": 200}}}), encoding="utf-8")
    lines = status["quick_lines"](tmp_path / "db.sqlite3", saved, 120)
    assert any("마지막 성공 집계 사용" in line for line in lines)
    assert any("(캐시)" in line for line in lines)
    assert "출처별 개수 stereo: 남은 200 / 총 400개" in lines
    cache.write_text(cache.read_text().replace('"stage": 1', '"stage": 2'), encoding="utf-8")
    assert status["quick_db"](tmp_path / "db.sqlite3", "hourly", 1)[0] is None
    assert status["quick_db"](tmp_path / "other.sqlite3", "hourly", 2)[0] is None


def test_quick_status_real_child_counts_read_only_and_caches(tmp_path):
    import runpy
    from pathlib import Path

    status = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "sci-archive.py"))
    path = tmp_path / "db.sqlite3"
    with connect(path) as db:
        db.execute("INSERT INTO items (key,name,observed,exact,target,source,scope,updated,state,hourly) "
                   "VALUES ('EUVI304','a',0,1,'t','{}','s',0,'failed',1)")
    data, error = status["quick_db"](path, "hourly+phi-nearest", 1)
    assert error is None
    assert data["counts"] == {"stereo": {"files": 1, "left_files": 1}}
    assert data["failed"] == 1 and data["nofile"] == 0
    assert json.loads((tmp_path / "sci-status-counts.json").read_text()) == data


def test_fetch_updates_snapshot_while_disk_gate_waits(tmp_path, monkeypatch):
    import threading
    from heliodata import sci_fetch

    path = tmp_path / "db.sqlite3"
    with connect(path) as db:
        db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated,hourly) "
                   "VALUES ('EUVI304','a',0,1,1,'a.fts',?,'s',0,1)", (json.dumps({"kind": "http", "url": "https://example.test/a"}),))
    release = threading.Event()
    snapshots = []
    original_wait = sci_fetch.wait
    monkeypatch.setattr(sci_fetch, "wait", lambda futures, **kw: original_wait(futures, timeout=0.01, return_when=kw["return_when"]))

    def snapshot(target, report):
        snapshots.append(dict(report))
        if len(snapshots) >= 2:
            release.set()

    def download(kind, url, target):
        target.write_bytes(b"x")

    monkeypatch.setattr(sci_fetch, "write_snapshot", snapshot)
    monkeypatch.setattr(sci_fetch, "fetch_http", download)
    result = sci_fetch.run(path, "hourly", root=tmp_path, snapshot=tmp_path / "progress.json", every=0.001,
                           gate=lambda: release.wait(5), workers=1, progress=lambda line: None)
    assert result == {"downloaded": 1}
    assert len([p for p in snapshots if p["held"] == 0 and p["running"]]) >= 2
    assert snapshots[-1]["held"] == 1 and not snapshots[-1]["running"]


def test_months_cut_at_both_ends():
    out = months(datetime(2024, 1, 15, tzinfo=UTC), datetime(2024, 3, 2, tzinfo=UTC))
    assert [(a.day, a.month, b.day, b.month) for a, b in out] == [(15, 1, 1, 2), (1, 2, 1, 3), (1, 3, 2, 3)]


def test_phi_release_follows_the_mps_release_table():
    assert phi_release("solo_L2_phi-fdt-blos_20240101T040003_V01.fits") == "R3"
    assert phi_release("solo_L2_phi-fdt-blos_20251231T212009_V03_0552310508.fits") == "R4"
    assert phi_release("solo_L2_phi-fdt-blos_20260815T192509_V03_0648150507.fits") == "R5"
    assert phi_release("solo_L2_phi-fdt-blos_20240101T040003_V02.fits") is None


def test_eui_is_near_phi_within_one_day():
    day = datetime(2024, 5, 10, 12, tzinfo=UTC).timestamp() // 86400
    assert near_phi(datetime(2024, 5, 11, 23, tzinfo=UTC).timestamp(), {day})
    assert not near_phi(datetime(2024, 5, 12, 1, tzinfo=UTC).timestamp(), {day})


def test_eui_is_within_three_hours_of_phi():
    phi = datetime(2024, 5, 10, 12, tzinfo=UTC).timestamp()
    assert within_phi(phi + 3 * 3600, [phi]) and within_phi(phi - 3 * 3600, [phi])
    assert not within_phi(phi + 3 * 3600 + 1, [phi]) and not within_phi(phi, [])


def test_sdo_keeps_quality_zero_hmi_and_the_nearest_good_aia(monkeypatch):
    def rows(ds, key):
        if ds.startswith("hmi."):
            return [{"T_REC": "2024.01.01_00:00:00_TAI", "T_OBS": "2023.12.31_23:59:52_TAI", "QUALITY": "0x00000000", "*recnum*": "1"},
                    {"T_REC": "2024.01.01_01:00:00_TAI", "T_OBS": "2024.01.01_00:59:52_TAI", "QUALITY": "0x00000400", "*recnum*": "2"}]
        # HMI T_OBS is 23:59:15 UTC; the 304 at :18 is nearest, the bad one at :16 is skipped, 193 is 20 s away.
        return [{"T_REC": "2023-12-31T23:59:11Z", "T_OBS": "2023-12-31T23:59:18Z", "QUALITY": "0x00000000", "WAVELNTH": "304", "*recnum*": "30"},
                {"T_REC": "2023-12-31T23:59:11Z", "T_OBS": "2023-12-31T23:59:16Z", "QUALITY": "0x00000001", "WAVELNTH": "304", "*recnum*": "31"},
                {"T_REC": "2023-12-31T23:59:35Z", "T_OBS": "2023-12-31T23:59:35Z", "QUALITY": "0x00000000", "WAVELNTH": "193", "*recnum*": "40"}]

    monkeypatch.setattr(sci_archive, "_rows", rows)
    items, note = list_sdo(datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 1, 1, 2, tzinfo=UTC), "sdo:test")
    names = {item["key"]: item["name"] for item in items}
    assert names == {"HMI": "hmi.M_720s.1.magnetogram.fits", "AIA304": "aia.lev1_euv_12s.30.image.fits"}
    assert "1 QUALITY != 0" in note
    assert items[0]["target"].replace("\\", "/") == "sci/sdo/hmi/M_720s/jsoc/2024/01/01/hmi.M_720s.1.magnetogram.fits"


def test_product_folder_stops_above_the_date_or_rotation_folder():
    from heliodata.sci_archive import product_folder

    assert product_folder("sci/sdo/hmi/M_720s/jsoc/2024/01/01/x.fits").as_posix() == "sci/sdo/hmi/M_720s/jsoc"
    assert product_folder("map/hmi/Synoptic_Mr_720s/CR2279/x.fits").as_posix() == "map/hmi/Synoptic_Mr_720s"


def test_the_hourly_choice_takes_the_304_nearest_each_hour_and_the_others_nearest_that_304(tmp_path):
    from heliodata.sci_archive import hourly_choice, mark_hourly

    base = datetime(2024, 1, 1, tzinfo=UTC).timestamp()
    t = lambda hhmm: base + int(hhmm[:2]) * 3600 + int(hhmm[3:]) * 60  # noqa: E731
    times = {"EUVI304": sorted(map(t, ["00:20", "00:40", "01:05"])), "EUVI195": sorted(map(t, ["00:42", "00:28", "02:10"])),
             "EUVI171": sorted(map(t, ["00:58", "01:31"]))}
    chosen, empty = hourly_choice(times, base, base + 3 * 3600, "EUVI304", ("EUVI195", "EUVI171"))
    # 00 h, window [-00:30, 00:30): 304 at 00:20, 195 at 00:28, no 171. 01 h, [00:30, 01:30): 304 at 01:05, 195 at 00:42, 171 at
    # 00:58 (01:31 is outside). 02 h has no 304.
    assert chosen == {"EUVI304": {t("00:20"): 1200.0, t("01:05"): 300.0}, "EUVI195": {t("00:28"): 480.0, t("00:42"): -1380.0},
                      "EUVI171": {t("00:58"): -420.0}}
    assert empty == 1
    path = tmp_path / "sci.sqlite3"
    with connect(path) as db:  # two versions of one EUI 304 observation, and one 174 near it
        db.executemany("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated) VALUES (?,?,?,1,1,'t','{}','s',0)",
                       [("EUI304", "a_V01", t("00:10")), ("EUI304", "a_V02", t("00:10")), ("EUI304", "b", t("00:50")),
                        ("EUI174", "c", t("00:12"))])
    result = mark_hourly(path, datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 1, 1, 1, tzinfo=UTC))
    with connect(path) as db:
        assert dict(db.execute("SELECT name, hourly FROM items")) == {"a_V01": 1, "a_V02": 1, "b": 0, "c": 1}
    assert result["EUI"]["EUI304"] == 1


def test_the_nearest_choice_takes_the_304_nearest_each_phi_and_the_174_nearest_that_304():
    from heliodata.sci_archive import nearest_choice

    times = {"EUI304": [100.0, 500.0, 5000.0], "EUI174": [90.0, 520.0]}
    chosen = nearest_choice(times, [450.0, 480.0, 9000.0, 20000.0], 4000.0, "EUI304", ("EUI174",))
    # 450 and 480 both choose 500 (offsets 50 and 20: 20 kept); 9000 chooses 5000, and no 174 lies in [5000, 13000];
    # 20000 has no 304 within 4000.
    assert chosen == {"EUI304": {500.0: 20.0, 5000.0: -4000.0}, "EUI174": {520.0: 20.0}}


def test_phi_hourly_splits_unpaired_phi_into_dropped_by_the_rule_and_no_eui(tmp_path):
    from heliodata.sci_archive import phi_hourly

    path = tmp_path / "sci.sqlite3"
    base = datetime(2024, 1, 1, tzinfo=UTC).timestamp()
    with connect(path) as db:  # PHI at 00:10 (EUI 304 chosen at 00:05), 00:50 (EUI at 00:55 not chosen: 01:05 is), 05:00 (none)
        db.executemany("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated) VALUES (?,?,?,1,1,'t','{}','s',?,0)",
                       [("PHI", "p1", base + 600, None), ("PHI", "p2", base + 3000, None), ("PHI", "p3", base + 18000, None),
                        ("EUI304", "a", base + 300, 1), ("EUI304", "b", base + 3300, 0), ("EUI304", "c", base + 3900, 1)])
        out = phi_hourly(db, reach=400)
    assert out["EUI304"] == {"kept": 1, "rule": 1, "gap": 1, "median_s": 900.0, "max_s": 14100.0}


def test_the_union_rule_keeps_the_hourly_choice_and_the_pair_nearest_phi():
    from heliodata.sci_archive import kept

    rule = "hourly+phi-nearest"
    assert kept("EUI304", 1, {"phi-nearest": False}, rule) and kept("EUI174", 0, {"phi-nearest": True}, rule)
    assert not kept("EUI304", 0, {"phi-nearest": False}, rule) and kept("EUVI304", 1, {}, rule)


def test_fetch_http_never_replaces_a_file_already_at_its_target(tmp_path, monkeypatch):
    from heliodata import sci_fetch, sci_transfer

    target = tmp_path / "map" / "gong" / "mrzqs" / "mrzqs240101t0004c2279_000.fits.gz"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"moved original")
    monkeypatch.setattr(sci_transfer, "fetch_map_file", lambda url, path: (_ for _ in ()).throw(AssertionError("fetched")))
    assert sci_fetch.fetch_http("http", "https://gong.nso.edu/x.fits.gz", target)["status"] == "present"
    assert target.read_bytes() == b"moved original"


def test_progress_meter_follows_settled_rows_and_rates_this_run(monkeypatch):
    from heliodata import sci_fetch

    base = {"files": 4, "bytes": 1000.0, "held": 1, "held_bytes": 100.0, "nofile": 0, "failed": 1, "sizes": {"HMI": 300.0}, "lanes": {"jsoc": {"left_bytes": 900.0}}}
    monkeypatch.setattr(sci_fetch.time, "time", lambda: 1000.0)
    meter = sci_fetch.Progress(base)
    meter.settle(("HMI", "a", 0, "t", "{}", 0, None, 0), "downloaded", 500.0, "listed")  # planned 300 (typical), got 500
    meter.settle(("HMI", "b", 0, "t", "{}", 3, 200, 1), "failed", None, "failed")  # failed again: still left
    report = meter.report(now=1000.0 + 1800)
    assert (report["held"], report["held_bytes"], report["bytes"]) == (2, 600.0, 1200.0)
    assert (report["failed"], report["recent"]) == (1, 1)
    # the jsoc lane had 900 left: 300 planned for a is fetched, b stays left
    assert report["rate_bytes_s"] == 500 / 1800 and report["eta"] == 2800 + 600 / (500 / 1800) and "sizes" not in report
    assert report["lanes"]["jsoc"]["left_bytes"] == 600.0
    assert meter.report(now=1000.0 + 3601)["recent"] == 0


def test_run_downloads_every_lane_and_lists_jsoc_groups(tmp_path, monkeypatch):
    from heliodata import sci_fetch, sci_transfer

    path = tmp_path / "sci.sqlite3"
    rows = [("EUI304", "e", 1.0, "so/e.fits", {"kind": "soar", "url": "https://soar.esac.esa.int/x"}),
            ("EUVI304", "v", 2.0, "sta/v.fts", {"kind": "http", "url": "https://stereo-ssc.nascom.nasa.gov/v.fts"}),
            ("HMI", "h", 3.0, "sdo/h.fits", {"kind": "jsoc", "series": "hmi.M_720s", "segment": "magnetogram",
                                              "t_rec": "2024.01.01_00:00:00_TAI", "recnum": "7"})]
    with connect(path) as db:
        db.executemany("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated) "
                       "VALUES (?,?,?,1,0,?,?,'s',1,0)", [(k, n, o, t, json.dumps(s)) for k, n, o, t, s in rows])

    def write(target):
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x" * 10)
        return {"status": "downloaded"}

    monkeypatch.setattr(sci_fetch, "fetch_http", lambda kind, url, target: write(target))
    monkeypatch.setattr(sci_fetch, "fetch_eui", lambda name, url, target, size: write(target))
    monkeypatch.setattr(sci_fetch, "list_group", lambda *a: {"7": {}})
    monkeypatch.setattr(sci_transfer, "fetch_listed", lambda s, f, seg, p, r, target: write(target))
    tally = sci_fetch.run(path, "hourly+phi-nearest", root=tmp_path, progress=lambda line: None, workers=1)
    assert tally == {"downloaded": 3}
    with connect(path) as db:
        assert db.execute("SELECT COUNT(*) FROM items WHERE held=1").fetchone()[0] == 3


def test_stage_two_is_only_the_deferred_products():
    from heliodata.sci_archive import kept

    assert kept("AIA171", None, {}, "hourly+phi-nearest", 2) and not kept("HMI", None, {}, "hourly+phi-nearest", 2)
    assert not kept("AIA171", None, {}, "hourly+phi-nearest", 1)


def test_a_jsoc_limit_pauses_the_lane_and_spends_no_try(tmp_path, monkeypatch):
    from heliodata import sci_fetch, sci_transfer
    from heliodata.jsoc_guard import JsocLimitExceeded

    path = tmp_path / "sci.sqlite3"
    source = {"kind": "jsoc", "series": "hmi.M_720s", "segment": "magnetogram", "t_rec": "2024.01.01_00:00:00_TAI", "recnum": "7"}
    with connect(path) as db:
        db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated) VALUES "
                   "('HMI','h',3.0,1,0,'sdo/h.fits',?,'s',1,0)", (json.dumps(source),))
        db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated,state,tries,error) VALUES "
                   "('HMI','old',2.0,1,0,'sdo/o.fits',?,'s',1,0,'failed',1,'listing: JsocLimitExceeded: 1440 JSOC requests')",
                   (json.dumps({**source, "recnum": "8"}),))
    calls = []

    def listing(*a):
        calls.append(1)
        if len(calls) == 1:
            raise JsocLimitExceeded("1440 JSOC requests in the last hour")
        return {"7": {}, "8": {}}

    def write(*a):
        target = a[-1]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x")
        return {"status": "downloaded"}

    monkeypatch.setattr(sci_fetch, "GUARD_PAUSE_S", 0.1)
    monkeypatch.setattr(sci_fetch, "list_group", listing)
    monkeypatch.setattr(sci_transfer, "fetch_listed", write)
    tally = sci_fetch.run(path, "hourly+phi-nearest", root=tmp_path, progress=lambda line: None, workers=1)
    assert tally == {"downloaded": 2} and len(calls) == 2  # the old refused row was forgiven, the group listed again
    with connect(path) as db:
        assert db.execute("SELECT COUNT(*) FROM items WHERE held=1").fetchone()[0] == 2


def test_passes_run_until_the_stage_is_complete_or_stuck(tmp_path, monkeypatch):
    from heliodata import sci_fetch

    path = tmp_path / "sci.sqlite3"
    with connect(path) as db:
        db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated,state,tries) "
                   "VALUES ('HMI','h',3.0,1,0,'sdo/h.fits','{}','s',1,0,'failed',7)")  # failed often: still wanted
    with connect(path) as db:
        assert len(sci_fetch.wanted(db, "hourly+phi-nearest")) == 1
    tallies, slept = iter([{"failed": 1}, {"downloaded": 1}]), []

    def one_pass(path_, rule, **options):
        tally = next(tallies)
        if tally.get("downloaded"):
            with connect(path_) as db:
                db.execute("UPDATE items SET held=1, state='downloaded'")
        return tally

    monkeypatch.setattr(sci_fetch, "run", one_pass)
    result = sci_fetch.run_until_complete(path, "hourly+phi-nearest", rest_s=5, progress=lambda line: None, sleep=slept.append)
    assert result == {"complete": True, "passes": 2, "left": 0} and slept == [5]
    with connect(path) as db:
        db.execute("UPDATE items SET held=0, state='failed'")
    monkeypatch.setattr(sci_fetch, "run", lambda *a, **k: {"failed": 1})
    result = sci_fetch.run_until_complete(path, "hourly+phi-nearest", rest_s=5, idle_passes=2, progress=lambda line: None,
                                          sleep=slept.append)
    assert result == {"complete": False, "passes": 2, "left": 1}


def test_a_lane_failing_in_a_row_rests_before_its_next_file(tmp_path, monkeypatch):
    from heliodata import sci_fetch

    path = tmp_path / "sci.sqlite3"
    with connect(path) as db:
        db.executemany("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated) VALUES (?,?,?,1,0,?,?,'s',1,0)",
                       [("EUI304", f"e{i}", float(i), f"so/e{i}.fits", json.dumps({"kind": "soar", "url": f"https://soar.esac.esa.int/{i}"}))
                        for i in range(20)])
    started = []

    def drop(*args):
        started.append(time.time())
        time.sleep(0.02)
        raise ConnectionResetError("Remote end closed connection")

    lines = []
    monkeypatch.setattr(sci_fetch, "LANE_STREAK", 2)
    monkeypatch.setattr(sci_fetch, "LANE_PAUSE_S", 0.3)
    monkeypatch.setattr(sci_fetch, "fetch_eui", drop)
    tally = sci_fetch.run(path, "hourly+phi-nearest", root=tmp_path, progress=lines.append, workers=1)
    assert tally == {"failed": 20} and any("sidc: 2 failures in a row" in line for line in lines)
    # settling runs beside the workers, so a file or two may start before the rest begins; a later one waits for it
    assert max(b - a for a, b in zip(started, started[1:])) >= 0.25


def test_eui_comes_from_the_sidc_checked_against_the_soar_size(tmp_path, monkeypatch):
    from urllib.error import HTTPError

    from astropy.io import fits

    from heliodata import remote_products, sci_fetch, sci_transfer

    name = "solo_L2_eui-fsi174-image_20240104T120055160_V02.fits"
    assert sci_fetch.sidc_url(name) == sci_fetch.SIDC_L2 + "2024/01/04/" + name
    assert sci_fetch.sidc_url("solo_L2_phi-fdt-blos_20240104T120000_V01.fits.gz") is None
    import numpy as np

    good = tmp_path / "good.fits"
    fits.HDUList([fits.PrimaryHDU(), fits.CompImageHDU(np.arange(16, dtype=np.int16).reshape(4, 4))]).writeto(good, checksum=True)
    size = good.stat().st_size
    asked, soar = [], []
    monkeypatch.setattr(sci_transfer, "fetch_map_file", lambda url, path: (asked.append(url), path.write_bytes(good.read_bytes())))
    monkeypatch.setattr(remote_products, "_fetch_soar_fits", lambda url, path: (soar.append(url), {"status": "downloaded"})[1])
    target = tmp_path / "eui" / name
    assert sci_fetch.fetch_eui(name, "https://soar/x", target, size)["source"] == "sidc"
    assert target.read_bytes() == good.read_bytes() and asked == [sci_fetch.sidc_url(name)] and soar == []
    assert sci_fetch.fetch_eui(name, "https://soar/x", target, size)["status"] == "present"
    other = tmp_path / "eui" / "b" / name
    sci_fetch.fetch_eui(name, "https://soar/x", other, size + 1)  # SIDC serves another size: SOAR's file
    assert soar == ["https://soar/x"] and not other.exists() and not list(other.parent.glob("*.part"))

    def missing(url, path):
        raise HTTPError(url, 404, "Not Found", {}, None)

    monkeypatch.setattr(sci_transfer, "fetch_map_file", missing)
    sci_fetch.fetch_eui(name, "https://soar/y", tmp_path / "eui" / "c" / name, size)
    assert soar[-1] == "https://soar/y"

    def soar_down(url, path):
        raise ConnectionResetError("reset")

    monkeypatch.setattr(remote_products, "_fetch_soar_fits", soar_down)
    try:
        sci_fetch.fetch_eui(name, "https://soar/z", tmp_path / "eui" / "d" / name, size)
    except ConnectionResetError as exc:
        assert not sci_fetch.no_data(exc)  # SOAR down is worth another pass, not "no such file" from the SIDC's 404
    else:
        raise AssertionError("SOAR's failure was swallowed")


def test_eui_is_listed_from_the_sidc_catalogue_then_its_day_folders(tmp_path):
    import sqlite3
    from datetime import datetime, timezone

    from heliodata.sci_archive import list_sidc_eui

    catalog = tmp_path / "metadata.db"
    with sqlite3.connect(catalog) as cat:
        cat.execute('CREATE TABLE fits_file (filename TEXT PRIMARY KEY, level TEXT, "date-beg" TEXT, checksum TEXT, datasum TEXT)')
        cat.executemany("INSERT INTO fits_file VALUES (?,?,?,?,?)", [
            ("solo_L2_eui-fsi304-image_20260830T000020000_V02.fits", "L2", "2026-08-30T00:00:20", "c1", "11"),
            ("solo_L2_eui-fsi174-image-short_20260830T000050000_V02.fits", "L2", "2026-08-30T00:00:50", "c2", "22"),
            ("solo_L2_eui-fsi174-image_20260831T000055000_V02.fits", "L2", "2026-08-31T00:00:55", "c3", "33")])
    held = tmp_path / "sci/so/eui/L2/fsi304-image/soar-V02/2026/08/30/solo_L2_eui-fsi304-image_20260830T000020000_V02.fits"
    held.parent.mkdir(parents=True)
    held.write_bytes(b"x")
    days = []

    def folder(day):
        days.append(day.day)
        return ["solo_L2_eui-fsi174-image_20260901T010055000_V01.fits"] if day.day == 1 else []

    utc = timezone.utc
    items, note = list_sidc_eui(datetime(2026, 8, 1, tzinfo=utc), datetime(2026, 9, 2, tzinfo=utc), "eui-sidc:x", tmp_path,
                                catalog=catalog, day_listing=folder)
    by = {item["name"]: item for item in items}
    assert len(items) == 3 and days == [31, 1]  # the short exposure is left out; folders from the catalogue's last day
    first = by["solo_L2_eui-fsi304-image_20260830T000020000_V02.fits"]
    assert first["key"] == "EUI304" and "sidc-V02" in first["target"] and first["source"]["datasum"] == "11"
    late = by["solo_L2_eui-fsi174-image_20260901T010055000_V01.fits"]
    assert "sidc-V01" in late["target"] and late["source"]["datasum"] is None and late["source"]["kind"] == "sidc"




def test_a_download_the_jsoc_limit_refused_is_fetched_again_in_the_same_pass(tmp_path, monkeypatch):
    from heliodata import sci_fetch, sci_transfer
    from heliodata.jsoc_guard import JsocLimitExceeded

    path = tmp_path / "sci.sqlite3"
    source = {"kind": "jsoc", "series": "hmi.M_720s", "segment": "magnetogram", "t_rec": "2024.01.01_00:00:00_TAI", "recnum": "7"}
    with connect(path) as db:
        db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated) VALUES "
                   "('HMI','h',3.0,1,0,'sdo/h.fits',?,'s',1,0)", (json.dumps(source),))
    calls = []

    def write(*a):
        calls.append(1)
        if len(calls) == 1:
            raise JsocLimitExceeded("1440 JSOC requests in the last hour")
        target = a[-1]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x")
        return {"status": "downloaded"}

    monkeypatch.setattr(sci_fetch, "GUARD_PAUSE_S", 0.1)
    monkeypatch.setattr(sci_fetch, "list_group", lambda *a: {"7": {}})
    monkeypatch.setattr(sci_transfer, "fetch_listed", write)
    tally = sci_fetch.run(path, "hourly+phi-nearest", root=tmp_path, progress=lambda line: None, workers=1)
    assert tally == {"waiting": 1, "downloaded": 1} and len(calls) == 2


def test_scopes_keep_the_families_asked_for(tmp_path):
    from datetime import datetime, timezone

    from heliodata.sci_archive import list_phi_held, scopes

    utc = timezone.utc
    start, stop = datetime(2022, 1, 1, tzinfo=utc), datetime(2022, 3, 1, tzinfo=utc)
    names = [scope for scope, _ in scopes(start, stop, tmp_path)]
    assert "sdo:2022-01" in names and "phi-held:2022-01" not in names
    only = [scope for scope, _ in scopes(start, stop, tmp_path, only={"sdo", "euvi", "phi-held"})]
    assert sorted(only) == ["euvi:2022-01", "euvi:2022-02", "phi-held:2022-01", "phi-held:2022-02", "sdo:2022-01", "sdo:2022-02"]
    held = tmp_path / "sci/so/phi/L2/blos/R1/2022/02/01/solo_L2_phi-fdt-blos_20220201T000009_V02_0244010000.fits.gz"
    held.parent.mkdir(parents=True)
    held.write_bytes(b"x")
    items, _ = list_phi_held(datetime(2022, 2, 1, tzinfo=utc), stop, "phi-held:2022-02", tmp_path)
    assert [item["name"] for item in items] == [held.name] and items[0]["key"] == "PHI"


def test_the_hourly_choice_covers_rows_listed_before_start(tmp_path):
    from heliodata.sci_archive import mark_hourly

    path = tmp_path / "sci.sqlite3"
    early = datetime(2022, 6, 1, 0, 1, tzinfo=timezone.utc).timestamp()
    late = datetime(2025, 6, 1, 0, 1, tzinfo=timezone.utc).timestamp()
    with connect(path) as db:
        db.executemany("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated) VALUES ('EUVI304',?,?,1,0,'t','{}','s',0)",
                       [("a", early), ("b", late)])
    mark_hourly(path)
    with connect(path) as db:
        assert db.execute("SELECT name, hourly FROM items ORDER BY name").fetchall() == [("a", 1), ("b", 1)]


def test_euvi_missing_from_l0_ymd_comes_from_the_l0_tree(tmp_path, monkeypatch):
    from urllib.error import HTTPError

    from heliodata import remote_products, sci_fetch

    ymd = "https://stereo-ssc.nascom.nasa.gov/data/ins_data/secchi/L0_YMD/a/img/euvi/2022/04/09/20220409_000700_n4euA.fts"
    l0 = "https://stereo-ssc.nascom.nasa.gov/data/ins_data/secchi/L0/a/img/euvi/20220409/20220409_000700_n4euA.fts"
    assert sci_fetch.euvi_l0_url(ymd) == l0 and sci_fetch.euvi_l0_url("https://gong.nso.edu/a.fits") is None
    asked = []

    def fetch(url, path):
        asked.append(url)
        if "L0_YMD" in url:
            raise HTTPError(url, 404, "Not Found", {}, None)
        return {"status": "downloaded", "file": str(path)}

    monkeypatch.setattr(remote_products, "_fetch_soar_fits", fetch)
    assert sci_fetch.fetch_http("http", ymd, tmp_path / "a.fts")["status"] == "downloaded" and asked == [ymd, l0]

    def down(url, path):
        if "L0_YMD" in url:
            raise HTTPError(url, 404, "Not Found", {}, None)
        raise ConnectionResetError("reset")

    monkeypatch.setattr(remote_products, "_fetch_soar_fits", down)
    try:
        sci_fetch.fetch_http("http", ymd, tmp_path / "b.fts")
    except ConnectionResetError as exc:
        assert not sci_fetch.no_data(exc)
    path = tmp_path / "sci.sqlite3"
    with connect(path) as db:
        db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated,state,error) VALUES "
                   "('EUVI304','n',0,1,0,'t',?,'s',0,'nofile','HTTPError: HTTP Error 404: Not Found')", (json.dumps({"kind": "http", "url": ymd}),))
        assert sci_fetch.restore_euvi_l0_gaps(db) == 1


def test_a_row_listed_again_after_tries_does_not_lower_the_failed_count(tmp_path, monkeypatch):
    from heliodata import sci_fetch

    path, snap = tmp_path / "sci.sqlite3", tmp_path / "progress.json"
    with connect(path) as db:
        db.executemany("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,hourly,updated,state,tries) VALUES "
                       "('EUVI304',?,?,1,1,?,?,'s',1,0,?,1)",
                       [("a", 3600.0, "sta/a.fts", json.dumps({"kind": "http", "url": "https://stereo-ssc.nascom.nasa.gov/a.fts"}), "listed"),
                        ("b", 7200.0, "sta/b.fts", json.dumps({"kind": "http", "url": "https://stereo-ssc.nascom.nasa.gov/b.fts"}), "failed")])

    def write(kind, url, target):
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x")
        return {"status": "downloaded"}

    monkeypatch.setattr(sci_fetch, "fetch_http", write)
    sci_fetch.run(path, "hourly+phi-nearest", root=tmp_path, progress=lambda line: None, workers=1, snapshot=snap)
    assert json.loads(snap.read_text(encoding="utf-8"))["failed"] == 0  # b was the one failure; a (tries 1, listed) was not


def test_coverage_counts_the_plan_held_days_folders_and_gaps(tmp_path, monkeypatch):
    from heliodata.sci_archive import coverage

    monkeypatch.setattr(sci_archive, "phi_flags", lambda db: lambda key, observed: {})
    day = lambda d, h=0: datetime(2024, 1, d, h, tzinfo=UTC).timestamp()  # noqa: E731
    path = tmp_path / "sci.sqlite3"
    with connect(path) as db:
        rows = [("HMI", f"h{d}", day(d), f"sci/sdo/hmi/M_720s/jsoc/2024/01/{d:02d}/h{d}.fits", int(d != 5), "downloaded" if d != 5 else "failed", None)
                for d in (1, 2, 5, 9)]
        rows += [("EUVI304", "e1", day(1), "sci/sta/euvi/L0/304/ssc/2024/01/01/e1.fts", 1, "held", 1),
                 ("EUVI304", "e2", day(2), "sci/sta/euvi/L0/304/ssc/2024/01/02/e2.fts", 0, "listed", 0)]  # not in the hourly choice
        db.executemany("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,held,state,hourly,updated) "
                       "VALUES (?,?,?,1,1,?,'{}','s',?,?,?,0)", rows)
        db.execute("INSERT INTO scopes VALUES ('sdo:2024-01', 0, 4, 'HMI 4 kept, 7 QUALITY != 0; AIA not listed', NULL)")
    out = coverage(path)
    hmi = out["HMI"]
    assert (hmi["planned"], hmi["held"], hmi["missing"], hmi["quality_rejected"]) == (4, 3, {"failed": 1}, 7)
    assert (hmi["first"], hmi["last"], hmi["first_held"], hmi["last_held"]) == ("2024-01-01", "2024-01-09", "2024-01-01", "2024-01-09")
    assert (hmi["span_days"], hmi["planned_days"], hmi["held_days"]) == (9, 4, 3)
    assert hmi["folders"] == {"sci/sdo/hmi/M_720s/jsoc": [4, 3]} and hmi["years"] == {"2024": [4, 3]}
    assert hmi["gaps"] == 1 and hmi["longest_gaps"] == [{"from": "2024-01-02", "to": "2024-01-09", "days": 7.0, "planned_inside": 1}]
    assert out["EUVI304"]["planned"] == 1 and out["EUVI304"]["gaps"] == 0
    assert list(coverage(path, keys=("EUVI304",))) == ["EUVI304"]


