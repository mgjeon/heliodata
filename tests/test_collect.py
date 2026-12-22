import json
import sqlite3
import threading
import time
from datetime import UTC, datetime

import pytest

from heliodata import (
    bulk_read,
    collect,
    collect_runs,
    jsoc,
    on_demand,
    raw_catalog,
    sci_archive,
    sci_fetch,
)


@pytest.mark.parametrize("rates,expected", [([105], 3), ([160, 165], 6), ([180, 270], 12), ([160, None], 6)])
def test_phi_trial_selection(monkeypatch, rates, expected):
    left = [100_000_000]
    clock = [0]
    calls = []

    def run(path, rule, *, workers, limit, **kwargs):
        rate = rates[len(calls)]
        calls.append(workers["soar"])
        clock[0] += 100
        left[0] -= (rate or 230) * 100000
        return {"downloaded": limit} if rate else {"failed": 1, "downloaded": limit - 1}

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(sci_fetch, "run", run)
    monkeypatch.setattr(collect, "tally", lambda *a: {"left_bytes_known": left[0]})
    assert collect._phi_trials(None, ["scope"], 100, {}, lambda *a, **kw: None, print) == expected
    assert calls == [6, 12][:len(rates)]


def test_soar_gate_spaces_small_downloads(monkeypatch):
    now = [10.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    wait = collect._soar_start_gate()
    wait()
    wait()
    assert now[0] == pytest.approx(11.8)
    now[0] += 10
    wait()
    assert now[0] == pytest.approx(21.8)


@pytest.fixture(autouse=True)
def _own_locks(tmp_path, monkeypatch):
    monkeypatch.setattr(collect, "LOCKS", tmp_path / "locks")
    monkeypatch.setattr(bulk_read, "LOCKS", tmp_path / "locks")


def test_an_address_outside_approvals_stops_before_listing_and_says_to_ask_the_user(monkeypatch, capsys):
    called = []
    monkeypatch.setattr(collect, "store", lambda *a: called.append(a))
    code = collect.main(["--by", "merona", "files", "https://example.org/data/a.fits"])
    assert code == 2 and not called
    error = capsys.readouterr().err
    assert "approvals.toml" in error and "ask the user" in error.lower()


def test_provider_files_keep_their_provider_path_under_archive():
    target = collect.file_target("https://spdf.gsfc.nasa.gov/pub/data/omni/low_res_omni/omni2_2019.dat")
    assert target.as_posix() == "archive/spdf.gsfc.nasa.gov/pub/data/omni/low_res_omni/omni2_2019.dat"
    with pytest.raises(ValueError):
        collect.file_target("https://spdf.gsfc.nasa.gov/pub/data/../x.dat")
    with pytest.raises(ValueError):
        collect.file_target("https://spdf.gsfc.nasa.gov/")
    row = raw_catalog.describe(None, "f-raw/" + target.as_posix(), 10, 1.0)
    assert row[2] == "series" and row[7] == "spdf.gsfc.nasa.gov"


def test_jsoc_record_sets_list_each_segment_to_f_with_the_record_set_for_the_fetch(monkeypatch):
    jsoc._SERIES_STRUCT["aia.lev1_euv_12s"] = {"segments": [{"name": "image"}, {"name": "spikes"}],
                                               "keywords": [{"name": "T_REC"}, {"name": "T_OBS"}, {"name": "WAVELNTH"}]}
    asked = []

    def rows(ds, key):
        asked.append((ds, key))
        return [{"T_REC": "2011-10-01T12:00:02Z", "T_OBS": "2011-10-01T12:00:02.62Z", "WAVELNTH": "211", "*recnum*": "123"}]

    monkeypatch.setattr(sci_archive, "_rows", rows)
    ds = "aia.lev1_euv_12s[2011-10-01T12:00:00Z/12s][211]"
    items, note = collect.jsoc_items(ds, ["image"], "collect:x:1:0")
    assert asked == [(ds, "T_REC,T_OBS,WAVELNTH,*recnum*")]
    [item] = items
    assert item["name"] == "aia.lev1_euv_12s.123.image.fits"
    assert item["target"] == "f-raw/sci/sdo/aia/lev1_euv_12s/211/jsoc/2011/10/01/aia.lev1_euv_12s.123.image.fits"
    assert item["source"]["ds"] == ds and "1 records" in note
    with pytest.raises(ValueError, match="no segment"):
        collect.jsoc_items(ds, ["magnetogram"], "s")


def test_a_record_set_too_large_is_refused_with_how_to_split(monkeypatch):
    jsoc._SERIES_STRUCT["hmi.m_720s"] = {"segments": [{"name": "magnetogram"}], "keywords": [{"name": "T_REC"}]}
    monkeypatch.setattr(sci_archive, "_rows", lambda ds, key: [{}] * (collect.MAX_RECORDS + 1))
    with pytest.raises(ValueError, match="split"):
        collect.jsoc_items("hmi.M_720s[2011.10.01_TAI/100d]", None, "s")


def test_jsoc_groups_of_an_aia_record_set_need_no_wavelength_in_the_key():
    source = {"kind": "jsoc", "series": "aia.lev1_euv_12s", "recnum": "1", "segment": "image", "t_rec": "2011-10-01T12:00:02Z",
              "ds": "aia.lev1_euv_12s[2011-10-01T12:00:00Z/12s][211]"}
    groups = sci_fetch.jsoc_groups([("aia.lev1_euv_12s", "n", 0.0, "t", json.dumps(source), 0)])
    assert list(groups) == [("aia.lev1_euv_12s", "image", "", source["ds"])]


def _catalogue_holds(root, relative):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * 10)
    raw_catalog.register([path], root)


def test_a_planned_request_counts_held_files_and_downloads_nothing(monkeypatch, _isolated_raw_archive):
    root = _isolated_raw_archive
    _catalogue_holds(root, "map/gong/mrzqs/2019/08/18/mrzqs190818t0004c2221_349.fits.gz")

    def lister(name, first, stop, scope):
        return [{"key": "gong-zqs", "name": name_, "observed": first.timestamp(), "bytes": None, "exact": 0,
                 "target": f"map/gong/mrzqs/2019/08/18/{name_}", "source": {"kind": "http", "url": "https://gong.nso.edu/x/" + name_},
                 "scope": scope} for name_ in ("mrzqs190818t0004c2221_349.fits.gz", "mrzqs190818t0104c2221_349.fits.gz")], "2"

    monkeypatch.setitem(collect.PRODUCTS, "GONG-zqs", ("month", lambda *a: (collect._keyed("GONG-zqs", lister(*a)[0]), "2"), ""))
    monkeypatch.setattr(sci_fetch, "run_until_complete", lambda *a, **k: pytest.fail("a plan downloads nothing"))
    parsed = collect.main(["--by", "merona", "--plan", "product", "GONG-zqs", "--start", "2019-08-18", "--stop", "2019-08-19"])
    assert parsed == 0
    assert not (collect.LOCKS / collect_runs.DB_NAME).exists()
    with sqlite3.connect(on_demand.database(root)) as db:
        rows = db.execute("SELECT key, held, target, scope FROM items ORDER BY name").fetchall()
    assert [(key, held) for key, held, _, _ in rows] == [("GONG-zqs", 1), ("GONG-zqs", 0)]
    assert all(target.startswith("f-raw/map/gong/") and scope.startswith("collect:merona:") for _, _, target, scope in rows)


def test_a_request_fetches_only_its_own_rows(monkeypatch, _isolated_raw_archive):
    root = _isolated_raw_archive
    path = on_demand.database(root)
    item = {"key": "k", "observed": 0.0, "bytes": None, "exact": 0, "target": "f-raw/archive/h/a", "source": {"kind": "http", "url": "u"}}
    collect.store(path, "mine", [dict(item, name="a")], "")
    collect.store(path, "other", [dict(item, name="b")], "")
    with sqlite3.connect(path) as db:
        assert [row[1] for row in sci_fetch.wanted(db, "all", scopes=("mine",))] == ["a"]
        assert len(sci_fetch.wanted(db, "all")) == 2


def test_live_progress_and_final_counts_survive_another_project_request(monkeypatch, _isolated_raw_archive):
    root = _isolated_raw_archive
    path = on_demand.database(root)
    base = "https://spdf.gsfc.nasa.gov/pub/data/omni/low_res_omni/"
    first, second = base + "omni2_2019.dat", base + "omni2_2020.dat"
    _catalogue_holds(root, "f-raw/" + collect.file_target(first).as_posix())

    def current():
        return collect_runs.recent(collect.LOCKS, path, time.time())

    def transfer(kind, url, target):
        assert url == second
        [active] = current()
        assert active["phase"] == "fetching"
        assert active["counts"] == dict(held=1, left=1, files=2, nofile=0, failed=0, errors=0)
        assert "https://" not in json.dumps(active)
        target.write_bytes(b"local test data")

    monkeypatch.setattr(sci_fetch, "fetch_http", transfer)
    assert current() == []
    assert collect.main(["--by", "merona", "files", first, second]) == 0
    assert collect.main(["--by", "phomap", "files", second]) == 0
    reports = {run["project"]: run for run in current()}
    assert reports["merona"]["counts"]["held"] == 2
    assert reports["phomap"]["counts"]["held"] == 1
    assert all(row["phase"] == "done" for row in reports.values())
    assert collect_runs.recent(collect.LOCKS, path, time.time() + 3601) == []


def test_remaining_time_uses_only_recent_completions_for_this_run(tmp_path):
    path = tmp_path / "items.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE items(scope, state, updated)")
        db.executemany("INSERT INTO items VALUES(?,?,?)", [
            ("a", "downloaded", 100), ("a", "downloaded", 950), ("a", "held", 970),
            ("a", "downloaded", 960), ("a", "nofile", 980), ("b", "downloaded", 985),
        ])
    assert collect_runs.remaining_seconds(path, ["a"], 951, 990, 10) == 300
    assert collect_runs.remaining_seconds(path, ["a"], 0, 1010, 10) == 300
    assert collect_runs.remaining_seconds(path, ["a"], 970, 990, 10) is None
    assert collect_runs.remaining_seconds(path, ["a"], 0, 1300, 10) is None


def test_waiting_and_interrupted_requests_are_distinct(_isolated_raw_archive):
    from argparse import Namespace

    path = on_demand.database(_isolated_raw_archive)
    args = Namespace(what="product", name="GONG-zqs", by="merona", plan=False)

    def current():
        return collect_runs.recent(collect.LOCKS, path, time.time())

    with collect_runs.track(collect.LOCKS, path, args, "collect:merona:x", 3) as update:
        update("listing", listed=1)
        with pytest.raises(KeyboardInterrupt):
            with collect_runs.track(collect.LOCKS, path, args, "collect:merona:x", 3):
                assert [r["phase"] for r in current()] == ["listing", "waiting"]
                raise KeyboardInterrupt
        assert {r["phase"] for r in current()} == {"listing", "stopped"}
        update("done", final=True)


def test_broken_progress_database_does_not_prevent_collection(monkeypatch, _isolated_raw_archive):
    root = _isolated_raw_archive
    url = "https://spdf.gsfc.nasa.gov/pub/data/omni/low_res_omni/omni2_2019.dat"
    _catalogue_holds(root, "f-raw/" + collect.file_target(url).as_posix())
    monkeypatch.setattr(sci_fetch, "fetch_http", lambda *a: pytest.fail("the file is already held"))
    collect.LOCKS.mkdir()
    (collect.LOCKS / collect_runs.DB_NAME).write_bytes(b"not sqlite")
    assert collect.main(["--by", "merona", "files", url]) == 0


def test_single_url_checks_exact_path_and_approval(_isolated_raw_archive, monkeypatch, capsys):
    root = _isolated_raw_archive
    base = "https://spdf.gsfc.nasa.gov/pub/data/omni/"
    args = ["--by", "merona", "files", "--single"]
    assert collect.main(args + ["https://example.org/x.dat"]) == 2
    with pytest.raises(SystemExit):
        collect.main(args + [base + "a.dat", base + "b.dat"])
    _catalogue_holds(root, "f-raw/" + collect.file_target(base + "other/x.dat").as_posix())
    requests = []

    def fetch(kind, url, target):
        requests.append(url)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("sample")

    monkeypatch.setattr(sci_fetch, "fetch_http", fetch)
    monkeypatch.setattr(collect, "one_at_a_time", lambda *a: pytest.fail("bulk lock"))
    assert collect.main(["--plan", *args, base + "x.dat", base + "other/x.dat"]) == 0
    assert json.loads(capsys.readouterr().out)["plan"] == {"files": 2, "held": 1, "left": 1}
    assert not requests
    for _ in range(2):
        assert collect.main(args + [base + "x.dat"]) == 0
    assert requests == [base + "x.dat"]


def test_scoreboard_keeps_nonarrivals_and_dates_each_archive(_isolated_raw_archive, monkeypatch):
    from heliodata import lookup, series

    args = ["--by", "merona", "cme-scoreboard", "2024", "--through", "2024-03-31"]
    fetch = series.collect
    seen = []

    def provider(url):
        seen.append(url)
        return json.dumps([{"cmeID": "2024-03-31T23:59:00-CME-001", "observedTime": "2024-03-31T23:59Z",
                            "noArrivalObserved": True, "arrivalTime": None, "predictions": []}]).encode()

    monkeypatch.setattr(series, "collect", lambda rows, **kw: fetch(rows, fetch=provider, **kw))
    assert collect.main(["--plan", *args]) == 0 and not seen
    for _ in range(2):
        assert collect.main(args) == 0
    assert len(seen) == 1 and "CMEtimeStart=2024-01-01&CMEtimeEnd=2024-03-31" in seen[0]
    assert "skipNoArrivalObservedCMEs=false" in seen[0]
    name = "earth_cme_scoreboard_20240331.json"
    assert lookup.held_names([name]) == {name}
    with pytest.raises(ValueError, match="selected year"):
        collect.main([*args[:-1], "2025-01-01"])
    with pytest.raises(ValueError):
        collect.main([*args[:-1], "2024-02-29"])
    assert not lookup.held_names(["earth_cme_scoreboard_20240229.json"])


def test_donki_month_is_complete_validated_and_registered(_isolated_raw_archive, monkeypatch):
    from heliodata import lookup, series

    args = ["--by", "merona", "donki-ips", "2024-02"]
    fetch = series.collect
    seen = []

    def provider(url):
        seen.append(url)
        return b'[{"activityID": "shock", "eventTime":"2024-02-02T02:00Z"}]'

    monkeypatch.setattr(series, "collect", lambda rows, **kw: fetch(rows, fetch=provider, **kw))
    assert collect.main(["--plan", *args]) == 0 and not seen
    for _ in range(2):
        assert collect.main(args) == 0
    assert len(seen) == 1 and "endDate=2024-02-29" in seen[0]
    assert lookup.held_names(["donki_ips_202402.json"]) == {"donki_ips_202402.json"}
    with pytest.raises(ValueError, match="completed month"):
        collect.main([*args[:-1], "2098-11"])
    monkeypatch.setattr(series, "collect", lambda rows, **kw: fetch(rows, fetch=lambda url: b'{}', **kw))
    with pytest.raises(ValueError):
        collect.main([*args[:-1], "2024-03"])
    assert not lookup.held_names(["donki_ips_202403.json"])


def test_distinct_provider_folders_can_have_same_filename(_isolated_raw_archive):
    root = _isolated_raw_archive
    db_path = on_demand.database(root)
    base = "https://iswa.ccmc.gsfc.nasa.gov/iswa_data_tree/model/solar/WSA6/"
    urls = [base + r + "/WSA_OUT/wsa_map.fits" for r in ("R5.0", "R21.5")]
    items, note = collect.file_items(urls, "both")
    collect.store(db_path, "first", items[:1], note)
    _catalogue_holds(root, items[0]["target"])
    collect.mark_present(db_path, root, ["first"])
    collect.store(db_path, "both", items, note)
    collect.store(db_path, "both", items[::-1], note)
    with sqlite3.connect(db_path) as db:
        rows = db.execute("SELECT target,source,held FROM items").fetchall()
    assert len(rows) == 2
    assert {p: (json.loads(s)["url"], h) for p, s, h in rows} == {
        items[0]["target"]: (urls[0], 1), items[1]["target"]: (urls[1], 0)}


def test_a_file_that_is_not_fits_is_kept_as_served(monkeypatch, tmp_path):
    from heliodata import sci_transfer

    monkeypatch.setattr(sci_transfer, "fetch_map_file", lambda url, path: path.write_text("year doy hour"))
    target = tmp_path / "omni2_2019.dat"
    assert sci_fetch.fetch_http("http", "https://spdf.gsfc.nasa.gov/pub/data/omni2_2019.dat", target)["status"] == "downloaded"
    assert target.read_text() == "year doy hour"


def test_named_products_include_every_on_demand_kind():
    for name in ("GONG-zqs", "ADAPT-gong", "ADAPT-gong-noon", "PHI-bmag", "PHI-LL02-icnt-soar", "MDI", "HMI-synoptic", "AIA171-noon"):
        collect.product_kind(name)
    with pytest.raises(ValueError, match="collect jsoc"):
        collect.product_kind("nothing")
    assert collect.periods("year", datetime(2019, 6, 1, tzinfo=UTC), datetime(2021, 1, 1, tzinfo=UTC))[-1][0].year == 2020


def test_a_second_bulk_reader_of_a_drive_waits_for_the_first():
    events = []
    with bulk_read.bulk_read("D:", by="first", progress=events.append):
        assert bulk_read.status()["D:"]["by"] == "first" and bulk_read.status()["E:"] is None

        def second():
            with collect.one_at_a_time("bulk-read-D", "second", events.append, poll=0.05):
                events.append("second reads")

        thread = threading.Thread(target=second)
        thread.start()
        time.sleep(0.3)
        assert "second reads" not in events and any("held by" in str(e) and "first" in str(e) for e in events)
    thread.join(5)
    assert events[-1] == "second reads"
    with pytest.raises(ValueError):
        bulk_read.drive_of("C:")


def test_the_throttle_keeps_the_average_rate():
    clock, slept = [0.0], []
    throttle = bulk_read.Throttle(100.0, clock=lambda: clock[0], sleep=slept.append)  # capped at 50 MB/s
    throttle(0)
    throttle(100_000_000)
    assert slept == [pytest.approx(2.0)]
