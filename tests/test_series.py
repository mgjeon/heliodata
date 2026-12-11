from datetime import date

import pytest

from heliodata import raw_catalog, series


def test_store_writes_once_and_keeps_only_the_latest_bytes(tmp_path):
    relative = "series/gfz/kp/Kp.txt"
    assert series.store(tmp_path, relative, b"one") == "new"
    assert series.store(tmp_path, relative, b"one") == "held"
    assert series.store(tmp_path, relative, b"two") == "replaced"
    assert (tmp_path / relative).read_bytes() == b"two"
    assert not (tmp_path / "superseded").exists()


def test_collect_tries_fallback_urls_and_skips_settled_files(tmp_path):
    calls = []

    def fetch(url):
        calls.append(url)
        if url.endswith("final"):
            raise OSError("404")
        return b"(PROVISIONAL) data" if url.endswith("provisional") else b"(FINAL) data"

    item = series.Item(("a/final", "a/provisional"), "series/kyoto/dst/2026/dst_202611.txt", 24.0, None, series.dst_final)
    assert series.collect([item], tmp_path, fetch=fetch)["new"] == 1
    assert calls == ["a/final", "a/provisional"]
    # Not final yet and due again: checked on the next update.
    (tmp_path / item.target).write_bytes(b"(FINAL) data")
    assert series.collect([item], tmp_path, fetch=fetch)["skipped"] == 1


def test_collect_counts_a_failure_without_stopping(tmp_path, capsys):
    def fetch(url):
        raise OSError("down")

    items = [series.Item("x", "series/p/a.txt"), series.Item("y", "series/p/b.txt")]
    assert series.collect(items, tmp_path, fetch=fetch)["failed"] == 2
    assert "failed x" in capsys.readouterr().out


def test_dst_page_gives_the_wdc_table():
    page = (b"<html><pre class='data'>\n<!-- part -->\n   WDC for Geomagnetism, Kyoto\n"
            b"   Hourly Equatorial Dst Values (FINAL)\nDAY\n 1  -5\n</pre></html>")
    text = series.dst_text(page)
    assert text.startswith(b"WDC for Geomagnetism") and b"<!--" not in text and b"(FINAL)" in text
    with pytest.raises(ValueError):
        series.dst_text(b"<html>no table</html>")


def test_products_cover_months_years_and_start_dates():
    months = list(series.months(date(2017, 11, 15), date(2018, 2, 1)))
    assert months == [date(2017, 11, 1), date(2017, 12, 1), date(2018, 1, 1)]
    omni = list(series.items("omni-hro-1min", date(2017, 7, 1), date(2017, 8, 1)))
    assert [i.target for i in omni] == ["series/spdf/omni-hro-1min/2017/omni_hro_1min_20170701_v01.cdf"]
    donki = list(series.items("donki-cme", date(2024, 1, 1), date(2024, 3, 15)))
    assert [i.target.rsplit("_", 1)[-1] for i in donki] == ["202401.json", "202402.json", "202403.json"]
    assert "startDate=2024-02-01&endDate=2024-02-29" in donki[1].url and "endDate=2024-03-14" in donki[2].url
    psp = [i for i in series.items("horizons", date(2017, 1, 1), date(2019, 1, 1)) if "/psp/" in i.target]
    assert [i.target.rsplit("_", 1)[-1] for i in psp] == ["2018.txt"] and "START_TIME='2018-08-13'" in psp[0].url


def test_catalog_lists_series_files_with_provider_product_and_day():
    row = raw_catalog.describe(None, "series/spdf/omni-hro-1min/2017/omni_hro_1min_20170701_v01.cdf", 10, 1.0)
    assert row[2:4] == ("series", "series") and row[6:8] == ("omni-hro-1min", "spdf")
    assert row[9] == "current" and row[11] == "2017-07-01"
    old = raw_catalog.describe(None, "superseded/series/gfz/kp/variants/abcdef012345/Kp_ap_since_1932.txt", 10, 1.0)
    assert old[2] == "series" and old[9] == "superseded" and old[10] == 1 and old[11] is None
    assert raw_catalog.describe(None, "nrt/notes/readme.txt", 10, 1.0) is None


def test_a_refusal_is_not_retried_but_a_server_error_is():
    from urllib.error import HTTPError

    calls = []

    def opener(code):
        def open_(request, timeout):
            calls.append(code)
            raise HTTPError(request.full_url, code, "x", {}, None)
        return open_

    for code, tries in ((429, 1), (503, 3)):
        calls.clear()
        with pytest.raises(HTTPError):
            series.get(f"https://example.invalid/{code}", sleep=lambda s: None, opener=opener(code))
        assert len(calls) == tries


def test_catalog_lists_e_sdo_steps_maps_and_pointing():
    row = raw_catalog.describe(None, "e-sdo/disk/20101022_120000/aia_171.fits", 10, 1.0)
    assert row[2:8] == ("observation", "sci", "SDO", "AIA", "171", "JSOC")
    assert row[11] == "2010-10-22" and row[12] == 1287748800.0
    hmi = raw_catalog.describe(None, "e-sdo/disk/20101022_120000/hmi_conf_disambig.fits", 10, 1.0)
    assert hmi[5:7] == ("HMI", "conf_disambig")
    rotation = raw_catalog.describe(None, "e-sdo/map/CR2097/mr_polfil.fits", 10, 1.0)
    assert rotation[5:9] == ("HMI", "synoptic-mr-polfil", "JSOC", "CR2097")
    assert raw_catalog.describe(None, "e-sdo/map/CR2097/mr.json", 10, 1.0) is None
    pointing = raw_catalog.describe(None, "series/jsoc/aia-master-pointing/20110101/pointing.ecsv", 10, 1.0)
    assert pointing[2] == "series" and pointing[6:8] == ("aia-master-pointing", "jsoc") and pointing[11] == "2011-01-01"


def test_a_set_finds_its_members_by_path_now_and_by_sha256_after_moves(tmp_path):
    root = tmp_path / "raw"
    for relative in ("e-sdo/disk/20110101_000000/aia_171.fits", "e-sdo/disk/20110101_000000/aia_193.fits"):
        (root / relative).parent.mkdir(parents=True, exist_ok=True)
        (root / relative).write_bytes(b"x" * 30000)
    raw_catalog.sync(root, progress=lambda line: None)
    raw_catalog.add_to_set("aisfm-4.1-train", [("E:/sdo/disk/20110101_000000/aia_171.fits", "abc",
                                                "e-sdo/disk/20110101_000000/aia_171.fits")], root)
    found = raw_catalog.find(root, member_of="aisfm-4.1-train")
    assert [row["path"] for row in found] == ["e-sdo/disk/20110101_000000/aia_171.fits"]
    # The same bytes held elsewhere (the copy that stays after de-duplication) are found by SHA-256.
    import sqlite3
    with sqlite3.connect(raw_catalog.database(root)) as db:
        db.execute("UPDATE files SET sha256='abc' WHERE path LIKE '%aia_193.fits'")
        db.execute("UPDATE sets SET path=NULL")
    assert [row["observation"] for row in raw_catalog.find(root, member_of="aisfm-4.1-train")] == ["193"]
    assert raw_catalog.find(root, member_of="other") == []


def test_a_rate_limit_stops_that_host_for_the_rest_of_the_run(tmp_path):
    from urllib.error import HTTPError

    calls = []

    def fetch(url):
        calls.append(url)
        if "limited" in url:
            raise HTTPError(url, 429, "Too Many Requests", {}, None)
        return b"ok"

    items = [series.Item(f"https://limited.example/{n}", f"series/p/{n}.json") for n in range(3)]
    items.append(series.Item("https://other.example/x", "series/q/x.json"))
    counts = series.collect(items, tmp_path, fetch=fetch, progress=lambda line: None)
    assert calls == ["https://limited.example/0", "https://other.example/x"]
    assert counts["failed"] == 1 and counts["skipped"] == 2 and counts["new"] == 1


def test_a_personal_nasa_key_is_used_but_never_shown(monkeypatch):
    from urllib.error import HTTPError

    monkeypatch.setenv("NASA_API_KEY", "secret123")
    seen = []

    def opener(request, timeout):
        seen.append(request.full_url)
        raise HTTPError(request.full_url, 400, "Bad Request", {}, None)

    url = "https://api.nasa.gov/DONKI/CMEAnalysis?startDate=2017-01-01&api_key=DEMO_KEY"
    with pytest.raises(HTTPError) as error:
        series.get(url, sleep=lambda s: None, opener=opener)
    assert seen == [url.replace("DEMO_KEY", "secret123")]
    assert "secret123" not in f"{error.value} {error.value.url} {error.value.filename}"
    assert series.with_key("https://other.example/x?api_key=DEMO_KEY").endswith("DEMO_KEY")


def test_horizons_soho_and_stereo_b_stop_at_contact_loss():
    targets = [i.target for i in series.items("horizons", date(2010, 1, 1), date(2026, 12, 9))]
    stb = sorted(t for t in targets if "/stereo-b/" in t)
    assert stb[0].endswith("horizons_stereo-b_2010.txt") and stb[-1].endswith("horizons_stereo-b_2014.txt") and len(stb) == 5
    assert sum("/soho/" in t for t in targets) == 17


def test_merona_chain_products_list_the_asked_periods_on_f(monkeypatch):
    pages = {
        "WSA5.X/R21.5/WSA_VEL/GONG_Z/2019/09/": '<a href="?C=N;O=D">Name</a><a href="/iswa/">Parent</a>'
                                                 '<a href="vel_201909010014R000_gong_z.fits">v</a>',
        "swpc_wsaenlil_bkg/2021/09/": "<IsTruncated>false</IsTruncated><Key>SWPC/Models/ENLIL/swpc_wsaenlil_bkg/2021/09/"
                                       "swpc_wsaenlil_bkg_20210930_0000.tar.gz</Key><Key>SWPC/Models/ENLIL/swpc_wsaenlil_bkg/"
                                       "2021/09/swpc_wsaenlil_bkg_20211001_0000.tar.gz</Key>",
        "solar-orbiter/coho1hr_magplasma/2021/": '<a href="solo_coho1hr_merged_mag_plasma_20210801_v01.cdf">a</a>'
                                                 '<a href="solo_coho1hr_merged_mag_plasma_20210901_v01.cdf">b</a>',
    }

    def fake_get(url, **_):
        return next((page for key, page in pages.items() if key in url), "").encode()

    monkeypatch.setattr(series, "get", fake_get)
    wsa = list(series.items("ccmc-wsa", date(2019, 9, 1), date(2019, 10, 1)))
    assert [i.target for i in wsa] == ["f-raw/series/ccmc/wsa/WSA5.X/R21.5/WSA_VEL/GONG_Z/2019/09/vel_201909010014R000_gong_z.fits"]
    bkg = list(series.items("ncei-wsaenlil-bkg", date(2021, 9, 1), date(2021, 10, 1)))
    assert [i.target for i in bkg] == ["f-raw/series/ncei/swpc-wsaenlil-bkg/2021/09/swpc_wsaenlil_bkg_20210930_0000.tar.gz"]
    solo = [i.target for i in series.items("coho1hr", date(2021, 1, 1), date(2022, 1, 1)) if "solo" in i.target]
    assert solo == ["f-raw/series/spdf/coho1hr-solo/2021/solo_coho1hr_merged_mag_plasma_20210901_v01.cdf"]
    row = raw_catalog.describe(None, wsa[0].target, 1000, 1.0)
    assert row[2:4] == ("series", "series") and row[6:8] == ("wsa", "ccmc")


def test_ts05_keeps_only_archives_that_open():
    import io
    import zipfile

    import pytest

    from heliodata import series

    good = io.BytesIO()
    member = "2025_OMNI_5m_with_TS05_variables.dat"
    with zipfile.ZipFile(good, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, "x")
    assert series.zip_only(good.getvalue()) == good.getvalue()
    invalid_deflate = bytearray(good.getvalue())
    invalid_deflate[30 + len(member)] = 0x07  # Reserved DEFLATE block type, after the local ZIP header and filename.
    for bad in (b"<!doctype html><html></html>", good.getvalue()[:-30] + b"\0" * 30, invalid_deflate):
        with pytest.raises(ValueError):
            series.zip_only(bad)
