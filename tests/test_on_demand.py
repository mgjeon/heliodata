import json
import sqlite3
from datetime import UTC, datetime

from heliodata import on_demand, raw_catalog, sci_archive


def test_phi_fdt_v03_product_scope(monkeypatch):
    def tap(query):
        product = query.split("phi-fdt-")[1].split("_")[0]
        assert product != "stokes" and "_V03%" in query
        if "count(*)" in query:
            return [{"n": 2, "b": 6000}], ""
        return [{"file_name": f"solo_L2_phi-fdt-{product}_{stamp}_V03_0000000001.fits", "file_size": 3000}
                for stamp in ("20220408T000000", "20241218T031503")], ""

    monkeypatch.setattr(sci_archive, "_tap", tap)
    start = datetime(2022, 4, 8, tzinfo=UTC)
    stop = datetime(2026, 8, 16, tzinfo=UTC)
    rows, _ = on_demand.list_phi_fdt_v03("", start, stop, "request")
    assert len(rows) == 14
    assert {r["key"] for r in rows} == {"PHI-" + k for k in "blos bmag binc bazi bamb icnt vlos".split()}
    assert all("/R5/" in r["target"] if "20220408" in r["name"] else "/R4/" in r["target"] for r in rows)
    assert all(r["target"].startswith("f-raw/") and r["scope"] == "request" for r in rows)
    before, _ = on_demand.list_phi_fdt_v03("", start, datetime(2024, 12, 18, 3, 15, 3, tzinfo=UTC), "request")
    assert len(before) == 7


def test_f_raw_files_are_classified_like_the_archive_root_and_keep_their_path():
    relative = "f-raw/sci/sdo/mdi/fd_M_96m_lev182/jsoc/2010/06/01/mdi.fd_M_96m_lev182.29385.data.fits"
    row = raw_catalog.describe(None, relative, 30000, 1.0)
    plain = raw_catalog.describe(None, relative[len("f-raw/"):], 30000, 1.0)
    assert row[0] == relative and row[1:-1] == plain[1:-1]
    assert row[3:7] == ("sci", plain[4], "MDI", "fd_M_96m_lev182")


def test_register_keeps_a_path_through_a_junction_under_the_root(tmp_path):
    root = tmp_path / "raw"
    elsewhere = tmp_path / "F" / "raw"
    target = elsewhere / "sci/sdo/mdi/fd_M_96m_lev182/jsoc/2010/06/01/mdi.fd_M_96m_lev182.29385.data.fits"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"x" * 30000)
    root.mkdir()
    on_demand.ensure_f_raw(root, elsewhere)
    assert raw_catalog.register([root / "f-raw" / target.relative_to(elsewhere)], root) == 1
    with sqlite3.connect(raw_catalog.database(root)) as db:
        assert [p for (p,) in db.execute("SELECT path FROM files")] == ["f-raw/" + target.relative_to(elsewhere).as_posix()]


def test_phi_keeps_the_latest_version_and_every_version_held_in_a_release_folder():
    names = ["solo_L2_phi-fdt-bmag_20240316T120009_V01.fits", "solo_L2_phi-fdt-bmag_20240316T120009_V03.fits",
             "solo_L2_phi-fdt-bmag_20220308T070009_V01.fits", "solo_L2_phi-fdt-bmag_20220308T070009_V02.fits"]
    releases = {("20240316T120009", 1): "R3", ("20240316T120009", 3): "R4", ("20220308T070009", 2): "R1"}
    assert on_demand.choose_phi(names, releases) == [
        ("solo_L2_phi-fdt-bmag_20240316T120009_V01.fits", "R3"), ("solo_L2_phi-fdt-bmag_20240316T120009_V03.fits", "R4"),
        ("solo_L2_phi-fdt-bmag_20220308T070009_V02.fits", "R1")]


def test_blos_release_folders_come_from_the_catalogue():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE files (path TEXT, name TEXT, status TEXT)")
    for path in ("sci/so/phi/L2/blos/R4/2024/03/16/solo_L2_phi-fdt-blos_20240316T120009_V03.fits",
                 "superseded/sci/so/phi/L2/blos/R1/2022/03/08/solo_L2_phi-fdt-blos_20220308T070009_V01.fits"):
        db.execute("INSERT INTO files VALUES (?,?,?)", (path, path.rsplit("/", 1)[1],
                                                         "superseded" if path.startswith("superseded") else "current"))
    assert on_demand.blos_releases(db) == {("20240316T120009", 3): "R4"}


def test_rows_already_held_anywhere_are_marked_held_and_not_fetched(tmp_path):
    root = tmp_path / "raw"
    held = root / "sci/sdo/mdi/fd_M_96m_lev182/jsoc/2010/06/01/mdi.fd_M_96m_lev182.29383.data.fits"
    held.parent.mkdir(parents=True)
    held.write_bytes(b"x" * 30000)
    raw_catalog.sync(root, progress=lambda line: None)
    path = on_demand.database(root)
    with sqlite3.connect(path.parent.mkdir(parents=True, exist_ok=True) or path) as db:
        db.executescript(sci_archive.SCHEMA)
        for recnum in ("29383", "29385"):
            db.execute("INSERT INTO items (key,name,observed,bytes,exact,target,source,scope,updated) VALUES (?,?,?,?,?,?,?,?,?)",
                       ("MDI", f"mdi.fd_M_96m_lev182.{recnum}.data.fits", 0.0, None, 0, "f-raw/x", json.dumps({"kind": "jsoc"}), "s", 0.0))
    assert on_demand.mark_held(path, raw_catalog.database(root)) == 1
    assert on_demand.status(path)["products"]["MDI"] == {"files": 2, "held": 1, "left": 1, "left_bytes": 0, "failed": 0}


def test_mdi_rows_bound_by_t_rec_keep_a_record_observed_just_before_the_month(monkeypatch):
    rows = [{"T_REC": "2010.06.01_00:00:00_TAI", "T_OBS": "2010.05.31_23:59:30_TAI", "QUALITY": "0", "*recnum*": "29383"}]
    monkeypatch.setattr(sci_archive, "_rows", lambda ds, key: rows)
    items, note = on_demand.list_mdi(datetime(2010, 6, 1, tzinfo=UTC), datetime(2010, 7, 1, tzinfo=UTC), "mdi:2010-06")
    assert note == "1 records"
    assert items[0]["target"] == "f-raw/sci/sdo/mdi/fd_M_96m_lev182/jsoc/2010/06/01/mdi.fd_M_96m_lev182.29383.data.fits"


def test_merona_gong_and_adapt_rows_go_to_f(monkeypatch):
    gong = {"key": "gong-zqs", "name": "mrzqs190818t0014c2220_005.fits.gz", "target": "map/gong/mrzqs/2019/08/18/x.fits.gz"}
    nqs = {"key": "gong-nqs", "name": "mrnqs190818t0014c2220_005.fits.gz", "target": "map/gong/mrnqs/2019/08/18/y.fits.gz"}
    monkeypatch.setattr(sci_archive, "list_gong", lambda *a: ([dict(gong), dict(nqs)], ""))
    items, _ = on_demand.list_gong_zqs(*on_demand.GONG_ZQS_SPAN, "gong-zqs:2019-08")
    assert [(i["key"], i["target"]) for i in items] == [("GONG-zqs", "f-raw/map/gong/mrzqs/2019/08/18/x.fits.gz")]
    noon = datetime(2020, 5, 1, 12, tzinfo=UTC).timestamp()
    maps = [{"key": "adapt-gong", "observed": t, "target": f"map/adapt/gong/{t}"} for t in (noon, noon + 7200)]
    monkeypatch.setattr(sci_archive, "list_adapt", lambda *a: (maps, ""))
    items, _ = on_demand.list_adapt_gong_noon(*on_demand.ADAPT_GONG_NOON_SPAN, "adapt-gong-noon:2020-01")
    assert [(i["key"], i["target"]) for i in items] == [("ADAPT-gong-noon", f"f-raw/map/adapt/gong/{noon}")]
    keys = {scope.split(":")[0] for scope, _ in on_demand.scopes({"GONG-zqs", "ADAPT-gong-noon"})}
    assert keys == {"gong-zqs", "adapt-gong-noon"}


def test_a_file_moved_to_f_counts_as_held_at_its_d_target():
    sizes = sci_archive.held_on_f({"f-raw/sci/sdo/hmi/M_720s/jsoc/2022/01/22/a.fits": 5, "sci/x.fits": 1, "f-raw/sci/x.fits": 9})
    assert sizes["sci/sdo/hmi/M_720s/jsoc/2022/01/22/a.fits"] == 5 and sizes["sci/x.fits"] == 1


def test_aisfm_hmi_rows_list_every_segment_and_phasemaps_their_own_record(monkeypatch):
    from heliodata import jsoc, sci_fetch

    monkeypatch.setitem(jsoc._SERIES_STRUCT, "hmi.b_720s", {"segments": [{"name": "inclination", "protocol": "fits"},
                                                                        {"name": "field", "protocol": "fits"},
                                                                        {"name": "linked", "protocol": "link via MDATA"}]})
    asked = []

    def rows(ds, key):
        asked.append(ds)
        if ds.startswith("hmi.B_720s"):
            return [{"T_REC": "2022.03.08_07:00:00_TAI", "T_OBS": "2022.03.08_07:00:00.123_TAI", "*recnum*": "123"}]
        fsn = ds.split("[")[1].rstrip("]")
        return [{"T_REC": "2022.03.02_00:00:00_TAI", "*recnum*": fsn[-3:], "FSN_REC": fsn}]

    monkeypatch.setattr(on_demand.sci_archive, "_rows", rows)
    items, _ = on_demand.list_hmi_moment("HMI-B_720s", "hmi-b_720s:2022.03.08")
    assert [i["name"] for i in items] == ["hmi.B_720s.123.inclination.fits", "hmi.B_720s.123.field.fits", "hmi.B_720s.123.linked.fits"]
    assert items[0]["target"] == "f-raw/sci/sdo/hmi/B_720s/jsoc/2022/03/08/hmi.B_720s.123.inclination.fits"
    items, _ = on_demand.list_phasemaps("hmi-phasemaps:aisfm-next")
    assert len(items) == 6 and items[0]["source"]["ds"] == "hmi.phasemaps_extended[:#043]"
    assert asked[1:] == [f"hmi.phasemaps_extended[{f}][][{c}]" for f, c in on_demand.PHASEMAP_RECORDS]
    row = ("HMI-phasemaps", items[0]["name"], items[0]["observed"], items[0]["target"], json.dumps(items[0]["source"]))
    assert list(sci_fetch.jsoc_groups([row])) == [("hmi.phasemaps_extended", "phases", "", "hmi.phasemaps_extended[:#043]")]
    assert not on_demand._open("hmi-phasemaps:aisfm-next", datetime.now(UTC))


def test_f_nrt_files_are_classified_like_the_archive_root():
    relative = "f-nrt/nrt/sdo/aia/synoptic/171/jsoc/2026/12/09/AIA20261209_101200_0171.fits"
    row = raw_catalog.describe(None, relative, 30000, 1.0)
    plain = raw_catalog.describe(None, relative[len("f-nrt/"):], 30000, 1.0)
    assert row[0] == relative and row[1:-1] == plain[1:-1] and row[3] == "nrt"


def test_aia_noon_keeps_the_quality_zero_image_nearest_noon_within_its_reach():
    rows = [{"T_OBS": "2023-10-15T11:59:50.6Z", "QUALITY": "0", "*recnum*": "1"},
            {"T_OBS": "2023-10-15T12:00:02.6Z", "QUALITY": "0", "*recnum*": "2"},
            {"T_OBS": "2023-10-15T12:00:00.1Z", "QUALITY": "0x00000400", "*recnum*": "3"},
            {"T_OBS": "2023-10-16T12:01:30.0Z", "QUALITY": "0", "*recnum*": "4"},
            {"T_OBS": "2023-10-17T11:59:34.6Z", "QUALITY": "0", "*recnum*": "5"}]
    chosen = on_demand.noon_choice(rows)
    assert {noon.date().isoformat(): row["*recnum*"] for noon, (_, row) in chosen.items()} == {"2023-10-15": "2", "2023-10-17": "5"}


def test_aia_noon_rows_go_to_f_under_their_wavelength(monkeypatch):
    def rows(ds, keys):
        day = ds.split("[", 1)[1][:10]
        return [{"T_REC": f"{day}T12:00:01Z", "T_OBS": f"{day}T12:00:02.6Z", "QUALITY": "0", "WAVELNTH": "211", "*recnum*": "274758025"}]

    monkeypatch.setattr(sci_archive, "_rows", rows)
    items, note = on_demand.list_aia_noon(211, datetime(2023, 10, 1, tzinfo=UTC), datetime(2023, 11, 1, tzinfo=UTC), "aia211-noon:2023-10")
    assert len(items) == 1 and note.startswith("1 of 31 days")
    assert items[0]["key"] == "AIA211-noon"
    assert items[0]["target"].replace("\\", "/").startswith("f-raw/sci/sdo/aia/lev1_euv_12s/211/jsoc/2023/10/01/")


def test_aia_noon_scopes_cover_october_and_november_of_each_year():
    scopes = [scope for scope, _ in on_demand.scopes({"AIA211-noon"}, now=datetime(2026, 12, 11, tzinfo=UTC))]
    assert len(scopes) == 2 * (on_demand.AIA_NOON_YEARS[1] - on_demand.AIA_NOON_YEARS[0] + 1)
    assert scopes[0] == "aia211-noon:2011-10" and scopes[-1] == "aia211-noon:2025-11"


def test_record_lists_have_windows_safe_file_labels():
    for series, (ds, keys, label) in on_demand.RECORD_LISTS.items():
        assert ds.startswith(series) and not set(label) & set('*?<>:"|/\\')


def test_aia_noon_rows_are_listed_by_their_wavelength_number():
    from heliodata import sci_fetch

    source = json.dumps({"kind": "jsoc", "series": "aia.lev1_euv_12s", "recnum": "1", "segment": "image", "t_rec": "2023-10-15T12:00:01Z"})
    groups = sci_fetch.jsoc_groups([("AIA211-noon", "aia.lev1_euv_12s.1.image.fits", 0.0, None, source),
                                    ("AIA193", "aia.lev1_euv_12s.2.image.fits", 0.0, None, source)])
    assert sorted(key[2] for key in groups) == ["193", "211"]
