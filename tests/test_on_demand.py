import json
import sqlite3
from datetime import UTC, datetime

from heliodata import on_demand, raw_catalog, sci_archive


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
