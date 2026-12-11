from contextlib import closing
from datetime import UTC, datetime

from heliodata import lookup, raw_catalog


def test_jsoc_times_hmi_tai_and_aia_utc():
    hmi = lookup._jsoc_time("2022.03.08_07:00:37.000_TAI")
    assert datetime.fromtimestamp(hmi, UTC) == datetime(2022, 3, 8, 7, 0, 0, tzinfo=UTC)
    assert datetime.fromtimestamp(lookup._jsoc_time("2022-03-07T11:59:58.350"), UTC) == datetime(2022, 3, 7, 11, 59, 58, 350000, tzinfo=UTC)
    assert lookup._jsoc_time("MISSING") is None


def test_identity_is_the_drms_id_for_jsoc_names_else_the_provider_name():
    assert lookup.identity("hmi.B_720s.602015.field.fits") == "hmi.B_720s:602015:field"
    assert lookup.identity("solo_L2_phi-fdt-blos_20220308T070009_V02.fits") == "solo_L2_phi-fdt-blos_20220308T070009_V02.fits"


def _catalogue(tmp_path, files):
    root = tmp_path / "raw"
    for relative, data in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        raw_catalog.register([path], root)
    return root, raw_catalog.database(root)


def test_nearest_picks_the_closest_record_within_tolerance(tmp_path, monkeypatch):
    names = ("solo_L2_phi-fdt-blos_20220308T065009_V02.fits", "solo_L2_phi-fdt-blos_20220308T070009_V02.fits")
    root, db = _catalogue(tmp_path, {f"sci/so/phi/L2/blos/R1/2022/03/08/{name}": b"x" for name in names})
    monkeypatch.setattr(lookup, "_root", lambda: root)
    found = lookup.nearest("phi.L2/blos", "2022-03-08T07:01", 600, db_path=db)
    assert [item.identity for item in found] == [names[1]] and found[0].delta_seconds == -51.0
    assert found[0].sha256_source == "computed" and len(found[0].sha256) == 64
    assert lookup.nearest("phi.L2/blos", "2022-03-08T08:00", 600, db_path=db) == []


def test_nearest_uses_observation_time_across_archive_day_boundary(tmp_path, monkeypatch):
    name = "hmi.M_720s.138819.magnetogram.fits"
    relative = f"sci/sdo/hmi/M_720s/jsoc/2010/07/01/{name}"
    root, db_path = _catalogue(tmp_path, {relative: b"x"})
    observed = datetime(2010, 6, 30, 23, 59, 34, 277000, tzinfo=UTC)
    with closing(raw_catalog.connect(db_path)) as db, db:
        db.execute("UPDATE files SET observed=? WHERE path=?", (observed.timestamp(), relative))
    monkeypatch.setattr(lookup, "_root", lambda: root)
    for target in (observed, "2010-07-01T08:59:34.277+09:00"):
        found = lookup.nearest("hmi.M_720s", target, tolerance=1, segment="magnetogram", db_path=db_path)
        assert [(item.identity, item.delta_seconds) for item in found] == [("hmi.M_720s:138819:magnetogram", 0.0)]


def test_one_copy_per_record_prefers_the_e_copy():
    rows = [{"name": "hmi.Synoptic_Mr_720s.195.synopMr.fits", "path": "map/hmi/Synoptic_Mr_720s/CR2255/x"},
            {"name": "hmi.synoptic_mr_720s.195.synopMr.fits", "path": "f-raw/map/hmi/synoptic_mr_720s/CR2255/y"}]
    assert [row["path"] for row in lookup._one_per_record(rows)] == ["f-raw/map/hmi/synoptic_mr_720s/CR2255/y"]


def test_preserved_contact_eui_is_lookupable_from_its_filename(tmp_path, monkeypatch):
    root = tmp_path / "raw"
    name = "solo_L2_eui-hrieuv174-image-short_20260619T000050222_V00.fits"
    path = root / raw_catalog.LEGACY_EUI / "contact" / name
    path.parent.mkdir(parents=True)
    path.write_bytes(b"x")
    assert raw_catalog.sync(root, top="legacy")["added"] == 1
    monkeypatch.setattr(lookup, "_root", lambda: root)
    found = lookup.nearest("eui.L2/hrieuv174-image-short", "2026-06-19T00:00:50.222Z", 0.001, db_path=raw_catalog.database(root))
    assert [item.path for item in found] == [str(path)]
    assert found[0].release == "V00"
    canonical = "sci/so/eui/L2/hrieuv174-image-short/soar-V00/2026/06/19/" + name
    rows = [{"name": name, "path": path.relative_to(root).as_posix()}, {"name": name, "path": canonical}]
    assert [row["path"] for row in lookup._one_per_record(rows)] == [canonical]
