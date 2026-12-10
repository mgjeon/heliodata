import sqlite3
from pathlib import Path

from heliodata import raw_catalog, raw_watch

FITS = "nrt/sdo/hmi/M_720s_nrt/jsoc/2026/12/09/hmi.M_720s_nrt.698900.magnetogram.fits"


def rows(root):
    with sqlite3.connect(raw_catalog.database(root)) as db:
        return sorted(path for (path,) in db.execute("SELECT path FROM files"))


def test_catalogue_path_maps_each_watched_root_and_skips_non_archive_folders(tmp_path):
    d, e, f = tmp_path / "d", tmp_path / "e", tmp_path / "f"
    roots = ((d, ""), (e, "f-raw/"), (f, "f-nrt/"))
    assert raw_watch.catalogue_path(d / FITS, roots) == FITS
    assert raw_watch.catalogue_path(f / FITS, roots) == "f-nrt/" + FITS
    assert raw_watch.catalogue_path(e / "series/x.cdf", roots) == "f-raw/series/x.cdf"
    assert raw_watch.catalogue_path(d / "manifests/raw-catalog.sqlite3", roots) is None
    assert raw_watch.catalogue_path(d / "f-nrt/nrt/x.fits", roots) is None  # the junction; F: is watched itself
    assert raw_watch.catalogue_path(tmp_path / "elsewhere/x.fits", roots) is None


def test_apply_stores_new_files_walks_new_folders_and_drops_vanished_trees(tmp_path):
    root = tmp_path / "raw"
    one = root / FITS
    one.parent.mkdir(parents=True)
    one.write_bytes(b"x")
    assert raw_watch.apply({FITS}, root)["stored"] == 1
    moved_in = root / "nrt/sdo/hmi/M_720s_nrt/jsoc/2026/12/10"
    moved_in.mkdir(parents=True)
    (moved_in / "hmi.M_720s_nrt.698999.magnetogram.fits").write_bytes(b"y")
    assert raw_watch.apply({"nrt/sdo/hmi/M_720s_nrt/jsoc/2026/12/10"}, root)["stored"] == 1
    assert len(rows(root)) == 2
    one.unlink()
    for item in sorted(moved_in.iterdir()):
        item.unlink()
    moved_in.rmdir()
    result = raw_watch.apply({FITS, "nrt/sdo/hmi/M_720s_nrt/jsoc/2026/12/10"}, root)
    assert result["removed"] == 2 and rows(root) == []


def test_pending_hands_over_a_path_only_after_it_is_quiet(tmp_path):
    now = [0.0]
    pending = raw_watch.Pending(((tmp_path, ""),), clock=lambda: now[0])
    pending.add(str(tmp_path / FITS), "")
    assert pending.ready() == set()
    now[0] = raw_watch.QUIET_SECONDS
    assert pending.ready() == {FITS}
    assert pending.ready() == set()


def test_apply_leaves_an_unchanged_file_and_its_sha256_alone(tmp_path):
    root = tmp_path / "raw"
    one = root / FITS
    one.parent.mkdir(parents=True)
    one.write_bytes(b"x")
    raw_watch.apply({FITS}, root)
    with sqlite3.connect(raw_catalog.database(root)) as db:
        db.execute("UPDATE files SET sha256='abc' WHERE path=?", (FITS,))
    assert raw_watch.apply({FITS}, root) == {"stored": 0, "unchanged": 1, "removed": 0}
    with sqlite3.connect(raw_catalog.database(root)) as db:
        assert db.execute("SELECT sha256 FROM files WHERE path=?", (FITS,)).fetchone()[0] == "abc"
