"""Requested files on F: (collect --drive F): placed there, and found there by every later request."""
import sqlite3
from contextlib import closing

import pytest

from heliodata import bulk_read, collect, lookup, on_demand, raw_catalog, sci_fetch

BASE = "https://spdf.gsfc.nasa.gov/pub/data/omni/"
PLACE = "archive/spdf.gsfc.nasa.gov/pub/data/omni/"


@pytest.fixture
def archive(_isolated_raw_archive, tmp_path, monkeypatch):
    monkeypatch.setattr(collect, "LOCKS", tmp_path / "locks")
    monkeypatch.setattr(bulk_read, "LOCKS", tmp_path / "locks")
    (_isolated_raw_archive / "f-nrt").mkdir()
    raw_catalog.connect(raw_catalog.database(_isolated_raw_archive)).close()
    return _isolated_raw_archive


@pytest.fixture
def fetched(monkeypatch):
    urls = []

    def fetch(kind, url, target):
        urls.append(url)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("sample")

    monkeypatch.setattr(sci_fetch, "fetch_http", fetch)
    return urls


def rows(root):
    with closing(sqlite3.connect(on_demand.database(root))) as db:
        return dict(db.execute("SELECT name, target FROM items"))


def test_new_files_go_to_the_chosen_drive_and_are_never_fetched_twice(archive, fetched):
    assert collect.main(["--by", "phomap", "--drive", "F", "files", BASE + "x.dat"]) == 0
    assert (archive / "f-nrt" / PLACE / "x.dat").is_file() and not (archive / "f-raw" / PLACE).exists()
    with closing(sqlite3.connect(raw_catalog.database(archive))) as db:
        assert db.execute("SELECT path, provider, status FROM files").fetchall() == [
            ("f-nrt/" + PLACE + "x.dat", "spdf.gsfc.nasa.gov", "current")]
    assert collect.main(["--by", "merona", "files", BASE + "x.dat"]) == 0  # the default drive, another project
    assert collect.main(["--by", "merona", "files", "--single", BASE + "x.dat"]) == 0
    assert collect.main(["--by", "merona", "files", BASE + "y.dat"]) == 0
    assert collect.main(["--by", "phomap", "--drive", "F", "files", BASE + "y.dat"]) == 0
    assert fetched == [BASE + "x.dat", BASE + "y.dat"]
    assert rows(archive) == {"x.dat": "f-nrt/" + PLACE + "x.dat", "y.dat": "f-raw/" + PLACE + "y.dat"}


def test_a_listed_file_moves_to_the_drive_chosen_later(archive, fetched):
    assert collect.main(["--by", "phomap", "--plan", "files", BASE + "x.dat"]) == 0
    assert rows(archive) == {"x.dat": "f-raw/" + PLACE + "x.dat"} and not fetched
    assert collect.main(["--by", "phomap", "--drive", "F", "files", BASE + "x.dat"]) == 0
    assert rows(archive) == {"x.dat": "f-nrt/" + PLACE + "x.dat"}


def test_nothing_is_written_without_the_junction_to_f(archive, fetched):
    (archive / "f-nrt").rmdir()
    with pytest.raises(ValueError, match="f-nrt is missing"):
        collect.main(["--by", "phomap", "--drive", "F", "files", BASE + "x.dat"])
    assert not fetched and not (archive / "f-nrt").exists()


@pytest.mark.parametrize("request_args", [["files", "--single", BASE + "x.dat"], ["donki-ips", "2024-02"],
                                          ["aia-pointing", "2024-02-01"]])
def test_requests_that_always_go_to_e_refuse_another_drive(archive, fetched, request_args):
    with pytest.raises(SystemExit):
        collect.main(["--by", "phomap", "--drive", "F", *request_args])
    assert not fetched


@pytest.mark.parametrize("instrument,path", [
    ("c2", "archive/umbra.nascom.nasa.gov/pub/lasco_level05/240509/c2/25800000.fts"),
    ("euvi", "archive/stereo-ssc.nascom.nasa.gov/pub/ins_data/secchi/L0/a/img/euvi/20240509/20240509_000530_n4euA.fts")])
def test_images_are_found_on_both_drives(archive, instrument, path):
    files = [archive / drive / path for drive in ("f-raw", "f-nrt")]
    for file in files:
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("sample")
    raw_catalog.register(files, archive)
    assert lookup.image_candidates(instrument, "2024-05-09T00:00", "2024-05-10T00:00") == set(files)
