import subprocess
import urllib.request

import pytest

from heliodata import approvals


def test_unlisted_provider_urls_are_refused_and_listed_ones_pass():
    assert approvals.url_allowed("https://zenodo.org/records/22078280/files/x.csv?download=1")
    assert approvals.url_allowed("file:///C:/tmp/x.fits") and approvals.url_allowed("http://localhost:8000/x")
    assert not approvals.url_allowed("https://zenodo.org/records/999/files/x")
    with pytest.raises(approvals.NotApproved):
        urllib.request.urlopen("https://example.org/data.fits", timeout=5)


def test_a_connection_to_an_unlisted_host_is_refused():
    import http.client

    with pytest.raises(approvals.NotApproved):
        http.client.HTTPSConnection("example.org").connect()


def test_curl_to_an_unlisted_url_is_refused():
    with pytest.raises(approvals.NotApproved):
        subprocess.run(["curl", "--version", "https://example.org/x"], capture_output=True)


def test_held_originals_need_an_approved_change_but_downloads_in_progress_do_not():
    assert not approvals.change_allowed("D:/raw/sci/sdo/hmi/M_720s/jsoc/2024/01/01/hmi.M_720s.1.magnetogram.fits")
    assert approvals.change_allowed("F:/raw/nrt/sdo/x.fits.part")
    assert approvals.change_allowed("D:\raw\manifests\moves.jsonl")
    assert approvals.change_allowed("H:/heliodata/anything.fits")
    import os
    with pytest.raises(approvals.NotApproved):
        os.remove("E:/raw/sci/does-not-exist-held.fits")


def test_a_held_file_is_not_requested_again_unless_its_source_republishes(monkeypatch, tmp_path):
    import sqlite3

    db = tmp_path / "catalogue.sqlite3"
    with sqlite3.connect(db) as con:
        con.execute("CREATE TABLE files (name TEXT, status TEXT)")
        con.execute("INSERT INTO files VALUES ('mrzqs261209t0014c2318_032.fits.gz', 'current')")
    import heliodata.raw_catalog as raw_catalog
    monkeypatch.setattr(raw_catalog, "CATALOGUE", db)
    assert approvals.already_held("https://gong.nso.edu/data/magmap/QR/zqs/202612/mrzqs261209/mrzqs261209t0014c2318_032.fits.gz")
    assert not approvals.already_held("https://gong.nso.edu/data/magmap/QR/zqs/202612/mrzqs261209/mrzqs261209t0114c2318_032.fits.gz")
    assert not approvals.already_held("https://jsoc1.stanford.edu/SUM1/D1/S00000/mrzqs261209t0014c2318_032.fits.gz")
    assert not approvals.already_held("https://www.sidc.be/EUI/data/mrzqs261209t0014c2318_032.fits.gz")
