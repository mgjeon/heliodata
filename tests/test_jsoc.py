import hashlib
import json
from pathlib import Path

import numpy as np
import pytest

import heliodata.jsoc as jsoc

DATA = Path(__file__).parent / "data" / "jsoc"
# The SUMS file of hmi.M_720s recnum 745833 (2022.01.22_12:00:00_TAI) and the copy old SOLRES/AISFM wrote from it.
SUMS_FILE = Path("H:/heliodata/jsoc-probe-20261209/data/full.fits")
E_COPY = Path("E:/sdo/disk/20220122_120000/hmi_los.fits")


@pytest.fixture
def m720s_struct(monkeypatch):
    monkeypatch.setitem(jsoc._SERIES_STRUCT, "hmi.m_720s", json.loads((DATA / "hmi.M_720s.series_struct.json").read_text()))


def test_typed_keywords_follow_drms_types(m720s_struct):
    typed = jsoc.typed_keywords({"QUALITY": "0x00000400", "CAMERA": "2", "CRDER1": "MISSING", "CRPIX1": "2048",
                                 "RSUN_OBS": "975.1234567890123", "T_REC": "2022.01.22_12:00:00_TAI", "*recnum*": "745833"},
                                "hmi.M_720s")
    assert typed["QUALITY"] == 1024 and typed["CAMERA"] == 2 and typed["*recnum*"] == 745833
    assert isinstance(typed["CRPIX1"], int)  # pandas infers int for an integer-looking double, as drms did
    assert np.isnan(typed["CRDER1"]) and isinstance(typed["RSUN_OBS"], float)
    assert typed["T_REC"] == "2022.01.22_12:00:00_TAI"


@pytest.mark.skipif(not (SUMS_FILE.is_file() and E_COPY.is_file()), reason="needs the H: SUMS sample and the E: copy")
def test_export_headers_rebuild_the_old_solres_copy_byte_for_byte(m720s_struct, tmp_path):
    listing = json.loads((DATA / "hmi.M_720s.745833.rs_list_M1.json").read_text())
    keywords = jsoc._keyword_map(jsoc._record_rows_from_payload(listing)[0])
    out = tmp_path / "hmi_los.fits"
    with jsoc.fits.open(SUMS_FILE, do_not_scale_image_data=True, memmap=False) as hdus:
        jsoc._normalize_jsoc_fits_headers(hdus, keywords, hdu_index=1, series="hmi.M_720s", segment="magnetogram",
                                          primary_keys="T_REC, CAMERA")
        hdus.writeto(out, output_verify="silentfix")
    assert hashlib.sha256(out.read_bytes()).digest() == hashlib.sha256(E_COPY.read_bytes()).digest()


def test_normalized_download_writes_keywords_to_a_primary_only_segment(monkeypatch, tmp_path):
    monkeypatch.setitem(jsoc._SERIES_STRUCT, "hmi.synoptic_mr_720s", {"keywords": [{"name": "CAR_ROT", "type": "int"},
                                                                                  {"name": "CUNIT2", "type": "string"}]})
    source = tmp_path / "synopMr.fits"
    data = np.arange(6, dtype="float32").reshape(2, 3)
    jsoc.fits.PrimaryHDU(data).writeto(source)
    destination = tmp_path / "out" / "synopMr.fits"

    status, *_ = jsoc._download_atomic_normalized(
        source.as_uri(),
        destination,
        keywords={"*recnum*": "238", "CAR_ROT": "2296", "CUNIT2": "Sine Latitude"},
        series="hmi.synoptic_mr_720s",
        segment="synopMr",
        hdu_index=1,
        primary_keys="CAR_ROT",
        validator=lambda _path: None,
    )

    assert status == "downloaded"
    with jsoc.fits.open(destination) as hdus:
        assert len(hdus) == 1
        assert hdus[0].header["CAR_ROT"] == 2296
        assert hdus[0].header["CUNIT2"] == "Sine Latitude"
        assert hdus[0].header["DRMS_ID"] == "hmi.synoptic_mr_720s:238:synopMr"
        assert np.array_equal(hdus[0].data, data)


def test_download_atomic_streams_once_then_reuses_the_file(tmp_path):
    source = tmp_path / "map.fits"
    source.write_bytes(b"heliodata" * 1000)
    destination = tmp_path / "out" / "map.fits"

    status, size, digest = jsoc._download_atomic(source.as_uri(), destination)

    assert (status, size) == ("downloaded", 9000)
    assert destination.read_bytes() == source.read_bytes()
    assert not destination.with_name("map.fits.part").exists()
    assert jsoc._download_atomic(source.as_uri(), destination) == ("reused", 9000, digest)


@pytest.mark.parametrize(("storage", "answering"), [("/SUM12/D1/S00000", True), ("NoDataDirectory", False)])
def test_sums_answering_reads_the_probe_record_storage(monkeypatch, storage, answering):
    queries = []

    def fake_info(params):
        queries.append(params)
        return {"count": 1, "keywords": [{"name": "T_REC", "values": ["2025.03.30_00:00:00_TAI"]}],
                "segments": [{"name": jsoc.SUMS_PROBE_SEGMENT, "values": [storage]}]}

    monkeypatch.setattr(jsoc, "_jsoc_info", fake_info)

    assert jsoc.sums_answering() is answering
    assert queries == [{"op": "rs_list", "ds": jsoc.SUMS_PROBE_RECORD, "key": "T_REC", "seg": jsoc.SUMS_PROBE_SEGMENT}]
