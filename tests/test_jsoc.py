import numpy as np
import pytest

import heliodata.jsoc as jsoc


def test_normalized_download_writes_keywords_to_a_primary_only_segment(tmp_path):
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
