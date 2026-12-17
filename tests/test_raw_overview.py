import os
import time
from datetime import date

from heliodata.raw_overview import classify, survey


def _write(root, relative, size=30_000, age_hours=0.0):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(os.urandom(size))
    if age_hours:
        stamp = time.time() - age_hours * 3600
        os.utime(path, (stamp, stamp))
    return path


def test_classify_reads_stream_spacecraft_instrument_observation_and_provider_from_the_path():
    row = classify("nrt/so/eui/L2/fsi304-image/sidc-V00/2026/10/03/solo_L2_eui-fsi304-image_20261003T120020264_V00.fits")
    assert (row["spacecraft"], row["instrument"], row["observation"], row["stream"], row["provider"]) == (
        "Solar Orbiter", "EUI", "L2/fsi304-image", "nrt", "sidc-V00")
    assert row["day"] == date(2026, 10, 3) and not row["variant"] and row["release"] == "L2-V00"
    assert classify("sci/so/eui/L2/fsi304-image/soar-V02/2024/03/16/a.fits")["release"] == "L2-V02"
    assert classify("nrt/so/phi/LL02/blos/mps/2026/03/16/a.fits")["release"] == "LL02-mps"
    row = classify("sci/sdo/hmi/M_720s/jsoc/2024/06/01/hmi.M_720s.1.magnetogram.fits")
    assert (row["observation"], row["provider"]) == ("M_720s", "jsoc")
    row = classify("superseded/sci/so/phi/L2/blos/R1/2022/03/01/x.fits")
    assert (row["stream"], row["status"], row["provider"], row["observation"], row["release"]) == (
        "sci", "superseded", "R1", "L2/blos", "L2-R1")
    assert classify("map/hmi/mrdailysynframe_polfil_720s_nrt/2026/11/20/a.fits")["stream"] == "nrt"
    assert classify("map/adapt/hmi-phi-nrt/2026/11/20/adapt40i11_045012_202611200800_i00010000n1.fts.gz")["stream"] == "nrt"
    assert classify("map/adapt/hmi-phi/2026/08/15/adapt40c11_045012_202608152000_i00002900n1.fts")["stream"] == "sci"
    assert classify("map/gong/mrzqs/2026/11/23/m.fits.gz")["stream"] == "shared"
    assert classify("map/hmi/Synoptic_Mr_720s/CR2311/s.fits")["day"].year == 2026


def test_survey_groups_files_and_lists_what_needs_tidying(tmp_path):
    day = "nrt/sdo/hmi/M_720s_nrt/jsoc/2026/10/03"
    _write(tmp_path, f"{day}/hmi.M_720s_nrt.1.magnetogram.fits")
    _write(tmp_path, f"{day}/variants/abcdef012345/hmi.M_720s_nrt.1.magnetogram.fits")
    _write(tmp_path, f"{day}/hmi.M_720s_nrt.1.magnetogram.fits.json", size=10)
    _write(tmp_path, "sci/sta/euvi/L0/304/ssc/2024/06/01/a.fts.part", size=10, age_hours=48)
    _write(tmp_path, "sci/sta/euvi/L0/304/ssc/2024/06/01/tiny.fts", size=5760)
    report = survey(tmp_path, progress=lambda line: None, releases={})
    hmi = next(g for g in report["groups"] if g["instrument"] == "HMI")
    assert (hmi["files"], hmi["variants"], hmi["first"], hmi["months"]) == (2, 1, "2026-10-03", {"2026-10": 2})
    assert len(report["issues"]["unfinished"]) == 1 and len(report["issues"]["tiny"]) == 1
    assert len(report["issues"]["repeated_names"]) == 1


def _fits(root, relative, date_value):
    import numpy as np
    from astropy.io import fits

    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    # EUI L2 keeps DATE in a compressed image HDU after an empty primary, as the SIDC delivers it.
    fits.HDUList([fits.PrimaryHDU(), fits.CompImageHDU(np.random.default_rng(0).random((128, 128), np.float32), fits.Header({"DATE": date_value}))]
                 ).writeto(path)
    return path






def test_eui_files_carry_the_sidc_release_that_lists_them(tmp_path):
    from heliodata.sidc_releases import index, label

    listed = tmp_path / "manifests/releases"
    for release, lines in {"202301_release_6.0": ["./L2/2022/03/01/solo_L2_eui-fsi304-image_20220301T000015294_V02.fits"],
                           "202606_release_7.0": ["./L2/2022/03/01/solo_L2_eui-fsi304-image_20220301T000015294_V02.fits",
                                                  "./L2/2026/01/01/solo_L2_eui-fsi174-image-short_20260101T000000000_V01.fits"]}.items():
        (listed / release).mkdir(parents=True)
        (listed / release / "files_L2.txt").write_text("\n".join(lines) + "\n")
    releases = index(listed)
    assert releases == {"solo_L2_eui-fsi304-image_20220301T000015294_V02.fits": "R7"} and label("202606_release_7.1") == "R7.1"
    _write(tmp_path, "sci/so/eui/L2/fsi304-image/sidc-V02/2022/03/01/solo_L2_eui-fsi304-image_20220301T000015294_V02.fits")
    _write(tmp_path, "sci/so/eui/L2/fsi304-image/sidc-V02/2026/11/01/solo_L2_eui-fsi304-image_20261101T000020000_V02.fits")
    _write(tmp_path, "nrt/so/eui/L2/fsi304-image/sidc-V00/2026/11/01/solo_L2_eui-fsi304-image_20261101T000020000_V00.fits")
    report = survey(tmp_path, progress=lambda line: None, releases=releases)
    assert sorted((g["stream"], g["release"]) for g in report["groups"]) == [
        ("nrt", "sidc-lastDayFSI·lastWeekFSI"), ("sci", "sidc-R7"), ("sci", "sidc-outside-releases")]
    assert len(report["issues"]["eui_outside_releases"]) == 1




def test_aia_uv_channel_is_not_a_calendar_year():
    from heliodata.raw_overview import classify

    for wave in (1600,1700):
        row=classify(f"sci/sdo/aia/lev1_uv_24s/{wave}/jsoc/2026/06/29/aia.lev1_uv_24s.46683262.image.fits")
        assert row["observation"]==f"lev1_uv_24s/{wave}"
        assert row["provider"]=="jsoc"
        assert row["day"].isoformat()=="2026-06-29"
