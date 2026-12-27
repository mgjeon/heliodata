import pytest

from rawarchive.layout import phi

L2 = "solo_L2_phi-fdt-blos_20250413T060009_V03_0450130202.fits"


def test_phi_l2_goes_under_its_release_or_the_soar_version():
    assert str(phi(L2, "R4")) == f"sci/so/phi/L2/blos/R4/2025/04/13/{L2}"
    assert str(phi(L2)) == f"sci/so/phi/L2/blos/soar-V03/2025/04/13/{L2}"


def test_phi_ll02_is_split_by_provider():
    mps = "solo_LL02_phi-fdt-blos_20261001T000009_V202610020836C_0123.fits"
    soar = "solo_LL02_phi-fdt-icnt_20261001T000009_V01C_0123.fits"
    assert str(phi(mps)) == f"nrt/so/phi/LL02/blos/mps/2026/10/01/{mps}"
    assert str(phi(soar)) == f"nrt/so/phi/LL02/icnt/soar/2026/10/01/{soar}"


def test_names_and_releases_are_never_guessed():
    with pytest.raises(ValueError):
        phi("20250413_060000_phi_fdt_blos_l2.fits")  # a renamed scene file has no official name
    with pytest.raises(ValueError):
        phi(L2, "release4")


def test_newest_release_keeps_one_file_per_observation(tmp_path):
    from pathlib import Path

    from rawarchive.layout import newest_release, place

    old = "solo_L2_phi-fdt-blos_20240302T000009_V01_0443020501.fits"
    new = "solo_L2_phi-fdt-blos_20240302T000009_V03_0443020599.fits"
    other = "solo_L2_phi-fdt-blos_20240302T120009_V01_0443020502.fits"
    paths = [place(Path("D:/raw"), phi(old, "R3")), place(Path("D:/raw"), phi(new, "R4")), place(Path("D:/raw"), phi(other, "R3"))]
    assert [path.name for path in newest_release(paths)] == [new, other]


def test_jsoc_records_are_named_by_their_header_identity():
    from rawarchive.layout import jsoc

    assert str(jsoc("hmi.M_720s:837969:magnetogram", "2024.02.20_17:48:00.000_TAI")) == \
        "sci/sdo/hmi/M_720s/jsoc/2024/02/20/hmi.M_720s.837969.magnetogram.fits"
    assert str(jsoc("aia.lev1_euv_12s:333546275:image", "2026-09-30T23:47:47.000", 171.0)) == \
        "sci/sdo/aia/lev1_euv_12s/171/jsoc/2026/09/30/aia.lev1_euv_12s.333546275.image.fits"
    with pytest.raises(ValueError):
        jsoc("hmi.M_720s:x:magnetogram", "2024.02.20")


def test_euvi_and_eui_keep_their_official_names():
    from rawarchive.layout import eui, euvi

    assert str(euvi("20240302_000930_n4euA.fts", 171)) == "sci/sta/euvi/L0/171/ssc/2024/03/02/20240302_000930_n4euA.fts"
    name = "solo_L2_eui-fsi174-image_20240308T005455211_V02.fits"
    assert str(eui(name)) == f"sci/so/eui/L2/fsi174-image/soar-V02/2024/03/08/{name}"
    with pytest.raises(ValueError):
        eui("collected.fits")


def test_nrt_products_have_their_own_rules():
    from datetime import date

    from rawarchive.layout import aia_synoptic, eui, euvi, jsoc, jsoc_name, map_file

    assert str(jsoc("hmi.M_720s_nrt:9123456:magnetogram", "2026.11.08_00:12:00.000_TAI", stream="nrt")) == \
        "nrt/sdo/hmi/M_720s_nrt/jsoc/2026/11/08/hmi.M_720s_nrt.9123456.magnetogram.fits"
    assert str(euvi("20261108_015500_n7euA.fts", 195, "nrt")) == "nrt/sta/euvi/L0/195/ssc/2026/11/08/20261108_015500_n7euA.fts"
    name = "solo_L2_eui-fsi174-image-short_20261108T000050185_V00.fits"
    assert str(eui(name, "nrt", "sidc")) == f"nrt/so/eui/L2/fsi174-image-short/sidc-V00/2026/11/08/{name}"
    assert str(aia_synoptic("AIA20261108_001200_0171.fits")) == "nrt/sdo/aia/synoptic/171/jsoc/2026/11/08/AIA20261108_001200_0171.fits"
    assert jsoc_name("hmi.synoptic_mr_720s_nrt:2317:synopMr") == "hmi.synoptic_mr_720s_nrt.2317.synopMr.fits"
    assert str(map_file("hmi", "synoptic_mr_720s_nrt", "hmi.synoptic_mr_720s_nrt.2317.synopMr.fits", rotation=2317)) == \
        "map/hmi/synoptic_mr_720s_nrt/CR2317/hmi.synoptic_mr_720s_nrt.2317.synopMr.fits"
    assert str(map_file("gong", "mrzqs", "mrzqs261108t0004c2317_055.fits.gz", day=date(2026, 11, 8))) == \
        "map/gong/mrzqs/2026/11/08/mrzqs261108t0004c2317_055.fits.gz"


def test_nrt_rules_refuse_what_they_cannot_place():
    from datetime import date

    from rawarchive.layout import aia_synoptic, eui, jsoc_name, map_file

    with pytest.raises(ValueError):
        eui("solo_L2_eui-fsi174-image_20261108T000050185_V00.fits", "nrt", "mirror")
    with pytest.raises(ValueError):
        aia_synoptic("aia.lev1_euv_12s.1.image.fits")
    with pytest.raises(ValueError):
        jsoc_name("hmi.M_720s_nrt::magnetogram")
    with pytest.raises(ValueError):
        map_file("gong", "mrzqs", "x.fits", day=date(2026, 11, 8), rotation=2317)
    with pytest.raises(ValueError):
        map_file("gong", "../mrzqs", "x.fits", day=date(2026, 11, 8))


def test_a_phomap_variant_name_of_eui_goes_to_a_variants_folder_with_the_official_name():
    from rawarchive.layout import eui

    name = "solo_L2_eui-fsi174-image-short_20261013T230050224_V00__919cfc1cfb938810.fits"
    assert str(eui(name, "nrt", "sidc")) == ("nrt/so/eui/L2/fsi174-image-short/sidc-V00/2026/10/13/variants/919cfc1cfb93/"
                                             "solo_L2_eui-fsi174-image-short_20261013T230050224_V00.fits")
    assert str(eui("solo_L2_eui-fsi304-image_20220301T000045210_V02.fits")).endswith("soar-V02/2022/03/01/solo_L2_eui-fsi304-image_20220301T000045210_V02.fits")
