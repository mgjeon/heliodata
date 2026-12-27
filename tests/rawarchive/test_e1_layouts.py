import gzip
import json
import tarfile
from io import BytesIO
from pathlib import Path

import numpy as np
import pytest
from astropy.io import fits

from rawarchive.identify import canonical, declared_length, headers
from rawarchive.layout import adapt_hmi, aia_synoptic, eui, gong_map


def make_fits(path, keywords, *, compressed=False):
    image = np.zeros((4, 5), dtype=np.int16)
    header = fits.Header(keywords)
    if compressed:
        fits.HDUList([fits.PrimaryHDU(), fits.CompImageHDU(image, header=header)]).writeto(path)
    else:
        fits.PrimaryHDU(image, header=header).writeto(path)
    return path


@pytest.mark.parametrize("drms_id", [None, "aia_test.synoptic:33257670:image_lev1p5"])
def test_definitive_aia_synoptic_keeps_the_hhmm_name(tmp_path, drms_id):
    name = "AIA20240501_0000_0193.fits"
    cards = {"LVL_NUM": 1.5, "T_REC": "2024-05-01T00:00:07.000", "WAVELNTH": 193, "TELESCOP": "SDO/AIA"}
    if drms_id:
        cards["DRMS_ID"] = drms_id
    path = make_fits(tmp_path / name, cards, compressed=True)
    assert headers(path)["LVL_NUM"] == 1.5
    assert canonical(path).as_posix() == f"sci/sdo/aia/synoptic/193/jsoc/2024/05/01/{name}"
    assert aia_synoptic(name).parts[0] == "nrt"


@pytest.mark.parametrize(
    ("name", "identity", "rotation", "expected"),
    [
        ("hmi.synoptic_mr_polfil_720s.CR2308.recnum778.Mr_polfil.fits", "hmi.synoptic_mr_polfil_720s:778:Mr_polfil",
         2308, "map/hmi/synoptic_mr_polfil_720s/CR2308/hmi.synoptic_mr_polfil_720s.778.Mr_polfil.fits"),
        ("CR2251.fits", "hmi.synoptic_mr_720s:191:synopMr", 2251,
         "map/hmi/synoptic_mr_720s/CR2251/hmi.synoptic_mr_720s.191.synopMr.fits"),
        ("br.fits", "mdi.synoptic_mr_96m:145:data", 2055,
         "map/mdi/synoptic_mr_96m/CR2055/mdi.synoptic_mr_96m.145.data.fits"),
    ],
)
def test_synoptic_map_identity_from_provider_header(tmp_path, name, identity, rotation, expected):
    path = make_fits(tmp_path / name, {"DRMS_ID": identity, "CAR_ROT": rotation}, compressed=True)
    assert headers(path)["DRMS_ID"] == identity
    assert canonical(path).as_posix() == expected


def test_rotation_name_alone_does_not_identify_a_map(tmp_path):
    path = make_fits(tmp_path / "CR2251.fits", {"CAR_ROT": 2251})
    with pytest.raises(ValueError, match="cannot identify"):
        canonical(path)


def test_sharp_cea_segment_can_lack_observation_keys(tmp_path):
    name = "10078_2023.09.15_121200_TAI_Bp.fits"
    path = make_fits(tmp_path / name, {}, compressed=True)
    assert headers(path) == {"ZIMAGE": "T"}
    assert declared_length(path) == path.stat().st_size
    assert canonical(path).as_posix() == f"sci/sdo/hmi/sharp_cea_720s/Bp/jsoc/2023/09/15/{name}"
    plain = tmp_path / "plain"
    plain.mkdir()
    unrelated = make_fits(plain / name, {})
    with pytest.raises(ValueError, match="cannot identify"):
        canonical(unrelated)


def test_sharp_bitmap_without_coordinates_needs_collection_context(tmp_path):
    name = "11035_2024.04.04_024800_TAI_bitmap.fits"
    folder = tmp_path / "poc_v1" / "images"
    folder.mkdir(parents=True)
    path = make_fits(folder / name, {})
    assert canonical(path).as_posix() == f"sci/sdo/hmi/sharp_cea_720s/bitmap/jsoc/2024/04/04/{name}"
    unknown = make_fits(tmp_path / name, {}, compressed=True)
    with pytest.raises(ValueError, match="cannot identify"):
        canonical(unknown)


@pytest.mark.parametrize(("name", "folder"), [
    ("mrzqs991231t2359c2317_055.fits.gz", "mrzqs/2099/12/31"),
    ("mrnqs000101t0000c2318_000.fits.gz", "mrnqs/2000/01/01"),
])
def test_gong_map_uses_the_provider_filename_day(tmp_path, name, folder):
    path = make_fits(tmp_path / name, {"DATE-OBS": "1999-12-31T23:59:00"})
    expected = f"map/gong/{folder}/{name}"
    assert gong_map(name).as_posix() == expected
    assert canonical(path).as_posix() == expected
    assert canonical(Path(name)).as_posix() == expected


@pytest.mark.parametrize(("layout_func", "name"), [
    (gong_map, "mrbqs261108t0004c2317_055.fits.gz"),
    (gong_map, "mrnqs261108t0004c2317_55.fits.gz"),
    (gong_map, "mrzqs260229t0004c2317_055.fits.gz"),
    (adapt_hmi, "adapt40411_043012_202601010000_i0001n2.fts.gz"),
    (adapt_hmi, "adapt40411_043012_202602290000_i0001n1.fts.gz"),
])
def test_new_map_layouts_reject_invalid_names(tmp_path, layout_func, name):
    path = make_fits(tmp_path / name, {})
    with pytest.raises(ValueError):
        layout_func(name)
    with pytest.raises(ValueError):
        canonical(path)


@pytest.mark.parametrize(("epoch", "folder", "map_time"), [
    ("202512312359", "2025/12/31", "2025-12-31T23:59:00"),
    ("202601010000", "2026/01/01", "2026-01-01T01:00:00+01:00"),
])
def test_adapt_hmi_keeps_the_provider_name(tmp_path, epoch, folder, map_time):
    name = f"adapt40411_043012_{epoch}_i00010000n1.fts.gz"
    expected = f"map/adapt/hmi/{folder}/{name}"
    assert adapt_hmi(name).as_posix() == expected
    assert canonical(tmp_path / name).as_posix() == expected
    path = make_fits(tmp_path / name, {"MODEL": "ADAPT", "MAPDATA": "HMI", "MAPTIME": map_time})
    assert canonical(path).as_posix() == expected


@pytest.mark.parametrize(("key", "value"), [
    ("MODEL", "OTHER"),
    ("MAPDATA", "GONG"),
    ("MAPTIME", "2025-12-31T23:59:00"),
    ("MAPTIME", "invalid"),
])
def test_adapt_hmi_rejects_conflicting_headers(tmp_path, key, value):
    name = "adapt40411_043012_202601010000_i00010000n1.fts.gz"
    cards = {"MODEL": "ADAPT", "MAPDATA": "HMI", "MAPTIME": "2026-01-01T00:00:00", key: value}
    path = make_fits(tmp_path / name, cards)
    with pytest.raises(ValueError, match=f"ADAPT-HMI {key}"):
        canonical(path)


def test_adapt_hmi_requires_a_provider_filename(tmp_path):
    name = "adapt40411_043012_202601010000_i00010000n1.fts.gz"
    path = make_fits(tmp_path / "renamed.fts.gz", {
        "MODEL": "ADAPT", "MAPDATA": "HMI", "MAPTIME": "2026-01-01T00:00:00", "FILENAME": name,
    })
    with pytest.raises(ValueError, match="cannot identify"):
        canonical(path)


def test_adapt_alias_recovers_provider_name_from_matching_receipt(tmp_path):
    name = "adapt40311_044012_202203090000_i00005600n1.fts.gz"
    folder = tmp_path / "hgc" / "fits"
    folder.mkdir(parents=True)
    path = make_fits(folder / "adapt.fits.gz", {"MODEL": "ADAPT", "MAPDATA": "GONG", "MAPTIME": "2022-03-09T00:00:00"})
    receipt = folder.parent / "provenance.source.json"
    record = {
        "contract_id": "adapt-gong-exact-carrington-v1",
        "selection": {"source_filename": name, "source_url": f"https://gong.nso.edu/adapt/maps/gong/2022/{name}"},
        "raw_product": {"byte_count": path.stat().st_size},
    }
    receipt.write_text(json.dumps(record), encoding="utf-8")
    expected = f"map/adapt/gong/2022/03/09/{name}"
    assert canonical(path).as_posix() == expected
    assert canonical(Path(name)).as_posix() == expected
    record["raw_product"]["byte_count"] += 1
    receipt.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(ValueError, match="official ADAPT-GONG filename"):
        canonical(path)


@pytest.mark.parametrize("product", ["fsi174-image", "fsi174-image-short"])
def test_contact_eui_keeps_its_provenance_with_an_official_or_renamed_file(tmp_path, product):
    name = f"solo_L2_eui-{product}_20260619T000050222_V00.fits"
    folder = tmp_path / "contact-4junmu"
    folder.mkdir()
    path = make_fits(folder / "renamed.fits", {"FILENAME": name}, compressed=True)
    expected = f"sci/so/eui/L2/{product}/contact-V00/2026/06/19/{name}"
    assert canonical(path).as_posix() == expected
    assert canonical(folder / name).as_posix() == expected
    assert canonical(tmp_path / name) == eui(name)
    assert canonical(tmp_path / name, "nrt") == eui(name, "nrt")


@pytest.mark.parametrize(
    ("local_name", "source_name", "bucket"),
    [
        ("22407958clBk.fts.gz", "22407958clBk.fts", "L1/k-corona/idoc"),
        ("idoc_level1_22407958.fts.gz", "22407958.fts", "L1/white-light/idoc"),
        ("25407958.fts.gz", "25407958.fts", "L1/white-light/nrl"),
    ],
)
def test_lasco_gzip_reads_primary_observation_date(tmp_path, local_name, source_name, bucket):
    path = make_fits(tmp_path / local_name, {
        "DATE_OBS": "2012/03/08", "TELESCOP": "SOHO", "DETECTOR": "C2", "FILENAME": source_name,
    })
    assert headers(path)["DATE_OBS"] == "2012/03/08"
    assert canonical(path).as_posix() == f"sci/soho/lasco-c2/{bucket}/2012/03/08/{source_name}.gz"


@pytest.mark.parametrize(
    ("name", "folder"),
    [
        ("psp_fld_l2_mag_rtn_2026030106_v02.cdf", "sci/psp/fields/L2/mag-rtn/spdf/2026/03/01"),
        ("psp_swp_spe_sf0_l3_pad_20260307_v04.cdf", "sci/psp/sweap/L3/spe-sf0-pad/spdf/2026/03/07"),
        ("psp_swp_spi_sf00_l3_mom_20260310_v04.cdf", "sci/psp/sweap/L3/spi-sf00-mom/spdf/2026/03/10"),
        ("dn_xrsf-l2-avg1m_g16_d20240508_v2-2-2.nc", "sci/goes16/xrs/L2/avg1m/ncei/2024/05/08"),
        ("sci_xrsf-l2-flsum_g18_d20240508_v2-2-2.nc", "sci/goes18/xrs/L2/flsum/ncei/2024/05/08"),
        ("sci_xrsf-l2-flloc_g16_s20170209_e20250407_v2-2-2.nc", "sci/goes16/xrs/L2/flloc/ncei/2017/02/09"),
        ("sci_sgps-l2-avg5m_g16_d20240509_v3-0-2.nc", "sci/goes16/sgps/L2/avg5m/ncei/2024/05/09"),
        ("dn_magn-l2-avg1m_g16_d20240509_v2-0-2.nc", "sci/goes16/mag/L2/avg1m/ncei/2024/05/09"),
        ("ConstrainingGlobalCoronalModelsZenodo.zip", "archive/zenodo/6342187"),
        ("flow_files_conflow_1cr_340cut.tar.gz", "archive/zenodo/11205509"),
    ],
)
def test_non_fits_products_are_identified_without_opening_files(name, folder):
    assert canonical(Path(name)).as_posix() == f"{folder}/{name}"


def test_goes_alias_reads_the_actual_provider_edition(tmp_path):
    netcdf = pytest.importorskip("netCDF4")
    name = "sci_xrsf-l2-avg1m_g16_d20240509_v2-2-2.nc"
    path = tmp_path / "g16-20240509.nc"
    with netcdf.Dataset(path, "w") as data:
        data.id = name
    assert canonical(path).as_posix() == f"sci/goes16/xrs/L2/avg1m/ncei/2024/05/09/{name}"


@pytest.mark.parametrize(
    ("name", "cards", "expected"),
    [
        ("SXI_20070831_000020302_BB_12.FTS", {"INSTRUME": "SXI-0"}, "goes12/sxi/L1/image/ncei"),
        ("INDEX_20070831_B_12.FTS", {"ORIGIN": "NGDC"}, "goes12/sxi/L1/index/ncei"),
        ("stra_00171_fd_20070831_0215.fts", {"TELESCOP": "TRACE"}, "trace/trace/mosaic/171/sdac"),
        ("XRT20070831_004625.6d.fits", {"INSTRUME": "XRT"}, "hinode/xrt/L0/image/darts"),
        ("mdi.rwbin_Ic.2007.08.31_10-48-00_TAI.data.fits", {"INSTRUME": "MDI"}, "soho/mdi/rwbin_Ic/continuum/sha"),
    ],
)
def test_full_disk_survey_provider_products(tmp_path, name, cards, expected):
    path = make_fits(tmp_path / f"{name}_0123456789ab.fits", cards, compressed=True)
    assert canonical(path).as_posix() == f"sci/{expected}/2007/08/31/{name}"


def test_xrt_header_only_sample_is_refused(tmp_path):
    path = make_fits(tmp_path / "XRT20070831_004625.6d.fits", {"INSTRUME": "XRT"})
    path.write_bytes(path.read_bytes()[:2880])
    with pytest.raises(ValueError, match="partial Hinode XRT"):
        canonical(path)


def test_mdi_tar_uses_the_provider_members_date(tmp_path):
    path = tmp_path / "mdi_rwbin_Ic_642654_642654.tar"
    with tarfile.open(path, "w") as archive:
        member = tarfile.TarInfo("mdi.rwbin_Ic.2007.08.31_10:48:00_TAI.data.fits")
        archive.addfile(member, BytesIO())
    assert canonical(path).as_posix() == f"sci/soho/mdi/rwbin_Ic/continuum/sha/2007/08/31/{path.name}"


def test_tile_compressed_identity_after_a_padded_primary_image(tmp_path):
    path = tmp_path / "renamed"
    header = fits.Header({"DRMS_ID": "aia.lev1_euv_12s:77:image", "T_REC": "2024.05.08_00:00:00_TAI", "WAVELNTH": 193})
    fits.HDUList([fits.PrimaryHDU(np.ones((50, 50))), fits.CompImageHDU(np.ones((4, 5), dtype="int16"), header)]).writeto(path)
    assert headers(path)["DRMS_ID"] == "aia.lev1_euv_12s:77:image"
    assert canonical(path).as_posix() == "sci/sdo/aia/lev1_euv_12s/193/jsoc/2024/05/08/aia.lev1_euv_12s.77.image.fits"


def test_long_mps_filename_is_reassembled_from_fits_continue(tmp_path):
    name = "solo_LL02_phi-fdt-blos_20260525T051503_V202605250829C_0605257621.fits"
    card = fits.Card.fromstring(
        f"FILENAME= '{name[:-2]}&'".ljust(80) + f"CONTINUE  '{name[-2:]}'".ljust(80)
    )
    path = tmp_path / "phi_blos.fits"
    fits.PrimaryHDU(header=fits.Header([card])).writeto(path)
    assert b"CONTINUE" in path.read_bytes()
    assert headers(path)["FILENAME"] == name
    assert canonical(path).as_posix() == f"nrt/so/phi/LL02/blos/mps/2026/05/25/{name}"


def test_solarsoft_euvi_product_is_refused_even_with_an_euvi_name(tmp_path):
    name = "20070831_000530_14euA.fts"
    path = make_fits(tmp_path / name, {"FILENAME": name, "WAVELNTH": 195, "BUNIT": "PhotonFlux", "CALFAC": 0.86})
    with pytest.raises(ValueError, match="calibrated EUVI"):
        canonical(path)
