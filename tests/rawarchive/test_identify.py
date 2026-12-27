import pytest

from rawarchive.identify import canonical, headers


def hdu(cards: list[str], data: bytes = b"") -> bytes:
    text = b"".join(card.ljust(80).encode() for card in cards + ["END"])
    padded = text.ljust((len(text) + 2879) // 2880 * 2880, b" ")
    return padded + data.ljust((len(data) + 2879) // 2880 * 2880, b"\0") if data else padded


def test_a_renamed_jsoc_file_is_identified_from_its_compressed_extension(tmp_path):
    primary = hdu(["SIMPLE  =                    T", "BITPIX  =                    8", "NAXIS   =                    0"])
    image = hdu(["XTENSION= 'BINTABLE'", "BITPIX  =                    8", "NAXIS   =                    2", "NAXIS1  =                   10",
                 "NAXIS2  =                  400", "PCOUNT  =                    0", "GCOUNT  =                    1",
                 "DRMS_ID = 'aia.lev1_euv_12s:333546275:image'", "T_REC   = '2026-09-30T23:47:47.000'", "WAVELNTH=                171.0"],
                b"x" * 4000)
    path = tmp_path / "333546275.fits"
    path.write_bytes(primary + image)
    assert headers(path)["DRMS_ID"] == "aia.lev1_euv_12s:333546275:image"
    assert str(canonical(path)) == "sci/sdo/aia/lev1_euv_12s/171/jsoc/2026/09/30/aia.lev1_euv_12s.333546275.image.fits"


def test_a_renamed_eui_file_takes_its_header_name_and_an_unknown_file_is_refused(tmp_path):
    name = "solo_L2_eui-fsi304-image_20220301T000045210_V02.fits"
    path = tmp_path / "collected.fits"
    path.write_bytes(hdu(["SIMPLE  =                    T", "NAXIS   =                    0", f"FILENAME= '{name}'"]))
    assert str(canonical(path)).endswith(f"fsi304-image/soar-V02/2022/03/01/{name}")
    other = tmp_path / "other.fits"
    other.write_bytes(hdu(["SIMPLE  =                    T", "NAXIS   =                    0"]))
    with pytest.raises(ValueError):
        canonical(other)


def test_a_cut_off_file_is_found_from_its_own_headers(tmp_path):
    from rawarchive.identify import declared_length, truncated

    cards = ["SIMPLE  =                    T", "BITPIX  =                   16", "NAXIS   =                    2", "NAXIS1  =                  100",
             "NAXIS2  =                  100"]
    whole = hdu(cards, b"\1" * 20000)
    full, cut = tmp_path / "full.fits", tmp_path / "cut.fits"
    full.write_bytes(whole)
    cut.write_bytes(whole[:9000])
    assert declared_length(full) == len(whole) and not truncated(full)
    assert truncated(cut)


def test_cut_off_files_are_listed_and_a_size_filter_skips_others(tmp_path):
    from rawarchive.identify import cut_off

    cards = ["SIMPLE  =                    T", "BITPIX  =                   16", "NAXIS   =                    1", "NAXIS1  =                 5000"]
    whole = hdu(cards, b"\1" * 10000)
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "good.fits").write_bytes(whole)
    (tmp_path / "a" / "cut.fits").write_bytes(whole[:5000])
    assert [row["size"] for row in cut_off([tmp_path])] == [5000]
    assert cut_off([tmp_path], {1234}) == []
