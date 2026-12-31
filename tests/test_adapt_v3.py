"""Synthetic ADAPT v2 and v3 transfers. No archive or provider access."""

import gzip
import io

import numpy as np
import pytest
from astropy.io import fits

from heliodata import adapt_v3, sci_transfer

URL = adapt_v3.ROOT + "adapt40411_045012_202204092000_i00010000n1.fts"


def product(instrument="HMI", model="4.05.02"):
    image = fits.PrimaryHDU(np.full((12, 180, 360), 1.0, dtype="f4"))
    image.header.update(
        MAPTIME="2022-04-09T20:00:00",
        MAPDATA=instrument,
        MODELVER=model,
        NREAL=12,
        CRLNGEDG=0.0,
        MISSING=-9999,
    )

    def table(name, n):
        keys = ["mnMapAll", "mnMapNH", "mnMapSH"] + [f"col{i}" for i in range(n - 3)]
        return fits.BinTableHDU.from_columns(
            [fits.Column(name=k, format="1E", array=np.ones(12)) for k in keys],
            name=name,
        )

    hdus = fits.HDUList(
        [
            image,
            table("ensemParmInfo", 12),
            table("ensemStatInfo", 9),
            table("ensemStatInfo2", 9),
            fits.ImageHDU(np.zeros((180, 360), dtype="f4"), name="STDDEV"),
        ]
    )
    for h, count in zip(hdus, [77, 45, 36, 36, 9], strict=True):
        for _ in range(count - len(h.header)):
            h.header.add_comment("Synthetic")
    blob = io.BytesIO()
    hdus.writeto(blob)
    data = blob.getvalue()
    assert len(data) == adapt_v3.SIZE
    return data


def test_prevent_truncated_results(tmp_path, monkeypatch):
    raw = product()
    target = tmp_path / "test.fts"
    for count in (129689, 1441023, len(raw) - 2880, len(raw)):

        def send(url, dest, count=count):
            dest.write_bytes(raw[:count])

        monkeypatch.setattr(sci_transfer, "_transfer_http", send)
        if count == len(raw):
            sci_transfer.fetch_map_file(URL, target)
            assert target.read_bytes() == raw
        else:
            with pytest.raises(ValueError, match="Incomplete"):
                sci_transfer.fetch_map_file(URL, target)
            assert not list(tmp_path.iterdir())


def test_identity_and_statistics():
    raw = product()
    with pytest.raises(ValueError, match="header"):
        adapt_v3.verify(URL.replace("0409", "0410"), raw)
    with pytest.raises(ValueError, match="statistics"):
        adapt_v3.verify(URL, raw[:8640] + bytes(50000) + raw[8640 + 50000 :])


def test_extension_preserves_every_existing_byte(tmp_path):
    data = product()
    prefix = data[:129689]
    target = tmp_path / URL.rsplit("/", 1)[1]
    target.write_bytes(prefix)
    for broken in (data[:-1], data[:99000] + b"a" + data[99001:]):
        with pytest.raises(ValueError):
            adapt_v3.extension(URL, target, prefix, lambda u, broken=broken: broken)
        assert target.read_bytes() == prefix
    adapt_v3.extension(URL, target, prefix, lambda u: data)
    assert target.read_bytes() == data
    with pytest.raises(ValueError):
        adapt_v3.extension(URL, target, data, lambda u: data)


def test_approval_cannot_be_provider_wide(monkeypatch):
    from types import SimpleNamespace

    from heliodata import approvals

    monkeypatch.setattr(approvals, "REFRESH", (adapt_v3.ROOT,))
    with pytest.raises(ValueError, match="Exact"):
        adapt_v3.repair(SimpleNamespace(url=[URL], rate_mb=1.0))


@pytest.mark.parametrize(
    ("folder", "number", "instrument"),
    [("hmi", "4", "HMI"), ("hmi_fdt", "9", "HMI_FDT")],
)
def test_v2_deliveries(tmp_path, monkeypatch, folder, number, instrument):
    name = f"adapt40{number}11_042012_202204092000_i00080000n1.fts"
    url = adapt_v3.V2 + folder + "/" + name
    data = product(instrument, "4.0200")
    target = tmp_path / name
    monkeypatch.setattr(
        sci_transfer,
        "_transfer_http",
        lambda _url, path: path.write_bytes(data[:1735321]),
    )
    with pytest.raises(ValueError, match="Incomplete"):
        sci_transfer.fetch_map_file(url, target)
    assert not target.exists()
    with pytest.raises(ValueError, match="header"):
        adapt_v3.verify(url, product())
    assert not adapt_v3.FILE.fullmatch(url.replace("042012", "045012"))
    assert not adapt_v3.FILE.fullmatch(url.replace("adapt40", "adapt41"))
    assert not adapt_v3.FILE.fullmatch(
        url.replace("adapt40" + number, "adapt40" + ("9" if number == "4" else "4"))
    )
    prefix = data[:1735321]
    target.write_bytes(prefix)
    adapt_v3.extension(url, target, prefix, lambda u: data)
    assert target.read_bytes() == data


LOS = adapt_v3.LOS + "2020/adapt40411_043012_202204092000_i00010000n1.fts.gz"


def test_los_transfer_must_reach_the_gzip_end(tmp_path, monkeypatch):
    whole = gzip.compress(product(model="4.03.00 "))
    target = tmp_path / LOS.rsplit("/", 1)[1]
    for sent in (whole[: len(whole) // 2], whole[:-1], whole):
        monkeypatch.setattr(
            sci_transfer,
            "_transfer_http",
            lambda _url, path, sent=sent: path.write_bytes(sent),
        )
        if sent == whole:
            sci_transfer.fetch_map_file(LOS, target)
            assert target.read_bytes() == whole
        else:
            with pytest.raises(ValueError, match="Incomplete"):
                sci_transfer.fetch_map_file(LOS, target)
            assert not list(tmp_path.iterdir())


def test_los_identity():
    adapt_v3.verify(LOS, gzip.compress(product(model="4.03.02")))
    adapt_v3.verify(
        LOS.replace("2020/", "").replace("043012", "044012"),
        gzip.compress(product(model="4.04.01")),
    )
    for url in (LOS.replace("043012", "044012"), LOS.replace("092000", "090800")):
        with pytest.raises(ValueError, match="header"):
            adapt_v3.verify(url, gzip.compress(product(model="4.03.00")))
    damaged = bytearray(gzip.compress(product(model="4.03.00")))
    damaged[-6] ^= 1  # CRC
    with pytest.raises(ValueError, match="Damaged"):
        adapt_v3.verify(LOS, bytes(damaged))
    assert not adapt_v3.supported(LOS.replace("adapt40", "adapt41"))
    assert not adapt_v3.supported(LOS.replace("_i0", "_a0"))

    gong = adapt_v3.GONG + "2020/adapt40311_044012_202204092000_i00010000n1.fts.gz"
    adapt_v3.verify(gong, gzip.compress(product("GONG", "4.04.02")))
    with pytest.raises(ValueError, match="header"):
        adapt_v3.verify(gong, gzip.compress(product("HMI", "4.04.02")))
    assert not adapt_v3.supported(gong.replace("adapt403", "adapt404"))


def test_los_extension_keeps_the_held_bytes(tmp_path):
    whole = gzip.compress(product(model="4.03.00"))
    held = whole[: len(whole) // 2]
    target = tmp_path / LOS.rsplit("/", 1)[1]
    target.write_bytes(held)
    other = gzip.compress(product(model="4.03.01"))
    for bad in (whole[:-1], other):
        with pytest.raises(ValueError):
            adapt_v3.extension(LOS, target, held, lambda u, bad=bad: bad)
        assert target.read_bytes() == held
    adapt_v3.extension(LOS, target, held, lambda u: whole)
    assert target.read_bytes() == whole
    with pytest.raises(ValueError, match="truncated"):
        adapt_v3.extension(LOS, target, whole, lambda u: whole)
