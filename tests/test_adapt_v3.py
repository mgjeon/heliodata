"""Synthetic ADAPT v2 and v3 transfers. No archive or provider access."""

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
