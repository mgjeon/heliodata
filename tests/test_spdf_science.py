import hashlib

import pytest

from heliodata import sci_transfer
from heliodata import spdf_science as mod


def sample(width, checksum):
    x = bytearray(844)
    x[:4] = bytes.fromhex("cdf30001" if width == 8 else "cdf26002")
    x[4:8] = bytes.fromhex("0000ffff")
    gdr = 320 if width == 8 else 312

    def put(i, val, w=4):
        x[i : i + w] = val.to_bytes(w, "big")

    put(8 + width, 1)
    put(8 + width + 4, gdr, width)
    put(24 + width * 2, 15 if checksum else 2)
    put(gdr + width, 2)
    put(gdr + 4 + width * 4, len(x), width)
    return bytes(x) + (
        hashlib.md5(x, usedforsecurity=False).digest() if checksum else b""
    )


@pytest.mark.parametrize("w", [4, 8])
@pytest.mark.parametrize("checksum", [False, True])
def test_end_and_integrity(w, checksum):
    x = sample(w, checksum)
    assert mod.layout(x) == (844, 16 if checksum else 0)
    mod.verify(x)
    for short in [0, 50, 316, 356, 640, len(x) - 1]:
        with pytest.raises(ValueError):
            mod.verify(x[:short])
    with pytest.raises(ValueError):
        mod.verify(x + b"x")
    if checksum:
        with pytest.raises(ValueError, match="checksum"):
            mod.verify(x[:600] + b"a" + x[601:])


def test_scope_and_transfer(tmp_path, monkeypatch):
    path = tmp_path / "destination.cdf"
    x = sample(8, True)
    for sub, key in mod.PATHS:
        url = f"{mod.PREFIX}{sub}/2024/{key}_20240703_v03.cdf"
        assert mod.supported(url)
        assert not mod.supported(url.replace("/2024/", "/2023/"))
        assert not mod.supported(url.replace("2024", "2020"))
        assert not mod.supported(url + "?x")
        assert not mod.supported(url.replace(key + "_", key + "X_"))
        monkeypatch.setattr(
            sci_transfer,
            "_transfer_http",
            lambda url, target: target.write_bytes(x[:524]),
        )
        with pytest.raises(ValueError):
            sci_transfer.fetch_map_file(url, path)
        assert not list(tmp_path.iterdir())
    monkeypatch.setattr(
        sci_transfer, "_transfer_http", lambda url, target: target.write_bytes(x)
    )
    sci_transfer.fetch_map_file(url, path)
    assert path.read_bytes() == x
    assert not mod.supported(
        mod.PREFIX + "wind/swe/swe_h1/2025/wi_h1_swe_20250703_v03.cdf"
    )


def test_mag_extension(tmp_path, monkeypatch):
    from argparse import Namespace
    from contextlib import nullcontext

    from heliodata import collect, spdf_cdf

    url = "https://spdf.gsfc.nasa.gov/pub/data/stereo/ahead/l1/impact/rtn/mag/2026/sta_l1_mag_rtn_20260625_v07.cdf"
    data = bytearray(sample(8, False))
    marker = b"STEREO Ahead IMPACT/MAG L1>Level 1 Epoch"
    suffix = b"BFIELD MAGFLAGUC CART_LABL_1"
    data[405 : 405 + len(marker)] = marker
    data[-len(suffix) :] = suffix
    raw = bytes(data)
    assert mod.verified_mag(raw) == raw
    with pytest.raises(ValueError):
        mod.verified_mag(raw[:-1])
    with pytest.raises(ValueError):
        mod.verified_mag(raw.replace(b"BFIELD", b"VFIELD"))
    with pytest.raises(ValueError):
        mod.mag_size(raw.replace(b"STEREO", b"ASTERO"))
    with pytest.raises(ValueError):
        spdf_cdf.verified(raw)
    args = Namespace(
        by="test",
        url=[url],
        what="files",
        rate_mb=4.0,
        repair_truncated=True,
        plan=True,
    )
    monkeypatch.setattr(collect.sci_archive, "archive", lambda: tmp_path)
    monkeypatch.setattr(collect, "LOCKS", tmp_path / "locks")
    monkeypatch.setattr(collect, "transfer_lock", lambda name: nullcontext())
    monkeypatch.setattr(
        spdf_cdf.collect_runs, "track", lambda *a: nullcontext(lambda *a, **kw: None)
    )
    writes = []
    monkeypatch.setattr(
        spdf_cdf.raw_catalog, "register", lambda *a, **kw: writes.append(kw) or 1
    )
    file = tmp_path / collect.file_items([url], "test")[0][0]["target"]
    file.parent.mkdir(parents=True)
    file.write_bytes(raw[:600])
    calls = []
    monkeypatch.setattr(
        spdf_cdf.series,
        "get",
        lambda u: calls.append(u) or raw[:509] + b"X" + raw[510:],
    )
    assert collect.collect(args)["extensions"][0]["expected"] == len(raw)
    assert not calls
    args.plan = False
    with pytest.raises(ValueError, match="extension"):
        collect.collect(args)
    assert file.read_bytes() == raw[:600] and not writes
    monkeypatch.setattr(spdf_cdf.series, "get", lambda u: calls.append(u) or raw)
    assert collect.collect(args)["done"]["held"] == 1
    assert writes == [{"source": url, "sha256": hashlib.sha256(raw).hexdigest()}]
    assert file.read_bytes() == raw
    assert not collect.collect(args)["extensions"]
    for urls in (
        [url, url],
        [url.replace("v07", "v06")],
        [url.replace("L1", "L2").replace("_l1_", "_l2_")],
    ):
        args.url = urls
        with pytest.raises(ValueError):
            collect.collect(args)
    assert len(calls) == 2 and len(writes) == 1
