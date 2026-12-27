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
