import hashlib
from argparse import Namespace
from contextlib import nullcontext

import pytest

from heliodata import collect, sci_transfer
from heliodata import spdf_cdf as mod

URL = "https://spdf.gsfc.nasa.gov/pub/data/wind/swe/swe_h1/2023/wi_h1_swe_20230408_v01.cdf"


def wind():
    body = bytearray(980)
    body[:8] = bytes.fromhex("cdf300010000ffff")
    body[19], body[27], body[43] = 1, 128, 15
    body[139] = 2
    body[164:172] = len(body).to_bytes(8, "big")
    return bytes(body) + hashlib.md5(body, usedforsecurity=False).digest()


def test_verify(tmp_path):
    blob = wind()
    assert mod.expected_size(blob) == len(blob)
    assert mod.verified(blob) == blob
    for bad in (
        blob[:920],
        blob[:120],
        blob[:-1] + bytes([255 - blob[-1]]),
        b"",
        blob + blob,
        b"<html>",
    ):
        with pytest.raises(ValueError):
            mod.verified(bad)
    dest = tmp_path / "a.cdf"
    with pytest.raises(ValueError):
        mod.checked_transfer(dest, lambda p: p.write_bytes(blob[:920]))
    assert not dest.exists() and not list(tmp_path.iterdir())
    mod.checked_transfer(dest, lambda p: p.write_bytes(blob))
    assert dest.read_bytes() == blob
    assert mod.inspect(dest) is None


def test_fetch(tmp_path, monkeypatch):
    dest = tmp_path / "a.cdf"
    monkeypatch.setattr(
        sci_transfer, "_transfer_http", lambda url, p: p.write_bytes(wind()[:290])
    )
    with pytest.raises(ValueError):
        sci_transfer.fetch_map_file(URL, dest)
    assert not dest.exists()
    sci_transfer.fetch_map_file("https://example.org/test", dest)
    assert dest.read_bytes() == wind()[:290]


def test_no_invalid_repair(tmp_path, monkeypatch):
    dest = tmp_path / "a.cdf"
    b = bytearray(wind()[:420])
    b[360] = 1
    dest.write_bytes(b)
    monkeypatch.setattr(mod.series, "get", lambda url: wind())
    with pytest.raises(ValueError, match="extension"):
        mod.extend(dest, bytes(b), URL)
    with pytest.raises(ValueError, match="changed"):
        mod.extend(dest, wind()[:420], URL)
    assert dest.read_bytes() == b


def test_request(tmp_path, monkeypatch):
    args = Namespace(
        by="project",
        url=[URL],
        what="files",
        rate_mb=4.0,
        repair_truncated=True,
        plan=True,
    )
    root = tmp_path / "raw"
    monkeypatch.setattr(collect.sci_archive, "archive", lambda: root)
    monkeypatch.setattr(collect, "transfer_lock", lambda name: nullcontext())
    monkeypatch.setattr(
        mod.collect_runs, "track", lambda *a: nullcontext(lambda *a, **kw: None)
    )
    calls = []
    monkeypatch.setattr(mod.series, "get", lambda url: calls.append(url) or wind())
    monkeypatch.setattr(mod.raw_catalog, "register", lambda paths, root: 1)
    dest = root / collect.file_items([URL], "tests")[0][0]["target"]
    dest.parent.mkdir(parents=True)
    dest.write_bytes(wind()[:420])
    assert collect.collect(args)["plan"]["left"] == 1
    assert not calls
    args.plan = False
    assert collect.collect(args)["done"]["held"] == 1
    assert calls == [URL] and dest.read_bytes() == wind()
    assert collect.collect(args)["extensions"] == []
    assert calls == [URL]
    args.url = [URL.replace("swe_h1", "swe_h2")]
    with pytest.raises(ValueError):
        collect.collect(args)
    args.url = [URL]
    monkeypatch.setattr(mod.approvals, "REFRESH", ())
    with pytest.raises(ValueError):
        collect.collect(args)
    assert calls == [URL]
