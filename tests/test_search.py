import json
import sys

import pytest

from heliodata import search

BEGIN = "2026-06-29T19:00:00Z"
END = "2026-06-29T21:00:00Z"


def test_provider_does_not_acquire_download_lock(monkeypatch, capsys):
    def rows(ds, keys):
        assert "T_OBS" in keys and "DSUN_OBS" in keys
        assert ds.endswith("[1600]")
        return [
            {"T_REC": BEGIN, "T_OBS": stamp, "DSUN_OBS": "1.51e11", "*recnum*": "345"}
            for stamp in (BEGIN, END)
        ]

    monkeypatch.setattr(search.archive, "_rows", rows)
    monkeypatch.setattr(
        search.collect, "collect", lambda *a: pytest.fail("unexpected collection")
    )
    monkeypatch.setattr(sys, "argv", ["search", "aia-1600", BEGIN, END])
    search.main()
    (item,) = json.loads(capsys.readouterr().out)
    assert item["name"] == "aia.lev1_uv_24s.345.image.fits"
    assert item["distance"] == 1.51e11


def test_selected_euvi_284_revalidated(monkeypatch):
    from heliodata import stereo_catalog

    name = "20260629_190000_n4euA.fts"
    rows = [
        {
            "filename": name,
            "observed_at": BEGIN,
            "wavelength": w,
            "url": "https://stereo-ssc.nascom.nasa.gov/" + name,
        }
        for w in (284, 195)
    ]
    monkeypatch.setattr(
        stereo_catalog, "discover_euvi", lambda *a: {"records": rows, "excluded": []}
    )
    calls = []

    def collect(request):
        (item,) = request.selected_items
        assert item["key"] == "STEREO-EUVI"
        assert "/284/" in item["target"]
        assert item["target"].startswith("f-raw/")
        calls.append(item["name"])
        return {"done": {"held": 1}}

    monkeypatch.setattr(search.collect, "collect", collect)
    monkeypatch.setattr(
        sys,
        "argv",
        ["search", "euvi-284", BEGIN, END, "--by", "test", "--select", "missing"],
    )
    with pytest.raises(SystemExit):
        search.main()
    assert not calls
    sys.argv[-1] = name
    search.main()
    assert calls == [name]


def test_cr_filter(monkeypatch):
    monkeypatch.setattr(
        search.archive,
        "_rows",
        lambda ds, keys: [{"CAR_ROT": "2312", "*recnum*": "789"}],
    )
    (row,) = search.listing("hmi-cr", "2312", "2312")
    assert row["rotation"] == 2312
    assert "/CR2312/" in row["target"]
    with pytest.raises(ValueError):
        search.listing("hmi-cr", "2312", "2300")


def test_collect_selected_file_in_isolated_archive(
    monkeypatch, _isolated_raw_archive, capsys
):
    from heliodata import lookup, raw_catalog, sci_fetch

    root = _isolated_raw_archive
    monkeypatch.setattr(search.collect, "LOCKS", root / "locks")
    seed = root / "map/gong/mrzqs/2019/08/18/mrzqs190818t0004c2221_349.fits.gz"
    seed.parent.mkdir(parents=True)
    seed.write_bytes(b"fixture")
    raw_catalog.register([seed], root)
    names = ["mrzqs260629t1914c2312_026.fits.gz", "mrzqs260629t2014c2312_026.fits.gz"]
    monkeypatch.setattr(
        search.archive,
        "_links",
        lambda url: ["https://gong.nso.edu/x/" + n for n in names],
    )
    transfers = []

    def mock_transfer(kind, url, target):
        transfers.append(target.name)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"simulated transfer")

    monkeypatch.setattr(sci_fetch, "fetch_http", mock_transfer)
    monkeypatch.setattr(
        sys,
        "argv",
        ["search", "gong", BEGIN, END, "--by", "test", "--select", names[1]],
    )
    with search.collect.one_at_a_time("collect", "bulk"):
        search.main()
        search.main()
    assert (root / "f-raw").resolve().parent == root.resolve()
    assert not search.collect.on_demand.database(root).exists()
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["held"] == 1
    assert transfers == names[1:]
    assert lookup.held_names(names, root=root) == {names[1]}


def test_284_in_science_catalog():
    from heliodata import stereo_catalog

    fields = [
        "20260629_190000_n4euA.fts",
        "2026/06/29 19:00:00",
        "EUVI",
        "1.5",
        "",
        "",
        "",
        "284",
        "",
        "",
        "",
        "",
        "",
        "",
        "0",
    ]
    text = " ".join(stereo_catalog.COLUMNS) + "\n===\n" + "|".join(fields)
    (row,) = stereo_catalog.parse_science_catalog(text)
    assert row["wavelength"] == 284


def test_transfers_only_serialize_matching_names(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    monkeypatch.setattr(search.collect, "LOCKS", tmp_path / "locks")
    entered = Event()

    def claim(name):
        entered.set()
        with search.collect.transfer_lock(name):
            return True

    with ThreadPoolExecutor(max_workers=2) as pool:
        with search.collect.transfer_lock("a.fits"):
            same = pool.submit(claim, "a.fits")
            assert entered.wait(2)
            assert pool.submit(claim, "b.fits").result(timeout=2)
            assert not same.done()
        assert same.result(timeout=2)


def test_progress_reports_real_bytes_only_when_enabled(tmp_path, capsys):
    from heliodata.transfer_progress import monitor, phase, receiving

    path = tmp_path / "sample.part"
    path.write_bytes(b"test")
    with monitor(False):
        receiving(path)
        phase("Downloading")
    assert not capsys.readouterr().out
    with monitor(True) as state:
        receiving(path, {"Content-Length": "8"})
        assert state["file"] == (path, 8)
        phase("Verifying FITS", completed_bytes=path.stat().st_size)
    events = [json.loads(s) for s in capsys.readouterr().out.splitlines()]
    assert events[-1] == {"phase": "Verifying FITS", "received": 4, "total": 4}
