import json
import sqlite3
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from heliodata import collect, lookup, sci_archive
from heliodata import image_sets as images

START = datetime(2026, 6, 29, 20, tzinfo=UTC)
STOP = START + timedelta(hours=1)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(images, "lookup", SimpleNamespace(held_names=lambda names: set(), ephemeris=lambda *a: [1]))
    monkeypatch.setattr(sci_archive, "_links", lambda url: [])
    monkeypatch.setattr(images, "_summary", lambda *args: [])


def test_cor2_complete_and_partial_groups(monkeypatch):
    def row(t, angle, lost=0):
        return (
            f"20260629_{t}_n4c2A.fts | 2026/06/29 {t[:2]}:{t[2:4]}:{t[4:]} | COR2 | 6.0 | 2048 | 2048 |"
            f" None | {angle} | Norm | 1695 | SSR1 | | None | ICER3 | {lost}"
        )

    rows = [
        row("200745", 0),
        row("200815", 120),
        row("200845", 240),
        row("210745", 0),
        row("210815", 120),
        row("210845", 240, 2),
        row("220745", 0),
        row("220815", 120),
        row("220945", 240),
    ]
    monkeypatch.setattr(images, "_summary", lambda *a: rows)
    plan, items = images.listing("cor2", START, STOP + timedelta(hours=2), "pb")
    [sample] = plan["records"]
    assert sample["utc"] == "2026-06-29T20:08:15Z"
    assert len(sample["files"]) == 3 and plan["auxiliary"] == ["20060929_vignet_vCc2A.fts"]
    name = sample["files"][0]
    assert items[name]["source"]["url"] == images.SECCHI + "seq/cor2/20260629/" + name
    assert not images.listing("cor2", START + timedelta(minutes=8), STOP, "total")[0]["records"]


def test_c2_filters_and_lists_real_backgrounds(monkeypatch):
    row = "24034029.fts 2026/06/29 20:00:31 C2 25.1 1024 1024 20 1 Orange Clear Normal 0.0000 4179"
    monkeypatch.setattr(images, "_summary", lambda *a: [row, row.replace("Clear", "Blue").replace("29.fts", "30.fts")])

    def links(url):
        return (
            [url + "2mr_orcl_" + t + ".fts" for t in ("260601", "260622", "260624", "260702")]
            if url.endswith("rolled/")
            else []
        )

    monkeypatch.setattr(sci_archive, "_links", links)
    plan, items = images.listing("c2", START, STOP, "diff")
    assert plan["records"][0]["files"] == ["24034029.fts"] and len(items) == 3
    assert plan["auxiliary"] == ["2mr_orcl_260624.fts", "2mr_orcl_260702.fts"]
    assert not images.listing("c2", START, STOP, "rate")[0]["auxiliary"]


def test_euvi_195_keeps_non_hourly_samples(monkeypatch):
    line = "20260629_200230_n4euA.fts | 2026/06/29 20:02:30 | EUVI | 8 | 2048 | 2048 | S1 | 195 | Norm | 1724 | SSR1 | ON | None | ICER5 | 0"
    monkeypatch.setattr(images, "_summary", lambda *a: [line, line.replace("195", "171").replace("200230", "200231")])
    plan, items = images.listing("euvi", START, STOP, "flux")
    assert len(plan["records"]) == 1
    item = items["20260629_200230_n4euA.fts"]
    assert "euvi/L0/195" in item["target"]
    assert sci_archive.kept(item["key"], None, {}, "all")


def test_aia_uses_exposure_start_and_only_good_records(monkeypatch):
    row = {
        "T_REC": "2026-06-29T19:59:59Z",
        "T_OBS": "2026-06-29T20:00:05.84Z",
        "DATE-OBS": "2026-06-29T20:00:04.84Z",
        "WAVELNTH": "193",
        "QUALITY": "0x00000000",
        "*recnum*": "328745071",
    }
    monkeypatch.setattr(
        sci_archive,
        "_rows",
        lambda *a: [
            row,
            row | {"QUALITY": "1", "*recnum*": "2"},
            row | {"DATE-OBS": "2026-06-29T21:00:00Z", "*recnum*": "3"},
        ],
    )
    plan, items = images.listing("aia", START, STOP, "rate")
    assert len(plan["records"]) == 1 and len(items) == 1
    item = items["aia.lev1_euv_12s.328745071.image.fits"]
    assert "aia/lev1_euv_12s/193" in item["target"]
    assert sci_archive.kept(item["key"], None, {}, "all")


def test_image_plan_is_read_only_and_cannot_fetch_unlisted_names(monkeypatch, capsys):
    monkeypatch.setattr(lookup, "held_names", lambda names: set(names))
    calls = []
    item = {"name": "a.fts", "target": "f-raw/archive/test/a.fts"}
    plan = {"records": [], "held": ["held.fts"], "auxiliary": [], "warnings": []}
    monkeypatch.setattr(images, "listing", lambda *a: (plan, {"a.fts": item, "held.fts": {}}))
    monkeypatch.setattr(collect, "collect", lambda args: calls.append(args.selected_items) or {})
    args = ["images", "euvi", "--start", START.isoformat(), "--stop", STOP.isoformat(), "--quantity", "flux"]
    prefix = ["--by", "merona"]
    assert collect.main(prefix + ["--plan"] + args) == 0 and not calls
    assert json.loads(capsys.readouterr().out) == plan
    with pytest.raises(SystemExit):
        collect.main(prefix + args + ["--select", "new.fts"])
    assert collect.main(prefix + args + ["--select", "a.fts", "held.fts"]) == 0 and calls == [[item]]


def test_catalogue_checks_physical_files(tmp_path):
    path = tmp_path / "raw.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE files (name TEXT, path TEXT, status TEXT)")
        db.executemany(
            "INSERT INTO files VALUES (?,?,?)", [("a", "a", "current"), ("b", "b", "current"), ("c", "c", "old")]
        )
    for name in ("a", "c"):
        (tmp_path / name).touch()
    assert lookup.held_names(["a", "b", "c"], db_path=path, root=tmp_path) == {"a"}
