from datetime import UTC, datetime

import pytest

from heliodata import collect, lookup, search
from heliodata import instrument_search as images

START = "2010-06-01T00:00:00Z"
STOP = "2010-06-01T01:00:00Z"


@pytest.mark.parametrize("key, series", search.MDI.items())
def test_mdi_uses_observation_time_and_data_segment(monkeypatch, key, series):
    def rows(ds, keys):
        assert ds.startswith(series + "[")
        return [
            {"T_REC": START, "T_OBS": t, "*recnum*": str(n), "DSUN_OBS": "1.51e11"}
            for n, t in enumerate((START, STOP, None))
        ]

    monkeypatch.setattr(search.archive, "_rows", rows)
    (item,) = search.listing(key, START, STOP)
    assert item["name"] == f"{series}.0.data.fits"
    assert item["distance"] == 1.51e11


@pytest.mark.parametrize(
    "key,channel,detector,band",
    [
        ("eit-171", "c4", "EIT", "171A"),
        ("lasco-c2", "c2", "C2", "Clear"),
        ("lasco-c3", "c3", "C3", "Orange"),
        ("lasco-c1", "c1", "C1", "FeXIV"),
    ],
)
def test_nrl_channels_and_eit_filter(monkeypatch, key, channel, detector, band):
    def summary(url, complete):
        assert url == images.NRL + f"970601/{channel}/img_hdr.txt"
        return [
            f"{channel[1]}0000001.fts 1997/06/01 00:05:25.123 {detector} 2 1024 1024 0 0 {band}",
            "40000002.fts 1997/06/01 00:00:20 EIT 2 1024 1024 0 0 304A",
            "40000003.fts 1997/06/01 00:01:30 EIT 2 128 128 0 0 171A",
        ]

    monkeypatch.setattr(images, "_summary", summary)
    (item,) = search.listing(
        key, START.replace("2010", "1997"), STOP.replace("2010", "1997")
    )
    assert (
        item["source"]["url"]
        == images.NRL + f"970601/{channel}/{channel[1]}0000001.fts"
    )
    assert (
        item["observed"]
        == datetime(1997, 6, 1, 0, 5, 25, 123000, tzinfo=UTC).timestamp()
    )
    assert search.listing("lasco-c1", START, STOP) == []


@pytest.mark.parametrize(
    "key,detector,code,ship,mode",
    [
        ("euvib-195", "EUVI", "eu", "B", "img"),
        ("sta-cor1", "COR1", "c1", "A", "seq"),
        ("stb-cor2", "COR2", "c2", "B", "img"),
    ],
)
def test_secchi_uses_correct_spacecraft_and_rejects_incomplete_images(
    monkeypatch, key, detector, code, ship, mode
):
    name = f"20100601_000315_n4{code}{ship}.fts"

    def summary(url, complete):
        assert f"/{ship.lower()}/summary/scc{ship}201006." in url
        if not url.endswith(f".{mode}.{code}"):
            return []
        fields = [
            name,
            "2010/06/01 00:03:15",
            detector,
            "2",
            "",
            "",
            "",
            "195",
            "",
            "",
            "",
            "",
            "",
            "",
            "0",
        ]
        return [
            "|".join(fields),
            "|".join([*fields[:-1], "2"]),
            "|".join(fields).replace(ship + ".fts", "X.fts"),
        ]

    monkeypatch.setattr(images, "_summary", summary)
    (item,) = search.listing(key, START, STOP)
    assert item["source"]["url"].endswith(
        f"/{ship.lower()}/{mode}/{detector.lower()}/20100601/{name}"
    )
    assert item["target"].startswith(f"sci/st{ship.lower()}/{detector.lower()}/L0/")


def test_aspiics_prefers_latest_public_version(monkeypatch):
    def read(url):
        assert url.startswith(images.P3SC + "api/L2?")
        return [
            dict(
                name=f"aspiics_wb_l2_20260922T222000_123_{v}.fits",
                version=v,
                **{"DATE-OBS": "2026-09-22T22:20:00"},
            )
            for v in ("v02", "v04", "v03")
        ]

    monkeypatch.setattr(images, "_read_json", read)
    monkeypatch.setattr(
        images, "_published", lambda level, v: level == "L2" and v != "v04"
    )
    (item,) = search.listing(
        "aspiics-l2", "2026-09-22T22:00:00Z", "2026-09-22T23:00:00Z"
    )
    assert item["source"]["url"] == images.P3SC + "datarepfiles/L2/v03/" + item["name"]
    assert item["name"].endswith("_v03.fits")


def test_metis_uses_only_latest_matching_image(monkeypatch):
    def tap(query):
        assert "metis-vl-pb" in query
        return [
            {"file_name": f"solo_L2_metis-vl-{v}.fits", "file_size": 23456}
            for v in (
                "pb_20250615T000100_V02",
                "pb_20250615T000100_V01",
                "tb_20250615T000100_V01",
            )
        ], None

    monkeypatch.setattr(images.sci_archive, "_tap", tap)
    (item,) = search.listing("metis-pb", "2025-06-15T00:00:00Z", "2025-06-15T01:00:00Z")
    assert item["target"].startswith("sci/so/metis/L2/vl-pb/soar-V02/")
    assert item["source"]["kind"] == "soar" and item["bytes"] == 23456


def test_no_download_for_known_historical_soho_orbit(
    monkeypatch, _isolated_raw_archive
):
    monkeypatch.setattr(collect, "LOCKS", _isolated_raw_archive / "locks")
    checked = []

    def ephemeris(body, year):
        checked.append((body, year))
        return True

    monkeypatch.setattr(lookup, "ephemeris", ephemeris)
    collect.soho_ephemeris(1997)
    assert checked == [("soho", 1997)]
