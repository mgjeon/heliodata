import json

import numpy as np
from astropy.io import fits

import heliodata.raw_catalog as catalog
from heliodata import raw_receipts, raw_store
from heliodata.raw_store import put


def _fits(path, date_value, fill=0.0):
    path.parent.mkdir(parents=True, exist_ok=True)
    fits.HDUList([fits.PrimaryHDU(), fits.CompImageHDU(np.full((64, 64), fill, np.float32), fits.Header({"DATE": date_value}))]
                 ).writeto(path, overwrite=True)
    return path


def test_put_places_drops_and_keeps_every_delivery(tmp_path, monkeypatch):
    monkeypatch.setattr(catalog, "_RELEASES", {})
    target = tmp_path / "nrt/so/eui/L2/fsi304-image/sidc-V00/2026/10/03/solo_L2_eui-fsi304-image_20261003T120020264_V00.fits"
    first = _fits(tmp_path / "in/a.fits", "2026-10-03T13:00:00")
    first_bytes = first.read_bytes()
    assert put(first, target, tmp_path)["outcome"] == "placed" and target.read_bytes() == first_bytes and not first.exists()

    again = _fits(tmp_path / "in/b.fits", "2026-10-03T13:00:00")  # the same bytes once more
    assert put(again, target, tmp_path)["outcome"] == "already held" and not again.exists()

    later = _fits(tmp_path / "in/c.fits", "2026-10-04T02:00:00", fill=1.0)
    later_bytes = later.read_bytes()
    facts = put(later, target, tmp_path)
    assert facts["outcome"] == "later delivery placed" and target.read_bytes() == later_bytes
    assert (tmp_path / facts["replaced"]).read_bytes() == first_bytes and "superseded" in facts["replaced"]

    stale = _fits(tmp_path / "in/d.fits", "2026-10-03T08:00:00", fill=2.0)
    facts = put(stale, target, tmp_path)
    assert facts["outcome"] == "earlier delivery kept aside" and target.read_bytes() == later_bytes
    assert "superseded" in facts["path"] and (tmp_path / facts["path"]).is_file()

    rows = [json.loads(line) for line in (tmp_path / "manifests/moves.jsonl").read_text().splitlines()]
    assert [row["outcome"] for row in rows] == ["placed", "earlier delivery set aside", "later delivery placed",
                                                "earlier delivery kept aside"]
    current = catalog.find(tmp_path, name=target.name)
    assert len(current) == 1 and current[0]["sha256"] is not None
    assert len(catalog.find(tmp_path, name=target.name, status="superseded")) == 2


def test_put_spools_both_reissue_receipts_on_append_timeout(tmp_path, monkeypatch, caplog):
    target = tmp_path / "nrt/reissue.fits"
    old = _fits(tmp_path / "in/old.fits", "2026-10-03T13:00:00")
    old_bytes = old.read_bytes()
    put(old, target, tmp_path)

    def busy(path, timeout):
        assert timeout == 60
        raise raw_receipts.ReceiptLockTimeout("busy ledger")

    monkeypatch.setattr(raw_receipts, "_ledger_lock", busy)
    incoming = _fits(tmp_path / "in/new.fits", "2026-10-04T02:00:00", fill=1.0)
    new_bytes = incoming.read_bytes()
    facts = put(incoming, target, tmp_path)
    assert not incoming.exists() and target.read_bytes() == new_bytes
    assert (tmp_path / facts["replaced"]).read_bytes() == old_bytes
    again = _fits(tmp_path / "in/again.fits", "2026-10-04T02:00:00", fill=1.0)
    assert put(again, target, tmp_path)["outcome"] == "already held"
    spool = tmp_path / "manifests/moves.jsonl.spool"
    rows = [json.loads(file.read_bytes()) for file in spool.glob("*.jsonl")]
    assert {row["outcome"]: row["target"] for row in rows} == {
        "earlier delivery set aside": facts["replaced"], "later delivery placed": str(target),
    }
    assert len(rows) == 2 and caplog.text.count("Spooled receipt batch") == 2


def test_repeated_timeouts_bypass_the_lock_then_resume(tmp_path, monkeypatch, caplog):
    clock = [100.0]
    monkeypatch.setattr(raw_store, "monotonic", lambda: clock[0])
    original = raw_receipts._ledger_lock
    calls = []

    def lock(ledger, timeout):
        calls.append(clock[0])
        if len(calls) in (1, 3, 4):
            raise raw_receipts.ReceiptLockTimeout("busy ledger")
        return original(ledger, timeout)

    monkeypatch.setattr(raw_receipts, "_ledger_lock", lock)

    def place(index):
        source = _fits(tmp_path / f"in/{index}.fits", "2026-10-03T13:00:00")
        target = tmp_path / f"nrt/{index}.fits"
        assert put(source, target, tmp_path)["outcome"] == "placed"
        assert target.is_file()

    for index in range(4):
        place(index)
    clock[0] += 299
    place(4)
    place(5)
    assert len(calls) == 4
    clock[0] += 1
    place(6)
    assert len(calls) == 5
    assert caplog.text.count("Spooling receipts directly for 300s") == 1
    manifest = tmp_path / "manifests"
    assert len(list((manifest / "moves.jsonl.spool").glob("*.jsonl"))) == 5
    assert len((manifest / "moves.jsonl").read_bytes().splitlines()) == 2


def test_eui_listing_times_and_reissue_detection(tmp_path, monkeypatch):
    from heliodata import raw_moves
    from heliodata.nrt_products import EUI, held_delivery, listed_modified

    monkeypatch.setattr(raw_moves, "ARCHIVE", tmp_path)
    html = ('<tr><td class="indexcolname"><a href="solo_L2_eui-fsi304-image_20261117T000020153_V00.fits">x</a></td>'
            '<td class="indexcollastmod">2026-11-17 06:14  </td></tr>')
    assert listed_modified(html) == {"solo_L2_eui-fsi304-image_20261117T000020153_V00.fits": "2026-11-17 06:14"}
    held = _fits(tmp_path / "nrt/so/eui/L2/fsi304-image/sidc-V00/2026/11/17/a.fits", "2026-11-17T00:46:11")
    relative = held.relative_to(tmp_path).as_posix()
    assert held_delivery(relative, "2026-11-17 06:14") == "2026-11-17 00:46"  # a later re-issue is listed
    assert held_delivery(relative, "2026-11-17 00:47") == "2026-11-17 00:47"  # the delivery we hold
    product = EUI.__new__(EUI)
    product.catalogued = {"a.fits"}
    assert not product.done("EUI304", "a.fits", {"modified": "2026-11-17 06:14", "delivered_modified": "2026-11-17 00:46"})
    assert product.done("EUI304", "a.fits", {"modified": "2026-11-17 06:14", "delivered_modified": "2026-11-17 06:14"})
    assert not product.done("EUI304", "b.fits", {})


def test_eui_is_withdrawn_only_when_every_url_answers_404(tmp_path, monkeypatch):
    from urllib.error import HTTPError
    import pytest
    from heliodata import network_retry, sidc_feed
    from heliodata.nrt_products import EUI

    def request(url):
        raise HTTPError(url, 404 if "gone" in url else 503, "x", {}, None)

    monkeypatch.setattr(sidc_feed, "request", request)
    monkeypatch.setattr(network_retry, "retry_network", lambda fn: fn())
    product = EUI.__new__(EUI)
    product.downloads = tmp_path
    for urls, code in ((["https://a/busy", "https://b/gone"], 503), (["https://a/gone", "https://b/gone"], 404)):
        with pytest.raises(HTTPError) as error:
            product.download("EUI304", "a.fits", {"urls": urls})
        assert error.value.code == code and product.unavailable(error.value) == (code == 404)


def test_eui_reads_its_own_records_only_without_the_catalogue(monkeypatch):
    from heliodata import nrt_products
    from heliodata.nrt_products import EUI

    class Store:
        calls = 0
        def query(self, *args, **kwargs):
            Store.calls += 1
            return []

    product = EUI.__new__(EUI)
    product.store, product.start = Store(), None
    monkeypatch.setattr(nrt_products, "catalogued", lambda instrument: {"a.fits"})
    product.refresh()
    assert Store.calls == 0
    monkeypatch.setattr(nrt_products, "catalogued", lambda instrument: None)
    product.refresh()
    assert Store.calls == 1
