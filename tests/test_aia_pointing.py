import hashlib
from argparse import Namespace
from datetime import date

import numpy as np
import pytest
from astropy import units as u
from astropy.table import QTable

from heliodata import aia_pointing, collect, jsoc, raw_catalog, sci_archive


def payload():
    values = dict(T_START=["2026-01-08T21:00:00.000000Z", "2026-01-09T06:00:00.000000Z"],
                  T_STOP=["2026-01-09T06:00:00.000000Z", "2026-01-10T00:00:00.000000Z"],
                  VERSION=["14", "15"])
    for wave in (171, 193, 304):
        for field in aia_pointing.UNITS:
            values[f"A_{wave}_{field}"] = ["0.600001", "MISSING"]
    return dict(status=0, count=2, keywords=[{"name": k, "values": v} for k, v in values.items()])


def test_selected_days(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(collect, "LOCKS", tmp_path / "locks")
    monkeypatch.setattr(sci_archive, "archive", lambda: tmp_path)
    monkeypatch.setattr(jsoc, "_jsoc_info", lambda params: calls.append(params) or payload())
    first = date(2026, 1, 9)
    args = Namespace(what="aia-pointing", by="test", days=[first, first, date(2026, 1, 10)], plan=True)
    assert collect.collect(args)["plan"]["left"] == 2
    assert not calls and not (tmp_path / "f-raw").exists()
    args.plan = False
    done = collect.collect(args)["done"]
    assert done["held"] == done["nofile"] == 1 and len(calls) == 1
    assert calls[0]["M"] == "1" and "2026-01-07" in calls[0]["ds"]
    path = tmp_path / aia_pointing.target(first)
    with raw_catalog.connect(raw_catalog.database(tmp_path)) as db:
        row = db.execute("SELECT day,sha256,observation FROM files").fetchone()
        assert tuple(row) == ("2026-01-09", hashlib.sha256(path.read_bytes()).hexdigest(), "aia-master-pointing")
    t = QTable.read(path)
    assert len(t) == 2 and t["T_START"][0].utc.isot.startswith("2026-01-08")
    assert np.isnan(t["A_304_X0"].value[1]) and t["A_193_IMSCALE"].unit == u.arcsec / u.pix
    assert t["A_171_INSTROT"].unit == u.deg and t["A_304_Y0"].unit == u.pix
    args.days = [first]
    assert collect.collect(args)["plan"]["left"] == 0 and len(calls) == 1


def test_incomplete_pointing_query():
    data = payload()
    data["keywords"].pop()
    with pytest.raises(ValueError, match="Incomplete"):
        aia_pointing.table(data, "test")
    with pytest.raises(ValueError, match="query failed"):
        aia_pointing.table({"status": 1}, "test")
