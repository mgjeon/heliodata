"""Collect JSOC's keyword-only AIA pointing series in UTC daily tables."""

from __future__ import annotations

import hashlib
import os
from datetime import timedelta
from itertools import groupby
from pathlib import PurePosixPath
from tempfile import NamedTemporaryFile

import numpy as np
import pandas as pd
from astropy.table import QTable
from astropy.time import Time
from sunpy.time import parse_time

from . import jsoc, on_demand, raw_catalog

SERIES = "aia.master_pointing3h"
UNITS = {"X0": "pix", "Y0": "pix", "IMSCALE": "arcsec / pix", "INSTROT": "deg"}


def target(day):
    relative = PurePosixPath("series/jsoc/aia-master-pointing") / f"{day:%Y%m%d}" / "pointing.ecsv"
    return on_demand.on_f(relative)


def query(first, last):
    # T_START is the prime key. An earlier row may still apply at midnight.
    start, stop = first - timedelta(days=2), last + timedelta(days=1)
    ds = f"{SERIES}[{start}T00:00:00.000Z-{stop}T00:00:00.000Z]"
    return {"op": "rs_list", "ds": ds, "key": "**ALL**", "M": "1"}


def table(payload, ds):
    """Match aiapy's time, unit and missing-value conventions at JSOC M=1 precision."""
    count = int(payload.get("count", 0))
    if int(payload.get("status", 0)) or payload.get("error") or not 0 < count < 5000:
        raise ValueError(f"JSOC pointing query failed for {ds}: {str(payload.get('error', count))[:250]}")
    columns = {k["name"]: k["values"] for k in payload["keywords"]}
    required = {"T_START", "T_STOP", "VERSION"} | {
        f"A_{wave}_{field}" for wave in (171, 193, 304) for field in UNITS
    }
    if not required <= columns.keys() or any(len(column) != count for column in columns.values()):
        raise ValueError("Incomplete JSOC pointing columns")
    frame = pd.DataFrame(columns)
    for name in frame:
        if name not in {"ORIGIN", "TELESCOP", "DATE", "T_HKVALS", "T_START", "T_STOP"}:
            frame[name] = pd.to_numeric(frame[name], errors="coerce")
    rows = QTable.from_pandas(frame)
    for name in ("T_START", "T_STOP"):
        rows[name] = parse_time(rows[name]).utc
    if np.any(rows["T_START"] >= rows["T_STOP"]):
        raise ValueError("Invalid JSOC pointing interval")
    for name in rows.colnames:
        unit = UNITS.get(name.rsplit("_", 1)[-1])
        if unit:
            values = np.ma.asarray(rows[name], dtype=float).filled(np.nan)
            rows[name] = values
            rows[name].unit = unit
    rows.meta.update(source="jsoc", series=SERIES, query=ds, query_precision="JSOC M=1 maximum precision",
                     conversion="aiapy JSOC time/unit/missing-value conventions")
    rows.sort("T_START")
    return rows


def save(root, day, rows, url):
    first = Time(day.isoformat())
    stop = Time((day + timedelta(days=1)).isoformat())
    subset = rows[(rows["T_START"] < stop) & (rows["T_STOP"] > first)]
    if not len(subset):
        return False
    path = root / target(day)
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".part", delete=False) as stream:
        temp = path.parent / stream.name
    try:
        subset.write(temp, format="ascii.ecsv", overwrite=True)
        digest = hashlib.sha256(temp.read_bytes()).hexdigest()
        os.link(temp, path)  # atomic, refuses to replace an existing day
    finally:
        temp.unlink(missing_ok=True)
    if raw_catalog.register([path], root, source=url, sha256=digest) != 1:
        raise ValueError(f"Unregistered AIA pointing table: {day}")
    return True


def run(root, days, plan, update, progress):
    from .collect import require_approved

    missing = [d for d in sorted(set(days)) if not (root / target(d)).is_file()]
    counts = dict(files=len(set(days)), held=len(set(days)) - len(missing), left=len(missing),
                  failed=0, nofile=0, errors=0)
    batches = []
    for _, group in groupby(missing, key=lambda d: (d.year, d.month)):
        dates = list(group)
        params = query(dates[0], dates[-1])
        url = jsoc.jsoc_info_url(params)
        require_approved(url)
        batches.append((dates, params, url))
    result = {"series": SERIES, "plan": counts.copy(), "days": [str(d) for d in missing]}
    if plan or not missing:
        update("done", final=True, counts=counts)
        return result
    on_demand.ensure_f_raw(root)
    for dates, params, url in batches:
        update("fetching", counts=counts)
        rows = table(jsoc._jsoc_info(params), params["ds"])
        for day in dates:
            if save(root, day, rows, url):
                counts["held"] += 1
                counts["left"] -= 1
            else:
                counts["nofile"] += 1
                progress(f"No pointing interval for {day}")
        progress(f"{SERIES}: {counts['held']}/{counts['files']} days held")
    update("incomplete" if counts["left"] else "done", final=True, counts=counts)
    return result | {"done": counts}
