"""Reject short ADAPT v2, v3, hmi-los and regular GONG fixed Carrington responses before they can become held deliveries."""

from __future__ import annotations

import io
import re
import zlib
from datetime import date

import numpy as np
from astropy.io import fits

ROOT = "https://gong.nso.edu/adapt/maps/special/fdt_preliminary_runs/v3/hmi/"
V2 = "https://gong.nso.edu/adapt/maps/special/fdt_preliminary_runs/v2/"
LOS = "https://gong.nso.edu/adapt/maps/hmi-los/"
GONG = "https://gong.nso.edu/adapt/maps/gong/"
ROOTS = (ROOT, V2 + "hmi/", V2 + "hmi_fdt/", LOS, GONG)
PREFIXES = {
    ROOT + "adapt40411_045012_": ("HMI", "4.05.02"),
    V2 + "hmi/adapt40411_042012_": ("HMI", "4.0200"),
    V2 + "hmi_fdt/adapt40911_042012_": ("HMI_FDT", "4.0200"),
}
FILE = re.compile(
    r"(?P<prefix>"
    + "|".join(map(re.escape, PREFIXES))
    + r")(?P<day>\d{8})2000_i\w+\.fts"
)
# The regular ADAPT-HMI and ADAPT-GONG maps are gzipped; the file name holds major and minor of MODELVER (043 -> 4.03.xx).
REGULAR_FILE = re.compile(
    rf"(?:{re.escape(LOS)}(?:\d{{4}}/)?adapt404|{re.escape(GONG)}(?:\d{{4}}/)?adapt403)"
    + r"11_(?P<major>\d\d)(?P<minor>\d)012_"
    + r"(?P<day>\d{8})(?P<hour>\d\d)(?P<minute>\d\d)_i\w+\.fts\.gz"
)
SIZE = 3_407_040  # Five HDUs in these fixed Carrington releases, after gunzip.


def supported(url):
    return bool(FILE.fullmatch(url) or REGULAR_FILE.fullmatch(url))


def unpack(url, raw):
    """The FITS bytes and whether the delivery ended properly (gzip trailer and CRC; a plain file by its length)."""
    if not REGULAR_FILE.fullmatch(url):
        return raw, len(raw) == SIZE
    stream = zlib.decompressobj(31)
    try:
        data = stream.decompress(raw)
    except zlib.error as exc:
        raise ValueError(f"Damaged ADAPT gzip ({exc})") from exc
    return data, stream.eof and not stream.unused_data and len(data) == SIZE


def primary(url, header):
    if m := REGULAR_FILE.fullmatch(url):
        instrument, clock = "GONG" if url.startswith(GONG) else "HMI", f"{m['hour']}:{m['minute']}:00"
        model = str(header.get("MODELVER", "")).strip()
        if not re.fullmatch(rf"{int(m['major'])}\.0{m['minor']}\.\d\d", model):
            raise ValueError("ADAPT header disagrees with delivery")
        header = {**header, "MODELVER": model}
    elif m := FILE.fullmatch(url):
        instrument, model = PREFIXES[m["prefix"]]
        clock = "20:00:00"
    else:
        raise ValueError("Expected an ADAPT Carrington delivery")
    day = date.fromisoformat(m["day"])
    required = {
        "MAPTIME": f"{day}T{clock}",
        "MAPDATA": instrument,
        "MODELVER": model,
        "NREAL": 12,
        "BITPIX": -32,
        "NAXIS": 3,
        "NAXIS1": 360,
        "NAXIS2": 180,
        "NAXIS3": 12,
        "CRLNGEDG": 0.0,
    }
    if any(header.get(k) != v for k, v in required.items()):
        raise ValueError("ADAPT header disagrees with delivery")


def verify(url, raw):
    raw, complete = unpack(url, raw)
    if not complete:
        raise ValueError(f"Incomplete ADAPT delivery ({len(raw)}/{SIZE})")
    with fits.open(io.BytesIO(raw), memmap=False) as hdus:
        hdus.verify("exception")
        primary(url, hdus[0].header)
        if len(hdus) != 5 or [h.name.lower() for h in hdus] != [
            "primary",
            "ensemparminfo",
            "ensemstatinfo",
            "ensemstatinfo2",
            "stddev",
        ]:
            raise ValueError("Missing ADAPT extensions")
        if any(
            ("CHECKSUM" in h.header and h.verify_checksum() != 1)
            or ("DATASUM" in h.header and h.verify_datasum() != 1)
            for h in hdus
        ):
            raise ValueError("ADAPT checksum mismatch")
        values = hdus[0].data
        std = hdus[4].data
        if (
            values.shape != (12, 180, 360)
            or not np.isfinite(values).all()
            or np.any(values == hdus[0].header["MISSING"])
            or std.shape != (180, 360)
            or not np.isfinite(std).all()
            or any(len(h.data) != 12 for h in hdus[1:4])
        ):
            raise ValueError("Invalid ADAPT array or ensemble")
        if hdus[4].fileinfo()["datLoc"] + hdus[4].fileinfo()["datSpan"] != len(raw):
            raise ValueError("Incorrect ADAPT FITS length")
        lat = np.cos(np.deg2rad(np.arange(-89.5, 90.0)))
        for key, sl in (
            ("mnMapAll", slice(None)),
            ("mnMapNH", slice(90, None)),
            ("mnMapSH", slice(0, 90)),
        ):
            means = np.average(
                values[:, sl].mean(-1, dtype=float), axis=1, weights=lat[sl]
            )
            if not np.allclose(means, hdus[3].data[key], rtol=0, atol=1e-4):
                raise ValueError("Inconsistent ADAPT map statistics")


def checked_transfer(url, path, fetch):
    candidate = path.with_name(path.name + ".incoming")
    try:
        fetch(candidate)
        verify(url, candidate.read_bytes())
        candidate.replace(path)
    finally:
        candidate.unlink(missing_ok=True)


def extension(url, target, prefix, fetch):
    from . import series

    if not supported(url) or target.name != url.rsplit("/", 1)[1]:
        raise ValueError("Wrong ADAPT target")
    held, complete = unpack(url, prefix)
    if complete or not 0 < len(prefix) < SIZE:
        raise ValueError("Expected a truncated ADAPT delivery")
    primary(url, fits.Header.fromfile(io.BytesIO(held)))
    fresh = fetch(url)
    if not fresh.startswith(prefix):
        raise ValueError("Provider file differs from the held prefix")
    verify(url, fresh)
    if target.read_bytes() != prefix:
        raise ValueError("Held bytes changed during validation")
    if (
        series.store(target.parent, target.name, fresh) != "replaced"
        or target.read_bytes() != fresh
    ):
        raise ValueError("ADAPT delivery was not stored as verified")
    return fresh


def repair(args, progress=print):
    import hashlib
    import time
    from contextlib import closing

    from . import (
        approvals,
        collect,
        collect_runs,
        lookup,
        on_demand,
        raw_catalog,
        series,
    )
    from .sci_transfer import ByteLimit

    if (
        len(args.url) != 1
        or not 0 < args.rate_mb <= 5
        or getattr(args, "single", False)
    ):
        raise ValueError(
            "One individually approved ADAPT delivery and 0 < rate <= 5 required"
        )
    (url,) = args.url
    if not supported(url) or url not in approvals.REFRESH:
        raise ValueError("Exact ADAPT refresh approval required")
    collect.require_approved(url)
    name = url.rsplit("/", 1)[1]
    root = collect.sci_archive.archive()
    scope = collect.request_scope(args.by, args) + "-adapt"
    counts = dict(files=1, held=0, nofile=0, failed=0, left=1)
    with (
        collect_runs.track(
            collect.LOCKS, on_demand.database(root), args, scope, 1
        ) as update,
        collect.transfer_lock(name),
    ):
        with closing(lookup._connect()) as db:
            (row,) = db.execute(
                "SELECT path,bytes,sha256 FROM files WHERE name=? AND status='current'",
                (name,),
            )
        expected = "f-raw/" + str(collect.file_target(url))
        if row["path"] != expected or not 0 < row["bytes"] < SIZE:
            raise ValueError("Unexpected ADAPT path or size")
        target = root / expected
        prefix = target.read_bytes()
        previous = hashlib.sha256(prefix).hexdigest()
        if row["sha256"] not in (None, previous) or len(prefix) != row["bytes"]:
            raise ValueError("Held file does not match the catalogue")
        held, complete = unpack(url, prefix)
        if complete:
            raise ValueError("Held ADAPT delivery is already complete")
        primary(url, fits.Header.fromfile(io.BytesIO(held)))
        log = dict(
            name=name,
            previous_bytes=len(prefix),
            previous_sha256=previous,
            expected=SIZE,
        )
        if not args.plan:
            started = time.monotonic()
            update("fetching", counts=collect_runs.counts(counts))
            data = extension(
                url, target, prefix, lambda address: series.get(address, tries=1)
            )
            sha = hashlib.sha256(data).hexdigest()
            if raw_catalog.register([target], root, source=url, sha256=sha) != 1:
                raise ValueError("ADAPT catalogue registration failed")
            time.sleep(
                ByteLimit(args.rate_mb).delay(len(data), started, time.monotonic())
            )
            log.update(sha256=sha, bytes=len(data), prefix_verified=True)
            counts.update(held=1, left=0)
        update("done", final=True, counts=collect_runs.counts(counts))
    return {
        "request": scope,
        ("plan" if args.plan else "done"): counts,
        "extensions": [log],
    }
