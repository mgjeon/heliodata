"""One-file science transfers: an exact JSOC record with its DRMS keywords in the header, an HTTP map file, the transfer rate limit.

heliodata.sci_fetch uses these to fill D:/raw. The quality-rejected fetchers of phomap.sci_transfer, which serve PHOMAP research
views and write beside the old science catalog instead of D:/raw, stay in PHOMAP.
"""
from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from urllib.error import HTTPError

from astropy.io import fits

from . import jsoc
from .direct_fetch import curl_to_file, is_direct

FAILURES = (OSError, ValueError, RuntimeError, KeyError, StopIteration, sqlite3.OperationalError)


def fetch_listed(series: str, record: dict, segment: str, primary_keys: str, recnum: str, path: Path) -> dict:
    """Fetch one JSOC record already listed with its keywords (key **ALL**) and segments, so one listing can serve many records."""
    if path.is_file():
        return {"status": "present", "file": str(path)}
    storage = next((s["storage_path"] for s in jsoc._segment_list(record) if s["name"] == segment), "")
    if not str(storage).startswith("/SUM"):
        if not jsoc.sums_answering():
            raise RuntimeError("JSOC storage is not answering")
        return {"status": "no file"}

    def validate(candidate):
        with fits.open(candidate, memmap=False) as hdus:
            header = next(h.header for h in hdus if h.header.get("NAXIS", 0) >= 2)  # phasemaps phases: a cube
        if not str(header.get("DRMS_ID", "")).startswith(f"{series}:{recnum}:"):
            raise ValueError("Downloaded JSOC record differs from its listing")

    try:
        jsoc._download_atomic_normalized(jsoc.jsoc_segment_url(storage), path, keywords=jsoc._keyword_map(record), series=series,
                                         segment=segment, hdu_index=1, primary_keys=primary_keys, validator=validate)
    except HTTPError as exc:
        if exc.code == 404:  # A storage unit can be listed for a record whose segment holds no file.
            return {"status": "no file"}
        raise
    return {"status": "downloaded", "file": str(path)}


def fetch_map_file(url: str, path: Path) -> None:
    """One HTTP file to path, by direct curl where the host allows it."""
    from . import adapt_v3
    from . import spdf_cdf

    if adapt_v3.FILE.fullmatch(url):
        return adapt_v3.checked_transfer(url, path, lambda dest: _transfer_http(url, dest))
    if spdf_cdf.WIND.fullmatch(url):
        return spdf_cdf.checked_transfer(path, lambda dest: _transfer_http(url, dest))
    from . import spdf_science

    if spdf_science.supported(url):
        return spdf_science.checked_transfer(path, lambda dest: _transfer_http(url, dest))
    return _transfer_http(url, path)


def _transfer_http(url: str, path: Path) -> None:
    if is_direct(url):
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_name(path.name + ".direct.part")
        try:
            curl_to_file(url, partial)
            partial.replace(path)
            return
        except OSError:
            partial.unlink(missing_ok=True)
    jsoc._download_atomic(url, path)


class ByteLimit:
    """Holds a finished download back until the bytes so far fit the rate, so transfers average at most mb_per_second."""

    def __init__(self, mb_per_second: float):
        self.rate = mb_per_second * 1e6
        self.free = 0.0
        self.lock = threading.Lock()

    def delay(self, size: int, started: float, now: float) -> float:
        with self.lock:
            self.free = max(self.free, started) + size / self.rate
            return max(0.0, self.free - now)


def over_jsoc_limit(exc: BaseException) -> bool:
    """The machine-wide JSOC limit (request_guard), also when a caller re-raised it as a plain error with its message."""
    from .request_guard import JsocLimitExceeded

    return isinstance(exc, JsocLimitExceeded) or "in the last hour" in str(exc)
