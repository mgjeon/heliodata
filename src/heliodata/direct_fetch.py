"""Download from archives other than JSOC outside the VPN, when a run asks for it.

curl is excluded from the VPN by split tunneling (PHOMAP 935ed7c1^:docs/JSOC_VPN_OPERATIONS.md) and PHOMAP Python is not. JSOC needs the VPN,
so it is never fetched this way. Only a run that sets PHOMAP_DIRECT_DOWNLOADS=1 changes route: the NRT collectors do not.
A failure here is a failure of this route, so the caller falls back to its normal request through the VPN.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import urlopen

from .vpn_route import using_vpn

SWITCH = "PHOMAP_DIRECT_DOWNLOADS"
VPN_ONLY_SUFFIX = ".stanford.edu"
# Hosts that answer faster through the VPN, so they stay on it even when a run asks for direct downloads. SOAR on 2026-11-12:
# the same 4.4 MB EUI file took 128 s and 135 s by curl outside the VPN and 19.5 s by Python through it; STEREO SSC and GONG were
# 3.5x and 2.7x faster outside (PHOMAP 935ed7c1^:docs/SCI_ARCHIVE.md).
VPN_FASTER = ("soar.esac.esa.int",)
SECONDS = 600
# JSOC files (SUMS segments) outside the VPN, a separate switch the NRT collectors do not set. On 2026-11-12 an HMI magnetogram
# came at 0.51-0.69 MB/s from the university line against 0.12-0.16 MB/s through the Korean and Seattle VPN exits, with no
# block (PHOMAP 935ed7c1^:docs/JSOC_VPN_OPERATIONS.md). curl bypasses the http.client hook of request_guard, so each transfer is admitted there
# explicitly. http://jsoc.stanford.edu/SUM... always answers 302 to the same path on https://jsoc1.stanford.edu, so curl asks
# there at once and follows no redirect: one admitted request is one request (a redirect fails and falls back to the VPN).
JSOC_SWITCH = "PHOMAP_DIRECT_JSOC"


def is_direct(url: str) -> bool:
    host = urlparse(url).hostname or ""
    return (not using_vpn() and os.environ.get(SWITCH) == "1" and not host.endswith(VPN_ONLY_SUFFIX) and host not in VPN_FASTER
            and shutil.which("curl") is not None)


def is_direct_jsoc(url: str) -> bool:
    host = urlparse(url).hostname or ""
    return not using_vpn() and os.environ.get(JSOC_SWITCH) == "1" and host.endswith(VPN_ONLY_SUFFIX) and shutil.which("curl") is not None


def sums_url(url: str) -> str:
    """The jsoc1 HTTPS address JSOC redirects a SUMS file to (http://jsoc.stanford.edu/SUM... -> https://jsoc1.stanford.edu/SUM...)."""
    parts = urlparse(url)
    if parts.hostname == "jsoc.stanford.edu" and parts.path.startswith("/SUM"):
        return "https://jsoc1.stanford.edu" + parts.path
    return url


def curl_jsoc_to_file(url: str, path: Path) -> None:
    """One JSOC file by curl outside the VPN, counted in the machine-wide JSOC ledger first (JsocLimitExceeded beyond it)."""
    from .request_guard import admit

    url = sums_url(url)
    admit(url)
    curl_to_file(url, path, redirects=0)


def curl_to_file(url: str, path: Path, redirects: int | None = None) -> None:
    """--fail refuses an error page, and curl itself reports a transfer cut short of its Content-Length. `redirects` caps the
    redirects followed (0: none, curl fails on one)."""
    from .transfer_progress import receiving
    receiving(path)
    cap = [] if redirects is None else ["--max-redirs", str(redirects)]
    done = subprocess.run(["curl", "--fail", "--location", *cap, "--silent", "--show-error", "--connect-timeout", "20", "--max-time", str(SECONDS),
                           "--output", str(path), url], capture_output=True, text=True)
    if done.returncode:
        raise OSError(f"curl exit {done.returncode}: {done.stderr.strip()[:200]}")


class _Downloaded:
    """A finished download with the read() of a response. curl has already checked its length, so no headers are given."""

    headers: dict = {}

    def __init__(self, stream):
        self._stream = stream

    def read(self, *args):
        return self._stream.read(*args)


@contextmanager
def open_url(url: str, timeout: float):
    """The body of url: fetched outside the VPN when asked and possible, otherwise as a normal request."""
    if is_direct(url):
        folder = tempfile.mkdtemp(prefix="phomap-direct-")
        try:
            path = Path(folder) / "body"
            try:
                curl_to_file(url, path)
            except OSError:
                path = None
            if path is not None:
                with path.open("rb") as stream:
                    yield _Downloaded(stream)
                return
        finally:
            shutil.rmtree(folder, ignore_errors=True)
    with urlopen(url, timeout=timeout) as response:
        yield response
