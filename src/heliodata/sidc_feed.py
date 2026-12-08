"""The SIDC's rolling EUI-FSI feeds (lastDayFSI, lastWeekFSI): their listing, one request, the file check and the name time.

The NRT EUI collector (heliodata.nrt_products.EUI) is their only collector; these helpers were in the retired standalone
collector src/nrt_so/eui.py (removed 2026-11-24).
"""
import re
from datetime import datetime, timezone
from html.parser import HTMLParser
from urllib.request import Request, urlopen

BASE = 'https://data.observatory.be/science/solo/eui/'
SOURCES = ('lastDayFSI', 'lastWeekFSI')
PATTERN = re.compile(r'solo_L2_eui-fsi(?:174|304)-image(?:-short)?_[A-Za-z0-9_.-]+\.fits')


class Listing(HTMLParser):
    """FSI file names linked from a feed's directory page."""

    def __init__(self):
        super().__init__()
        self.names = set()

    def handle_starttag(self, tag, attrs):
        href = dict(attrs).get('href', '')
        if tag == 'a' and PATTERN.fullmatch(href):
            self.names.add(href)


def request(url, method='GET'):
    return urlopen(Request(url, method=method, headers={'User-Agent': 'solo-fsi-archive/1.0'}),
                   timeout=30 if method == 'HEAD' or url.endswith('/') else 120)


def validate(path):
    """Raise unless `path` is a whole FITS file whose checksums hold and that holds an EUI-FSI 174 or 304 image."""
    from astropy.io import fits

    if path.stat().st_size == 0 or path.stat().st_size % 2880:
        raise ValueError('FITS empty or truncated block')
    # Stored checksums cover the compressed binary table, not the virtual image.
    with fits.open(path, memmap=False, checksum=True, disable_image_compression=True) as hdus:
        hdus.verify('exception')
        for hdu in hdus:
            if 'CHECKSUM' in hdu.header and hdu.verify_checksum() != 1:
                raise ValueError('FITS CHECKSUM failed')
            if 'DATASUM' in hdu.header and hdu.verify_datasum() != 1:
                raise ValueError('FITS DATASUM failed')
            if hdu.data is not None:
                _ = hdu.data.shape
    with fits.open(path, memmap=False) as hdus:
        found_fsi = False
        for hdu in hdus:
            if hdu.data is not None and hdu.data.ndim == 2:
                if (str(hdu.header.get('INSTRUME', '')).upper() != 'EUI'
                        or str(hdu.header.get('DETECTOR', '')).upper() != 'FSI'
                        or round(float(hdu.header.get('WAVELNTH', 0))) not in (174, 304)):
                    raise ValueError('EUI archive requires an actual EUI-FSI 174/304 image')
                found_fsi = True
        if not found_fsi:
            raise ValueError('EUI archive contains no FSI image')


def nominal(name):
    """UTC time in an FSI file name (to the microsecond)."""
    found = re.search(r"_(\d{8}T\d{6})(\d{0,6})_V", name)
    if not found:
        raise ValueError("Missing native FSI filename epoch")
    value = datetime.strptime(found[1], "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
    return value.replace(microsecond=int(found[2].ljust(6, "0") or "0"))
