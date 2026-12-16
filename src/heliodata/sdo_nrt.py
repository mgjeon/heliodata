"""JSOC NRT transfer rules for the HMI and HMI map collectors (heliodata.nrt_products.HMI, HMIMap): acquire a segment from JSOC
(MEDOC as fallback), check it, and write its DRMS keywords into its FITS header.

These were the library half of the retired standalone collector scripts/collect_sdo_nrt.py (removed 2026-11-24; run alone it
wrote outside D:/raw). The NRT collectors are the only HMI collectors.

Every JSOC segment is stored with its DRMS keywords in the FITS header (the JSOC export contract,
``jsoc._normalize_jsoc_fits_headers``, ``M=1`` keywords typed as drms types them): SUMS segments carry only the array. The receipt keeps the
SHA-256 and size of the bytes JSOC served as ``raw_sha256``/``raw_bytes``.
"""
import json
import os
import re
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

import requests
from astropy.io import fits

from . import jsoc
from .vpn_route import using_vpn, vpn_fallback, with_vpn_fallback

SERIES = ('hmi.m_720s_nrt', 'hmi.mrdailysynframe_720s_nrt',
          'hmi.mrdailysynframe_polfil_720s_nrt')


def now():
    return datetime.now(UTC).isoformat()


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value, indent=2), encoding='utf-8')
    os.replace(temporary, path)


def validate(path):
    digest = jsoc._sha256_file(path)
    headers = []
    with fits.open(path, memmap=False) as hdus:
        hdus.verify('exception')
        images = 0
        for hdu in hdus:
            if hdu.data is not None:
                # Force compressed-image decoding before publication.
                images += 1
                headers.append({k: str(hdu.header[k]) for k in
                                ('T_OBS', 'T_REC', 'DATE-OBS', 'QUALITY', 'BUNIT')
                                if k in hdu.header})
        if not images:
            raise ValueError('No FITS image payload')
    return {'sha256': digest, 'bytes': path.stat().st_size, 'fits_headers': headers}


def image_hdu(hdus):
    """Index of the HDU holding the image: 1 for tile-compressed segments, 0 for plain arrays (synoptic maps, synframes)."""
    return next(i for i, hdu in enumerate(hdus) if hdu.header.get('NAXIS', 0) >= 2 or hdu.header.get('ZNAXIS', 0) >= 2)


def attach_keywords(path, item, primary_keys, recnum=None, series=None):
    """Rewrite ``path`` (a downloaded segment) with the record's DRMS keywords in its image header; returns validate()
    of the result plus the identity of the bytes JSOC served. With ``recnum`` the header also gets DRMS_ID
    (``series``, JSOC's own spelling, default the listed name) and RECNUM. T_REC_index, a listing aid, is not a header keyword."""
    raw = {'raw_sha256': jsoc._sha256_file(path), 'raw_bytes': path.stat().st_size}
    keywords = {k: v for k, v in item['keywords'].items() if k != 'T_REC_index'}
    if recnum is not None:
        keywords['*recnum*'] = str(recnum)
    normalized = path.with_name(path.name + '.keywords')
    with fits.open(path, do_not_scale_image_data=True, memmap=False) as hdus:
        jsoc._normalize_jsoc_fits_headers(hdus, keywords, hdu_index=image_hdu(hdus), series=series or item['series'],
                                          segment=item['segment']['name'], primary_keys=primary_keys)
        hdus.writeto(normalized, overwrite=True, output_verify='silentfix')
    try:
        verified = validate(normalized)
        os.replace(normalized, path)
    finally:
        normalized.unlink(missing_ok=True)
    return {**verified, **raw, 'header_keywords': 'jsoc-export-v2' if recnum is not None else 'jsoc-keywords-no-recnum-v2'}


@vpn_fallback
def medoc_source(item):
    """Bind MEDOC's local file to the exact JSOC series, slot and storage unit."""
    if item['series'] != SERIES[0] or item['segment']['name'] != 'magnetogram':
        raise ValueError('MEDOC support is verified only for hmi.m_720s_nrt magnetogram')
    index = int(item['keywords']['T_REC_index'])
    params = {'start': 0, 'limit': 2, 'p[0]': 'LISTBOXMULTIPLE|series_name|' + item['series'],
              'filter[0][columnAlias]': 't_rec_index', 'filter[0][data][type]': 'numeric',
              'filter[0][data][comparison]': 'eq', 'filter[0][data][value]': str(index)}
    endpoint = 'https://idoc-medoc.ias.u-psud.fr/webs_IAS_SDO_HMI_dataset/records'
    response = requests.get(endpoint, params=params, timeout=30)
    response.raise_for_status()
    payload = response.json()
    if payload.get('success') is not True or int(payload.get('total', -1)) != 1:
        raise ValueError('MEDOC has no unique matching record: ' + str(payload))
    row = payload['data'][0]
    sunum = re.fullmatch(r'/SUM\d+/D(\d+)/S\d+/[^/]+', item['segment']['storage_path'])
    if (sunum is None or str(row['sunum']) != sunum[1] or
            row['series_name'].lower() != item['series'].lower() or
            int(row['t_rec_index']) != index):
        raise ValueError('MEDOC/JSOC identity mismatch')
    location = row['ias_location']
    if not re.fullmatch(r'/SUM\d+/D' + sunum[1] + r'/S\d+', location):
        raise ValueError('MEDOC metadata exists but native file is not locally available')
    url = 'https://idoc-medoc.ias.u-psud.fr/sitools/datastorage/user' + location + '/magnetogram.fits'
    return url, {'provider': 'MEDOC', 'metadata_url': response.url,
                 'queried_utc': now(), 'record': row}


def download_medoc(url, partial, *, chunk_bytes=1024 * 1024):
    """Fetch every byte via verified HTTP ranges; cap concurrency at four."""
    first = with_vpn_fallback(requests.get, url, headers={'Range': 'bytes=0-0'}, timeout=20)
    first.raise_for_status()
    match = re.fullmatch(r'bytes 0-0/(\d+)', first.headers.get('Content-Range', ''))
    if first.status_code != 206 or match is None or len(first.content) != 1:
        raise ValueError('MEDOC did not honor the byte range')
    total = int(match[1])
    modified = first.headers.get('Last-Modified')
    local = threading.local()

    def fetch(offset):
        if not hasattr(local, 'session'):
            local.session = requests.Session()
        stop = min(offset + chunk_bytes, total) - 1
        headers = {'Range': f'bytes={offset}-{stop}'}
        if modified:
            headers['If-Unmodified-Since'] = modified
        def transfer(session):
            started = time.monotonic()
            with session.get(url, headers=headers, timeout=20, stream=True) as response:
                response.raise_for_status()
                expected = f'bytes {offset}-{stop}/{total}'
                if response.status_code != 206 or response.headers.get('Content-Range') != expected:
                    raise ValueError('MEDOC byte-range identity/length changed')
                if modified and response.headers.get('Last-Modified') != modified:
                    raise ValueError('MEDOC source revision changed during transfer')
                data = bytearray()
                for part in response.iter_content(65536):
                    data.extend(part)
                    if time.monotonic() - started > 120:
                        raise TimeoutError('MEDOC range transfer exceeded 120 seconds')
                if len(data) != stop - offset + 1:
                    raise ValueError('Incomplete MEDOC range')
                return data

        def read():
            if using_vpn():
                # A pooled direct connection would otherwise survive the route change.
                with requests.Session() as session:
                    return transfer(session)
            return transfer(local.session)

        for attempt in range(3):
            try:
                return with_vpn_fallback(read) if attempt == 0 else read()
            except (requests.RequestException, TimeoutError):
                if attempt == 2:
                    raise
                time.sleep(2 * (attempt + 1))

    with ThreadPoolExecutor(max_workers=4) as pool, partial.open('wb') as stream:
        for block in pool.map(fetch, range(0, total, chunk_bytes)):
            stream.write(block)
    if partial.stat().st_size != total:
        raise ValueError('Incomplete MEDOC file')


def source_unavailable(exc):
    """Only transport/service unavailability admits a mirror fallback."""
    if isinstance(exc, HTTPError):
        return exc.code in (404, 408, 410, 429) or 500 <= exc.code < 600
    return isinstance(exc, (URLError, TimeoutError, ConnectionError))


def acquire(item, partial, provider, base):
    url = jsoc.jsoc_segment_url(item['segment']['storage_path'], base_url=base)
    source = {'provider': 'JSOC', 'jsoc_url': url}
    failures = []

    @vpn_fallback
    def fetch_jsoc():
        started = time.monotonic()
        with urlopen(url, timeout=30) as response, partial.open('wb') as stream:
            shutil.copyfileobj(response, stream)
            expected = getattr(response, 'headers', {}).get('Content-Length')
        received = partial.stat().st_size
        if expected is not None and received != int(expected):
            raise ValueError(f'Incomplete JSOC segment; no mirror substitution; received={received} expected={expected} '
                             f'elapsed={time.monotonic() - started:.1f}s')

    if provider != 'medoc':
        for attempt in range(3):
            try:
                fetch_jsoc()
                # FITS/identity failures must never silently switch providers.
                verified = validate(partial)
                return verified, url, source
            except Exception as exc:
                if not source_unavailable(exc):
                    raise
                failures.append({'utc': now(), 'error': str(exc)})
                # A missing file stays missing: asking again only repeats the request.
                if isinstance(exc, HTTPError) and exc.code in (404, 410):
                    break
                if attempt < 2:
                    time.sleep(2 * (attempt + 1))
        if provider != 'auto' or item['series'] != SERIES[0]:
            raise URLError('JSOC unavailable after bounded retries: ' + failures[-1]['error'])
    url, medoc = medoc_source(item)
    download_medoc(url, partial)
    return validate(partial), url, {**source, **medoc, 'fallback_from_jsoc': failures}
