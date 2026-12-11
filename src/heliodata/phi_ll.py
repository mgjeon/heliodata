"""Discover linked native PHI FDT LL02 BLOS originals in the MPS PHI_LL archive.

This module reads HTML indexes only. The acquisition owner validates actual FITS
metadata and preserves every published revision; filename times are nominal.
"""
import re
from datetime import UTC, datetime
from hashlib import sha256
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, build_opener

ARCHIVE_URL = 'https://www2.mps.mpg.de/data/outgoing/valori/PHI_LL/'
_PREFIX = '/data/outgoing/valori/PHI_LL/'
FILE_PATTERN = re.compile(r'solo_LL02_phi-fdt-blos_(\d{8}T\d{6})_V([A-Za-z0-9]+)_(\d+)\.fits')
DAY_PATTERN = re.compile(r'\d{4}-\d{2}-\d{2}')


def native_phi_detector(header):
    """Resolve the explicit legacy 2024 LL02 FDT magnetogram label.

    Preserve the original FITS. A prose detector label alone is insufficient;
    require the independently identifying telescope, instrument and level.
    """
    detector=str(header.get('DETECTOR','')).strip().upper()
    if (detector=='FDT MAGNETOGRAM'
            and str(header.get('TELESCOP','')).strip().upper()=='SOLO/PHI/FDT'
            and str(header.get('INSTRUME','')).strip().upper()=='PHI'
            and str(header.get('LEVEL','')).strip().upper()=='LL02'):
        return 'FDT'
    return detector


class _Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.hrefs = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == 'a':
            href = dict(attrs).get('href')
            if href:
                self.hrefs.append(href)


def _utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('PHI_LL discovery requires timezone-aware UTC bounds')
    return value.astimezone(UTC)


def _official(url):
    parsed = urlsplit(url)
    return (parsed.scheme == 'https' and parsed.netloc == 'www2.mps.mpg.de'
            and not parsed.query and not parsed.fragment and '%' not in parsed.path
            and '\\' not in parsed.path and parsed.path.startswith(_PREFIX)
            and not any(part in {'.', '..'} for part in parsed.path.split('/')))


class _ArchiveRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, newurl):
        if not _official(newurl):
            raise ValueError('PHI_LL redirect escapes the official archive')
        return super().redirect_request(request, response, code, message, headers, newurl)


def urlopen(url, *, timeout=30):
    return build_opener(_ArchiveRedirect()).open(url, timeout=timeout)


def is_phi_ll_url(url):
    """Exact official date-directory/native FDT BLOS URL; no SOAR/HRT fallback."""
    if not isinstance(url, str) or not _official(url):
        return False
    relative = urlsplit(url).path[len(_PREFIX):]
    parts = relative.split('/')
    if len(parts) != 2 or not DAY_PATTERN.fullmatch(parts[0]) or not FILE_PATTERN.fullmatch(parts[1]):
        return False
    try:
        datetime.strptime(parts[0], '%Y-%m-%d')
        datetime.strptime(FILE_PATTERN.fullmatch(parts[1])[1], '%Y%m%dT%H%M%S')
    except ValueError:
        return False
    return True


def read_index(timeout=30):
    """The PHI_LL archive index (its date directories)."""
    return _read(ARCHIVE_URL, timeout)


def _read(url, timeout):
    from .network_retry import retry_network
    return retry_network(lambda:_read_once(url,timeout))


def _read_once(url, timeout):
    if not _official(url):
        raise ValueError('PHI_LL index escapes the official archive owner')
    with urlopen(url, timeout=timeout) as response:
        final = response.geturl() if hasattr(response, 'geturl') else url
        if not _official(final) or urlsplit(final).path != urlsplit(url).path:
            raise ValueError('PHI_LL index redirected outside the official archive')
        raw = response.read()
    text = raw.decode('utf-8', errors='replace')
    parser = _Links()
    parser.feed(text)
    return {'url': final, 'sha256': sha256(raw).hexdigest(), 'bytes': len(raw),
            'raw_text': text, 'hrefs': parser.hrefs, 'status': 'queried'}


def discover_phi_ll(start, end, *, timeout=30, defer=(), first=(), index=None):
    """Return every actually linked revision in inclusive nominal UTC bounds.

    Date directories are read in three groups: ``first`` in its given order (directory URLs a listing refused without
    requesting them, longest waiting first), then the rest newest first, then ``defer`` newest first (requested and
    failed in the previous pass). An error refused without a request has ``unsent`` true. A collector passing its
    unsent directories as ``first``, longest waiting first, requests every directory within finitely many passes,
    however many keep stalling. ``index`` is an archive index already read (``read_index``), so callers listing one
    day at a time ask for the index once per pass instead of once per day."""
    start, end = _utc(start), _utc(end)
    if start > end:
        raise ValueError('PHI_LL range start exceeds end')
    result = {'schema': 'phomap-phi-ll-discovery-v1', 'archive_url': ARCHIVE_URL,
        'start': start.isoformat(), 'end': end.isoformat(), 'status': 'query_failed',
        'records': [], 'sources': [], 'errors': [], 'data_absence_verified': False,
        'record_count': 0,
        'time_reference': 'nominal filename UTC; actual FITS DATE-AVG is authoritative'}
    def error(phase, url, exc):
        result['errors'].append({'phase': phase, 'url': url, 'status': 'query_failed',
            'error': f'{type(exc).__name__}: {exc}', 'data_absence_verified': False,
            'unsent': bool(getattr(exc, 'unsent', False))})
    try:
        index = read_index(timeout) if index is None else index
        result['sources'].append(index)
    except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
        error('index', ARCHIVE_URL, exc)
        return result
    directories = {}
    for href in index['hrefs']:
        # Parent/sort/unrelated links are ordinary index furniture, not inputs.
        basename = urlsplit(href).path.rstrip('/').rsplit('/', 1)[-1]
        if not DAY_PATTERN.fullmatch(basename):
            continue
        linked = urljoin(index['url'], href)
        try:
            expected = _PREFIX+basename+'/'
            if (not _official(linked) or urlsplit(linked).path != expected
                    or any(part in {'.', '..'} for part in urlsplit(href).path.split('/'))):
                raise ValueError('PHI_LL date href is not an exact linked official date directory')
            day = datetime.strptime(basename, '%Y-%m-%d').date()
            if start.date() <= day <= end.date():
                directories[linked] = day
        except ValueError as exc:
            error('date_href', linked, exc)
    seen = set()
    deferred, rank = set(defer), {url: index for index, url in enumerate(first)}
    order = sorted(directories.items(), key=lambda item: (rank.get(item[0], len(rank)), item[0] in deferred,
                                                          -item[1].toordinal()))
    for directory, day in order:
        try:
            listing = _read(directory, timeout)
            result['sources'].append(listing)
        except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
            error('listing', directory, exc)
            continue
        for href in listing['hrefs']:
            name = urlsplit(href).path.rsplit('/', 1)[-1]
            match = FILE_PATTERN.fullmatch(name)
            if not match:
                continue
            linked = urljoin(listing['url'], href)
            try:
                if (not is_phi_ll_url(linked)
                        or urlsplit(linked).path != urlsplit(listing['url']).path+name
                        or any(part in {'.', '..'} for part in urlsplit(href).path.split('/'))):
                    raise ValueError('PHI_LL FITS href escapes its linked date or owner')
                nominal = datetime.strptime(match[1], '%Y%m%dT%H%M%S').replace(tzinfo=UTC)
                if not start <= nominal <= end or linked in seen:
                    continue
                seen.add(linked)
                result['records'].append({'filename': name, 'url': linked,
                    'nominal_time': nominal.isoformat(), 'nominal_time_utc': nominal.isoformat(),
                    'data_item_id': match[3], 'identifier': match[3], 'revision': match[2],
                    'source': 'PHI', 'detector': 'FDT', 'level': 'LL02', 'stream': 'phi-ll',
                    'listing_url': listing['url'], 'listing_sha256': listing['sha256'],
                    'index_url': index['url'], 'index_sha256': index['sha256'],
                    'data_absence_verified': False})
            except ValueError as exc:
                error('fits_href', linked, exc)
    # All revisions remain present. This flag helps consumers identify the most
    # recent publication without deleting originals or inventing replacement data.
    newest = {}
    for row in result['records']:
        newest[row['identifier']] = max(newest.get(row['identifier'], ''), row['revision'])
    for row in result['records']:
        row['latest_revision'] = row['revision'] == newest[row['identifier']]
    result['records'].sort(key=lambda row: (row['nominal_time'], row['identifier'], row['revision'], row['url']))
    result['status'] = 'partial_query_failed' if result['errors'] and result['records'] else 'query_failed' if result['errors'] else 'completed'
    result['record_count'] = len(result['records'])
    return result
