"""Discover STEREO-A EUVI beacon originals through NASA's ASCII summary.

NASA's linked monthly ``sccAYYYYMM.img.eu`` file is a pipe-delimited text
catalog, despite its extension. ``sccwritesummary.pro`` writes DATE-OBS to
whole seconds, EUVI WAVELNTH into the column named Polar, and NMISSING into
NMISS. These are discovery metadata: downloaded FITS remain authoritative for
fractional DATE-OBS, DATE-AVG, wavelength, geometry, and physical integrity.
Only FITS hrefs actually present in the official daily beacon index are returned.
"""
import math
import re
from datetime import UTC, date, datetime
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import PurePosixPath
from urllib.parse import unquote, urljoin, urlsplit
from urllib.request import urlopen

HOST = 'stereo-ssc.nascom.nasa.gov'
SUMMARY = f'https://{HOST}/data/beacon/ahead/secchi/summary/'
IMAGES = f'https://{HOST}/pub/beacon/ahead/secchi/img/euvi/'
NAME = re.compile(r'^(\d{8})_(\d{6})_n7euA\.fts$')
BEACON_NAME = re.compile(r'^(\d{8})_(\d{6})_n7euA\.fts$', re.IGNORECASE)
COLUMNS = ['FileName', 'DateObs', 'Tel', 'Exptime', 'Xsize', 'Ysize', 'Filter', 'Polar', 'Prog', 'OSnum', 'Dest', 'FPS', 'LED', 'CMPRS', 'NMISS']
WAVELENGTHS = (171, 195, 304)
FORMAT_SOURCE = f'https://{HOST}/instruments/software/secchi/secchi_software_in_ssw/idl/pipeline/sccwritesummary.pro'


class CatalogError(ValueError):
    """The response cannot safely establish a beacon discovery catalog."""


def _day(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:raise ValueError('Beacon datetime must be timezone-aware')
        return value.astimezone(UTC).date()
    if isinstance(value, date):return value
    text = str(value)
    return datetime.strptime(text, '%Y%m%d' if re.fullmatch(r'\d{8}', text) else '%Y-%m-%d').date()


def _official_url(url):
    parsed = urlsplit(url)
    if (parsed.scheme != 'https' or parsed.hostname != HOST or parsed.username or parsed.password
            or parsed.port not in (None, 443) or parsed.query or parsed.fragment):
        raise CatalogError('Only a query-free official NASA HTTPS beacon URL is allowed')
    path = unquote(parsed.path)
    if '%' in path or '\\' in path or any(part in ('.', '..') for part in path.split('/')):
        raise CatalogError('Unsafe beacon URL path')
    if not re.match(r'^/(?:pub|data)/beacon/ahead/secchi/(?:summary/|img/euvi/)', path):
        raise CatalogError('URL is outside the STEREO-A SECCHI beacon archive')
    return url


class _Links(HTMLParser):
    def __init__(self):super().__init__();self.links=[]
    def handle_starttag(self, tag, attrs):
        if tag.lower() == 'a':
            href = dict(attrs).get('href')
            if href:self.links.append(href)


def _links(text):
    parser = _Links();parser.feed(text)
    if not re.search(r'<(?:html|!doctype|pre|a)\b', text, re.IGNORECASE):
        raise CatalogError('Expected an official HTML directory listing')
    return parser.links


def parse_beacon_catalog(text, *, day=None):
    """Parse the exact observed NASA schema; never interpret Filter as wavelength."""
    lines = text.lstrip('\ufeff').splitlines()
    if not lines or lines[0].split() != COLUMNS:
        raise CatalogError('Unrecognized SECCHI ASCII summary header')
    selected_day = _day(day) if day is not None else None
    records = {};saw_separator=False
    for number, line in enumerate(lines[1:], 2):
        if not line.strip():continue
        if re.fullmatch(r'=+', line.strip()):saw_separator=True;continue
        fields = [field.strip() for field in line.split('|')]
        if not saw_separator or len(fields) != 15:
            raise CatalogError(f'Malformed SECCHI summary row {number}')
        name = fields[0];match = NAME.fullmatch(name)
        if not match or fields[2] != 'EUVI' or fields[10] != 'SW':
            raise CatalogError(f'Row {number} is not a STEREO-A EUVI n7 space-weather original')
        try:
            filename_time = datetime.strptime(match[1] + match[2], '%Y%m%d%H%M%S').replace(tzinfo=UTC)
            observed = datetime.strptime(fields[1], '%Y/%m/%d %H:%M:%S').replace(tzinfo=UTC)
            wavelength = int(fields[7]);exposure = float(fields[3]);shape = [int(fields[5]), int(fields[4])]
            missing = int(fields[14]);observation_number = int(fields[9])
        except ValueError as exc:raise CatalogError(f'Invalid SECCHI summary values at row {number}') from exc
        if (abs((observed-filename_time).total_seconds())>1 or wavelength not in (171, 195, 284, 304) or not math.isfinite(exposure)
                or exposure < 0 or min(shape) <= 0 or missing < 0):
            raise CatalogError(f'Inconsistent SECCHI summary values at row {number}')
        record = {'filename':name,'observed_at':observed.isoformat(),'catalog_dateobs_utc':observed.isoformat(),
            'filename_time_utc':filename_time.isoformat(),'wavelength':wavelength,'telescope':'EUVI',
            'spacecraft':'stereo-a','stream':'beacon','exposure_seconds_catalog':exposure,'shape_catalog':shape,
            'filter_catalog':fields[6],'program_catalog':fields[8],'observation_number_catalog':observation_number,
            'destination_catalog':fields[10],'compression_catalog':fields[13],'missing_blocks_catalog':missing,
            'filename_dateobs_offset_seconds':(filename_time-observed).total_seconds(),
            'catalog_line':number,'time_reference':'catalog DATE-OBS truncated to whole seconds; FITS DATE-AVG remains authoritative'}
        previous = records.get(name)
        if previous and {k:v for k,v in previous.items() if k!='catalog_line'} != {k:v for k,v in record.items() if k!='catalog_line'}:
            ignored={'catalog_line','missing_blocks_catalog','catalog_revisions'}
            if {k:v for k,v in previous.items() if k not in ignored}!={k:v for k,v in record.items() if k not in ignored}:
                raise CatalogError(f'Conflicting duplicate beacon filename at row {number}')
            # Repeated delivery summaries may revise NMISS. Keep both discovery
            # revisions; downloaded FITS is still the authoritative validation.
            revisions=previous.get('catalog_revisions',[{'line':previous['catalog_line'],'nmiss':previous['missing_blocks_catalog']}])
            revisions.append({'line':number,'nmiss':missing})
            if previous['missing_blocks_catalog']<missing:record=previous.copy()
            record['catalog_revisions']=revisions
        records[name] = record
    if not saw_separator:raise CatalogError('SECCHI summary separator is missing')
    return sorted((r for r in records.values() if selected_day is None or datetime.fromisoformat(r['filename_time_utc']).date()==selected_day),
                  key=lambda r:r['observed_at'])


def _fetch(url, timeout, cache):
    from .nrt_bandwidth import install
    install('sta')
    _official_url(url)
    if cache is not None and url in cache:return cache[url]
    with urlopen(url, timeout=timeout) as response:
        final = response.geturl() if hasattr(response, 'geturl') else url
        _official_url(final);raw = response.read(2_000_001)
        if len(raw)>2_000_000:raise CatalogError('Beacon discovery response exceeds the metadata size limit')
        try:text=raw.decode('ascii')
        except UnicodeDecodeError as exc:raise CatalogError('Beacon discovery response is not ASCII') from exc
        headers=getattr(response,'headers',{})
        result={'url':final,'text':text,'sha256':sha256(raw).hexdigest(),'bytes':len(raw),
                'last_modified':headers.get('Last-Modified'),'content_type':headers.get('Content-Type')}
    if cache is not None:cache[url]=result
    return result


def discover_beacon(day, *, timeout=30, cache=None):
    """Return linked native files for one UTC day, with saved-catalog provenance.

    Pass a fresh shared ``cache`` for a collection cycle to read its monthly text
    once. Failed/malformed metadata never means data absence. A daily index can
    lead its monthly summary: such linked originals retain wavelength=None until
    the acquisition owner validates the actual FITS. No Science fallback is used.
    """
    from .network_retry import retry_network
    day = _day(day);month_name = f'sccA{day:%Y%m}.img.eu'
    # Each URL gets the shared immediate retries; a failure after them stays in ``errors``.
    def fetch(url):
        return retry_network(lambda: _fetch(url, timeout, cache))
    result={'schema':'phomap-beacon-catalog-v1','day':day.isoformat(),'status':'query_failed',
        'catalog_index_url':SUMMARY,'catalog_url':None,'source_sha256':None,'raw_text':None,
        'listing_url':IMAGES+day.strftime('%Y%m%d')+'/', 'records':[],'errors':[],
        'format_source':FORMAT_SOURCE,'data_absence_verified':False}
    metadata={};catalog_ok=False;listing_ok=False;catalog_problem='catalog_query_failed'
    try:
        index=fetch(SUMMARY);result['catalog_index_sha256']=index['sha256']
        choices=[urljoin(index['url'],href) for href in _links(index['text'])
                 if PurePosixPath(unquote(urlsplit(href).path)).name==month_name]
        if not choices:catalog_problem='catalog_not_listed';raise CatalogError('Monthly EUVI beacon summary is not linked by the official index')
        for choice in choices:
            _official_url(choice)
            if not re.fullmatch(rf'/(?:pub|data)/beacon/ahead/secchi/summary/{re.escape(month_name)}',unquote(urlsplit(choice).path)):
                raise CatalogError('Monthly summary link has an unexpected path')
        result['catalog_url']=choices[0];source=fetch(choices[0])
        result.update(catalog_url=source['url'],source_sha256=source['sha256'],raw_text=source['text'],
                      source_bytes=source['bytes'],catalog_last_modified=source['last_modified'])
        metadata={r['filename']:r for r in parse_beacon_catalog(source['text'],day=day)};catalog_ok=True
    except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
        if isinstance(exc,CatalogError) and catalog_problem!='catalog_not_listed':catalog_problem='catalog_malformed'
        result['errors'].append({'phase':'catalog','status':catalog_problem,'error':f'{type(exc).__name__}: {exc}','data_absence_verified':False})
    links={}
    try:
        listing=fetch(result['listing_url']);result.update(listing_url=listing['url'],listing_sha256=listing['sha256'],listing_text=listing['text'])
        for href in _links(listing['text']):
            filename=PurePosixPath(unquote(urlsplit(href).path)).name;match=NAME.fullmatch(filename)
            if not match:continue
            linked=urljoin(listing['url'],href);_official_url(linked)
            if not re.fullmatch(rf'/(?:pub|data)/beacon/ahead/secchi/img/euvi/{day:%Y%m%d}/{re.escape(filename)}',unquote(urlsplit(linked).path)):
                raise CatalogError('Native FITS href escapes its official beacon day')
            if match[1]!=day.strftime('%Y%m%d'):raise CatalogError('Native beacon href has an inconsistent day')
            datetime.strptime(match[1]+match[2],'%Y%m%d%H%M%S');links[filename]=linked
        listing_ok=True
    except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
        links={};result['errors'].append({'phase':'listing','status':'listing_query_failed',
            'error':f'{type(exc).__name__}: {exc}','data_absence_verified':False})
    for filename,linked in sorted(links.items()):
        row=metadata.get(filename)
        if row is None:
            match=NAME.fullmatch(filename)
            row={'filename':filename,'observed_at':None,'wavelength':None,'telescope':'EUVI','spacecraft':'stereo-a','stream':'beacon',
                'filename_time_utc':datetime.strptime(match[1]+match[2],'%Y%m%d%H%M%S').replace(tzinfo=UTC).isoformat(),
                'time_reference':'filename only; actual FITS metadata not yet validated'}
        if row.get('wavelength') is not None and row['wavelength'] not in WAVELENGTHS:continue
        result['records'].append({**row,'url':linked,'catalog_match':filename in metadata,
                                  'catalog_url':result['catalog_url'],'catalog_sha256':result['source_sha256']})
    result.update(catalog_record_count=len(metadata),linked_record_count=len(links),
        catalog_only=[r for name,r in metadata.items() if name not in links],listing_only=[name for name in links if name not in metadata],
        catalog_wavelength_counts={str(wave):sum(r['wavelength']==wave for r in metadata.values()) for wave in WAVELENGTHS})
    result['status']=('catalog_listing_mismatch' if result['catalog_only'] else 'completed') if catalog_ok and listing_ok else \
        ('listing_query_failed' if not listing_ok else catalog_problem)
    return result
