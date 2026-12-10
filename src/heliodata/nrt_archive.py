"""Immutable native NRT originals with one canonical, queryable catalog."""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from astropy.io import fits

from .files import sha256_file
from .roots import roots
from .storage import contained

SOURCES = {'HMI': ('sdo', 'hmi'), 'AIA': ('sdo', 'aia'), 'EUVI': ('stereo-a', 'euvi'),
           'EUI': ('solar-orbiter', 'eui'), 'PHI': ('solar-orbiter', 'phi')}
CHANNELS = {'HMI': {'los'}, 'AIA': {'171', '193', '304'}, 'EUVI': {'171', '195', '284', '304'},
            'EUI': {'174', '304'}, 'PHI': {'los'}}


def _utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _iso(value):
    return _utc(value).isoformat(timespec='microseconds')


class RawNRTArchive:
    """One native archive; existing legacy references are never moved or deleted.

    Writes are serialized by a SQLite immediate transaction. Files are published
    atomically before the catalog entry commits. Every import retains its exact
    source bytes and authoritative FITS epoch. Queries only read this catalog.
    """
    def __init__(self, base=None, *, min_time='2026-10-01T00:00:00Z', canonical=None):
        from .data_roots import observation_root
        self.base = observation_root(roots().collection('nrt').resolve() if base is None else base,'nrt')
        from .observation_store import ObservationStore, canonical_root
        self.shared = canonical_root(self.base) if canonical is None else bool(canonical)
        self.store = ObservationStore(self.base) if self.shared else None
        self.directory = self.store.directory if self.store else self.base/'nrt'
        self.catalog = self.store.catalog if self.store else self.directory/'catalog.sqlite3'
        self.min_time = _utc(min_time)

    def channel_path(self, instrument, channel):
        source = str(instrument).split('/')[-1].upper()
        if source not in SOURCES or str(channel) not in CHANNELS[source]:
            raise ValueError('Unsupported native NRT source/channel')
        if self.store:
            return self.store.channel_path(source, channel, mode='nrt')
        return self.directory.joinpath(*SOURCES[source], str(channel))

    def _connect(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.catalog, timeout=120)
        # WAL initialization itself can race the first connection in another
        # worker even with SQLite's busy timeout. Established WAL needs no
        # write lock; retry only that brief initial transition.
        for attempt in range(40):
            try:
                if connection.execute('PRAGMA journal_mode').fetchone()[0].lower() != 'wal':
                    connection.execute('PRAGMA journal_mode=WAL')
                break
            except sqlite3.OperationalError as exc:
                if 'locked' not in str(exc).lower() or attempt == 39:
                    connection.close()
                    raise
                time.sleep(.05)
        connection.execute('PRAGMA synchronous=FULL')
        connection.execute('''CREATE TABLE IF NOT EXISTS records (
            id TEXT PRIMARY KEY, source TEXT NOT NULL, channel TEXT NOT NULL,
            observed_at TEXT NOT NULL, t_rec_utc TEXT, sha256 TEXT NOT NULL,
            file TEXT NOT NULL, payload TEXT NOT NULL,
            UNIQUE(source,channel,sha256))''')
        connection.execute('CREATE INDEX IF NOT EXISTS records_time ON records(observed_at)')
        return connection

    @contextmanager
    def _transaction(self):
        connection = self._connect()
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    @staticmethod
    def _native_metadata(path, source, channel, stream, url):
        stat = path.stat()
        if not stat.st_size or stat.st_size % 2880:
            raise ValueError('Native FITS is empty or has a truncated block')
        with fits.open(path, memmap=False, lazy_load_hdus=True) as hdus:
            hdus.verify('exception')
            header = next(h.header.copy() for h in hdus if h.header.get('NAXIS', 0) >= 2)
        if header.get('NAXIS') != 2 or not str(header.get('CTYPE1', '')).upper().startswith('HPLN'):
            raise ValueError('NRT archive requires an original two-dimensional helioprojective image')
        instrument, detector = str(header.get('INSTRUME', '')).upper(), str(header.get('DETECTOR', '')).upper()
        if source=='PHI':
            from .phi_ll import native_phi_detector
            detector=native_phi_detector(header)
        recorded = None
        if source == 'HMI':
            from . import jsoc
            identity = str(header.get('DRMS_ID', ''))
            series = identity.split(':')[0].split('[')[0]
            if (series != 'hmi.M_720s_nrt' or 'HMI' not in instrument
                    or stream not in {'nrt', 'jsoc-nrt'}
                    or not jsoc.hmi_quality_allowed(header.get('QUALITY'), allowed_bits=0x400)):
                raise ValueError('Canonical HMI NRT requires quality-valid hmi.M_720s_nrt originals')
            observed = jsoc._parse_jsoc_tai_utc(str(header.get('T_OBS', '')))
            recorded = jsoc._parse_jsoc_tai_utc(str(header.get('T_REC', '')))
            if observed is None or recorded is None:
                raise ValueError('HMI original lacks actual T_OBS/T_REC')
            if url and (urlparse(url).hostname or '').lower() not in {'jsoc.stanford.edu', 'jsoc1.stanford.edu', 'jsoc2.stanford.edu'}:
                raise ValueError('HMI NRT source URL is not an official JSOC endpoint')
            recnum = identity.split(':')[1] if ':' in identity else None
            if not recnum or not recnum.isdecimal():
                raise ValueError('HMI canonical filename requires its actual JSOC record number')
        else:
            from .fits_time import representative_time
            observed = representative_time(header).to_datetime(timezone=UTC)
            series, recnum = None, None
            if source == 'AIA':
                parsed = urlparse(url or '')
                if (not instrument.startswith('AIA') or round(float(header.get('WAVELNTH', 0))) != int(channel)
                        or stream != 'aia-synoptic-nrt' or parsed.scheme != 'https'
                        or parsed.hostname != 'jsoc1.stanford.edu' or parsed.query or parsed.fragment
                        or not parsed.path.endswith(f'_{int(channel):04d}.fits')
                        or not re.fullmatch(r'/data/aia/synoptic/nrt/\d{4}/\d{2}/\d{2}/H\d{4}/AIA\d{8}_\d{6}_0(?:171|193|304)\.fits', parsed.path)):
                    raise ValueError('AIA NRT requires its actual wavelength and official synoptic NRT URL')
            elif source == 'EUVI':
                if (not ('EUVI' in instrument or (instrument == 'SECCHI' and detector == 'EUVI'))
                        or round(float(header.get('WAVELNTH', 0))) != int(channel)
                        or stream not in {'beacon', 'euvi-beacon'}):
                    raise ValueError('EUVI archive requires the actual beacon wavelength')
                parsed = urlparse(url or '')
                if parsed.hostname != 'stereo-ssc.nascom.nasa.gov' or '/beacon/' not in parsed.path:
                    raise ValueError('EUVI beacon provenance requires its official beacon URL')
            elif source == 'EUI':
                if (instrument != 'EUI' or detector != 'FSI'
                        or round(float(header.get('WAVELNTH', 0))) != int(channel)
                        or not receipt_stream({'url': url}) <= {'eui-lastday', 'eui-lastweek'}
                        or not receipt_stream({'url': url})):
                    raise ValueError('EUI NRT requires actual FSI and lastDayFSI/lastWeekFSI provenance')
            elif source == 'PHI':
                from .phi_ll import is_phi_ll_url
                parsed = urlparse(url or '')
                parameters={key.lower():values for key,values in parse_qs(parsed.query).items()}
                repository_query=re.fullmatch(
                    r"\s*SELECT\s+filepath\s*,\s*filename\s+FROM\s+v_ll_repository_file\s+WHERE\s+filename\s*=\s*'([^'/]+\.fits)'\s*",
                    parameters.get('query',[''])[0],re.IGNORECASE)
                repository_ll=(parsed.scheme=='https' and parsed.hostname=='soar.esac.esa.int'
                    and parsed.path=='/soar-sl-tap/data' and parameters.get('retrieval_type')==['PRODUCT']
                    and repository_query is not None and repository_query[1]==path.name
                    and re.fullmatch(r'solo_LL02_phi-fdt-blos[^/\\]*\.fits',path.name,re.IGNORECASE)
                    and detector=='FDT' and str(header.get('LEVEL','')).upper()=='LL02')
                if ('PHI' not in instrument or detector not in {'FDT', 'HRT'}
                        or not (is_phi_ll_url(url)
                            or repository_ll
                            or (parsed.hostname == 'soar.esac.esa.int'
                                and parse_qs(parsed.query).get('product_type') == ['LOW_LATENCY']))):
                    raise ValueError('PHI NRT requires original FDT/HRT low-latency BLOS FITS')
                if is_phi_ll_url(url) and (detector!='FDT' or str(header.get('LEVEL','')).upper()!='LL02'):
                    raise ValueError('PHI_LL requires actual PHI-FDT LL02 BLOS')
                if not re.fullmatch(r'solo_LL\d*_phi-(?:fdt|hrt)-blos[^/\\]*\.fits', path.name, re.IGNORECASE):
                    raise ValueError('PHI canonical import is not a native low-latency BLOS image')
        return {'observed_at': _iso(observed), 't_rec_utc': _iso(recorded) if recorded else None,
                'series': series, 'recnum': recnum, 'detector': detector,
                'instrument': instrument, 'quality': header.get('QUALITY'), 'shape': [int(header['NAXIS2']), int(header['NAXIS1'])],
                'unit': str(header.get('BUNIT', '')), 'source_record_id': str(header.get('DRMS_ID', '')) or None}

    @staticmethod
    def _decode(row):
        return json.loads(row[0])

    def import_file(self, source_path, *, source, channel, observed_at, url=None,
                    sha256=None, stream, filename=None, metadata=None):
        source = str(source).upper()
        channel = str(channel)
        folder = self.channel_path(source, channel)
        original = Path(source_path).resolve()
        native = self._native_metadata(original, source, channel, stream, url)
        if self.store and source=='PHI' and native['detector']!='FDT':
            raise ValueError('Canonical PHI observations require the FDT detector')
        actual = _utc(native['observed_at'])
        if actual < self.min_time:
            raise ValueError('Native observation precedes the canonical NRT archive start')
        if abs((actual-_utc(observed_at)).total_seconds()) > 1:
            raise ValueError('Requested observation epoch disagrees with authoritative native FITS time')
        digest = sha256_file(original)
        if sha256 is not None and digest != str(sha256).lower():
            raise ValueError('Native source SHA does not match its acquisition receipt')
        if source == 'HMI':
            stamp = actual.strftime('%Y%m%dT%H%M%S')+f'{actual.microsecond:06d}Z'
            name = f"{native['series']}_{stamp}_{native['recnum']}.fits"
        else:
            name = filename or original.name
        if Path(name).name != name or not name.lower().endswith(('.fits', '.fts')):
            raise ValueError('Canonical native filename must be a plain FITS basename')
        if self.store:
            acquisition = dict(metadata or {})
            acquisition.update(native)
            acquisition.update(validated_native=True,
                stored_representation=acquisition.get('transformation', 'native FITS copied without archive transformation'))
            return self.store.import_file(original, source=source, channel=channel,
                observed_at=actual, url=url, sha256=digest, stream=stream,
                filename=name, metadata=acquisition)
        ident = hashlib.sha256((source+'|'+channel+'|'+digest).encode()).hexdigest()[:24]
        now = datetime.now(UTC).isoformat(timespec='microseconds')
        acquisition = dict(metadata or {})
        acquisition.update(source_file=str(original), original_filename=original.name,
                           source_url=url, source_sha256=digest, validated_native=True)
        with self._transaction() as database:
            database.execute('BEGIN IMMEDIATE')
            previous = database.execute('SELECT payload FROM records WHERE id=?', (ident,)).fetchone()
            if previous:
                record = self._decode(previous)
                canonical = contained(self.directory, record['file'])
                if not canonical.is_file() or sha256_file(canonical) != digest:
                    raise ValueError('Existing canonical original failed its stored SHA')
                record['canonical_file'] = str(canonical)
                record.setdefault('stored_representation', acquisition.get('transformation', 'native FITS copied without archive transformation'))
                if acquisition.get('transformation'):
                    record['stored_representation'] = acquisition['transformation']
                if acquisition.get('original_download_sha256'):
                    record['original_download_sha256'] = acquisition['original_download_sha256']
                if not record.get('collected_at') and acquisition.get('collected_at'):
                    record['collected_at'] = acquisition['collected_at']
                origins = record.setdefault('acquisition_receipts', [])
                if acquisition not in origins:
                    origins.append(acquisition)
                if url and url not in record.setdefault('urls', []):
                    record['urls'].append(url)
                if not record.get('url') and url:
                    record['url'] = url
                if stream not in record.setdefault('streams', []):
                    record['streams'].append(stream)
            else:
                folder.mkdir(parents=True, exist_ok=True)
                canonical = folder/name
                collision = False
                if canonical.exists() and sha256_file(canonical) != digest:
                    collision = True
                    canonical = folder/(Path(name).stem+'__'+digest[:16]+Path(name).suffix)
                    if canonical.exists() and sha256_file(canonical) != digest:
                        raise FileExistsError('Canonical filename collision cannot be resolved without overwriting evidence')
                if not canonical.exists():
                    temporary = canonical.with_name(canonical.name+'.'+uuid.uuid4().hex+'.part')
                    try:
                        with original.open('rb') as incoming, temporary.open('xb') as outgoing:
                            shutil.copyfileobj(incoming, outgoing, length=1024*1024)
                            outgoing.flush()
                            os.fsync(outgoing.fileno())
                        if sha256_file(temporary) != digest:
                            raise ValueError('Copied canonical original failed source SHA verification')
                        temporary.replace(canonical)
                    finally:
                        temporary.unlink(missing_ok=True)
                record = {'schema': 'phomap-native-nrt-v1', 'id': ident, 'source': source,
                    'channel': channel, 'stream': stream, 'streams': [stream],
                    **native, 'actual_time_utc': native['observed_at'], 'sha256': digest,
                    'file': str(canonical), 'archive_file': str(canonical), 'canonical_file': str(canonical),
                    'filename': canonical.name,
                    'original_filename': original.name, 'url': url, 'urls': [url] if url else [],
                    'collected_at': acquisition.get('collected_at'), 'archived_at': now,
                    'status': 'completed', 'name_collision': collision,
                    'stored_representation': acquisition.get('transformation', 'native FITS copied without archive transformation'),
                    'original_download_sha256': acquisition.get('original_download_sha256'),
                    'acquisition': acquisition, 'acquisition_receipts': [acquisition]}
            database.execute('INSERT INTO records(id,source,channel,observed_at,t_rec_utc,sha256,file,payload) VALUES (?,?,?,?,?,?,?,?) '
                'ON CONFLICT(id) DO UPDATE SET payload=excluded.payload',
                (ident, source, channel, record['observed_at'], record['t_rec_utc'], digest, str(canonical),
                 json.dumps(record, sort_keys=True)))
            receipt = canonical.with_name(canonical.name+'.json')
            temporary_receipt = receipt.with_name(receipt.name+'.'+uuid.uuid4().hex+'.part')
            temporary_receipt.write_text(json.dumps(record, indent=2), encoding='utf-8')
            temporary_receipt.replace(receipt)
        return record

    def query(self, start, end, *, source=None):
        """Inclusive UTC range, optionally for one instrument; no directory/FITS sweep."""
        source = str(source).upper() if source else None
        if self.store:
            return [record for record in self.store.query(start, end, source=source, stream='nrt')
                if record['source'] in CHANNELS and record['channel'] in CHANNELS[record['source']]
                and any(stream in {'nrt', 'jsoc-nrt', 'aia-synoptic-nrt', 'beacon', 'euvi-beacon',
                                  'eui-lastday', 'eui-lastweek', 'low-latency'}
                       for stream in record.get('streams', []))
                and (not record.get('t_rec_utc') or _utc(record['t_rec_utc']) <= _utc(end))]
        if not self.catalog.is_file():
            return []
        if _utc(start) > _utc(end):
            raise ValueError('Native NRT archive range start exceeds end')
        query = ('SELECT payload FROM records WHERE observed_at>=? AND observed_at<=? '
                 'AND (t_rec_utc IS NULL OR t_rec_utc<=?)')
        values = [_iso(start), _iso(end), _iso(end)]
        if source:
            query += ' AND source=?'
            values.append(source)
        with closing(sqlite3.connect(self.catalog.as_uri()+'?mode=ro', uri=True, timeout=10)) as connection:
            rows = connection.execute(query + ' ORDER BY observed_at,source,channel', values).fetchall()
        return [self._decode(row) for row in rows]


def receipt_stream(receipt):
    """Identify a feed from a recorded acquisition URL, not a product filename."""
    urls=[]
    def visit(value):
        if isinstance(value,dict):
            for key,item in value.items():
                if key in {'url','download_url','source_url','import_origin'} and isinstance(item,str):urls.append(item)
                elif isinstance(item,(dict,list)):visit(item)
        elif isinstance(value,list):
            for item in value:visit(item)
    visit(receipt)
    found=set()
    for url in urls:
        parsed=urlparse(url);host=(parsed.hostname or '').lower();path=parsed.path.lower()
        if host=='jsoc1.stanford.edu' and path.startswith('/data/aia/synoptic/nrt/'):
            found.add('aia-synoptic-nrt')
        elif host in {'sidc.be','data.observatory.be'} or host.endswith('.sidc.be'):
            if '/lastdayfsi/' in path:found.add('eui-lastday')
            elif '/lastweekfsi/' in path:found.add('eui-lastweek')
            elif '/eui/data/' in path or '/science/solo/eui/l2/' in path:found.add('eui-science')
        elif host=='stereo-ssc.nascom.nasa.gov':
            if '/beacon/' in path:found.add('euvi-beacon')
            elif '/ins_data/secchi/l0/' in path or '/ins_data/secchi/l0_ymd/' in path:found.add('euvi-science')
        elif host=='soar.esac.esa.int' and 'eui-fsi' in parsed.query.lower():found.add('eui-science')
    return found
