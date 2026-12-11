"""Listing and download adapters of the NRT collectors (five disk, three map) for ``heliodata.nrt_queue``.

Each adapter keeps its provider's existing discovery, validation and archive
registration rules; only the order of work changes (complete listing first,
prioritized downloads second).
"""
import argparse
import hashlib
import json
import msvcrt
import os
import re
import shutil
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.request import urlopen

from .nrt_queue import Product, Runner
from .roots import roots

NRT_ROOT = roots().collection("nrt")

ROOT = NRT_ROOT
START = datetime(2026, 10, 1, tzinfo=UTC)
# Listing every retained record reads the whole catalog from the USB disk, so not every cycle.
RETAINED_SECONDS = 3600
REPO = Path(__file__).resolve().parents[2]


def catalogued(instrument):
    """Names the raw catalogue (heliodata.raw_catalog) holds as current NRT files of `instrument`, or None when it cannot be
    read; a collector holding by name asks this once per cycle (plan stage 2, PHOMAP docs/SOURCE_DATA_LAYOUT.md section 8)."""
    try:
        from .raw_catalog import names
        return names(instrument, 'nrt')
    except Exception:  # noqa: BLE001  the collector falls back to its own records
        return None


LISTED_MODIFIED = re.compile(r'href="([^"]+\.fits)".*?indexcollastmod">\s*([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2})',
                             re.DOTALL)


def listed_modified(html):
    """File name -> last-modified time ('YYYY-MM-DD HH:MM', the server's clock) from an Apache fancy index page."""
    return {name: when for name, when in LISTED_MODIFIED.findall(html)}


REISSUE_MINUTES = 15.0  # the SIDC listing time is the delivery's FITS DATE to the minute (UTC; checked on 2026-11-24)


def held_delivery(relative, listed):
    """The delivery time to record for a held EUI file without one: the listed time when the file's DATE is within
    REISSUE_MINUTES of it (we hold that delivery), else the file's own DATE (we hold an earlier one; the listing is a re-issue)."""
    from . import raw_moves
    from .raw_store import header_date
    date = header_date(Path(raw_moves.ARCHIVE)/relative)[:16].replace('T', ' ') if relative else ''
    if not date:
        return listed
    gap = (datetime.strptime(listed, '%Y-%m-%d %H:%M')-datetime.strptime(date, '%Y-%m-%d %H:%M')).total_seconds()/60
    return date if gap > REISSUE_MINUTES else listed


def retained_due(product):
    """A downloaded item is already done in the queue, so the retained set may lag behind."""
    return time.monotonic()-getattr(product, 'retained_at', float('-inf')) >= RETAINED_SECONDS


def hours(start, now):
    hour = now.replace(minute=0, second=0, microsecond=0)
    first = start.replace(minute=0, second=0, microsecond=0)
    while hour >= first:
        yield hour.strftime('%Y%m%dT%H'), hour, hour+timedelta(hours=1)
        hour -= timedelta(hours=1)


def days(start, now):
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    first = start.replace(hour=0, minute=0, second=0, microsecond=0)
    while day >= first:
        yield day.strftime('%Y%m%d'), day, day+timedelta(days=1)
        day -= timedelta(days=1)


def http_status(exc):
    return getattr(exc, 'code', None) or getattr(getattr(exc, 'response', None), 'status_code', None)


def listing_ttl(age):
    """Seconds an AIA hour listing stays valid, by how long ago its hour ended: new files land in
    the last few hours, so older directories are asked for hourly rather than every ten minutes."""
    return 600 if age < 3*3600 else 3600


class AIA(Product):
    """AIA synoptic 171/193/304 at every 12-minute UTC slot (HMI 720 s grid)."""
    keys = ('AIA171', 'AIA193', 'AIA304')
    source = 'aia'
    settle = 86400

    def __init__(self, root=ROOT/'sdo/aia/hmi-matched', tolerance=120):
        self.root, self.tolerance, self.kept = Path(root), tolerance, None

    def scopes(self, start, now):
        return list(hours(start, now))

    def refresh(self):
        from .aia_hmi_retention import retained_minutes
        self.kept = retained_minutes(self.root)

    def listing(self, scope, hour, final):
        from .aia_hmi_retention import save, utc
        from .aia_nrt import discover_hour
        from .network_retry import retry_network
        cache = self.root/'metadata'/'listings'/(scope+'.json')
        # A listing saved a day after its hour ended is final; newer ones expire by age (listing_ttl).
        if cache.exists() and (cache.stat().st_mtime > hour.timestamp()+3600+self.settle or
                               time.time()-cache.stat().st_mtime < listing_ttl(time.time()-hour.timestamp()-3600)):
            rows = json.loads(cache.read_text())
        else:
            try:
                rows = retry_network(lambda: discover_hour(hour))
            except Exception as exc:
                # A missing hour directory of a settled hour means no data that hour.
                if http_status(exc) == 404 and final:
                    rows = []
                elif http_status(exc) == 404:
                    return None
                else:
                    raise
            rows = [{**r, 'nominal': r['nominal'].isoformat() if hasattr(r['nominal'], 'isoformat') else r['nominal']} for r in rows]
            save(cache, rows)
        return [{**r, 'nominal': utc(r['nominal'])} for r in rows]

    def list(self, scope, first, last, now):
        from .aia_hmi_retention import CHANNELS, nearest, slots
        final = (now-last).total_seconds() >= self.settle
        rows = self.listing(scope, first, final)
        if rows is None:
            return []
        out = []
        for slot in slots(first, min(last-timedelta(seconds=1), now)):
            for channel in CHANNELS:
                row = nearest(rows, slot, channel, self.tolerance)
                key = 'AIA'+channel
                if row:
                    out.append((key, slot.isoformat(), slot.timestamp(),
                                dict(slot=slot.isoformat(), url=row['url'], filename=row['filename'],
                                     channel=channel, nominal=row['nominal'].isoformat()), False))
                elif final:
                    out.append((key, slot.isoformat(), slot.timestamp(), dict(slot=slot.isoformat(), channel=channel), True))
        return out

    def unavailable(self, error):
        # A listed file the source no longer serves: do not ask for it again until a new listing shows it.
        return http_status(error) in (404, 410)

    def done(self, key, item, payload):
        minute = int(datetime.fromisoformat(item).timestamp()//60)
        reach = self.tolerance//60
        return any(minute+d in self.kept[key[3:]] for d in range(-reach, reach+1))

    def download(self, key, item, payload):
        from .aia_hmi_retention import fetch, minute_delta, save, utc
        from .nrt_cutover import aia
        row = dict(payload, nominal=utc(payload['nominal']))
        legacy = self.root/'matched'/payload['channel']/payload['filename']
        # With the NRT cutover switch on the original goes to the raw archive; its receipts stay beside the old path.
        value, _ = fetch(row, legacy.parent, aia(payload['filename']))
        slot = utc(payload['slot'])
        link = dict(slot_utc=payload['slot'], nominal_delta_seconds=(row['nominal']-slot).total_seconds(),
                    actual_delta_seconds=(utc(value['observed_utc'])-slot).total_seconds(),
                    match_delta_minutes=minute_delta(utc(value['observed_utc']), slot),
                    matching_resolution='UTC-minute; seconds ignored')
        if abs(link['match_delta_minutes'])*60 > self.tolerance:
            raise ValueError('Actual AIA T_OBS exceeds matching tolerance; original preserved')
        save(legacy.with_suffix('.matches.json'), [link])
        self.kept[payload['channel']].add(int(row['nominal'].timestamp()//60))


def sdo_script():
    """The JSOC NRT transfer rules (heliodata.sdo_nrt)."""
    from . import sdo_nrt
    return sdo_nrt


class HMI(Product):
    """HMI NRT magnetograms from JSOC DRMS (the HMI maps have their own collector, HMIMap)."""
    keys = ('HMI',)
    series = {'HMI': 'hmi.m_720s_nrt'}
    source = 'hmi'
    settle = 2*86400

    def __init__(self, root=ROOT/'sdo', provider='jsoc', base='https://jsoc1.stanford.edu'):
        self.root, self.provider, self.base = Path(root), provider, base
        self.segments, self.primary, self.raw = {}, {}, sdo_script()

    def scopes(self, start, now):
        self.start = start
        return list(days(start, now))

    def path(self, payload, token):
        return self.root/payload['series']/token[:2]/(token+'.fits')

    def records(self, series, ds, wanted=None):
        """(token, item, T_OBS, T_REC) per FITS segment of a DRMS record set; ``wanted`` limits the segments."""
        from . import jsoc
        self.structure(series)
        segments = [name for name in self.segments[series] if wanted is None or name in wanted]
        payload = jsoc._jsoc_info({'op': 'rs_list', 'ds': ds, 'key': '**ALL**,T_REC_index', 'seg': ','.join(segments), 'M': '1'})
        if int(payload.get('status', 0)):
            raise ValueError(str(payload.get('error', payload)))
        for row in jsoc._record_rows_from_payload(payload):
            keys = jsoc._keyword_map(row)
            observed = jsoc._parse_jsoc_tai_utc(keys.get('T_OBS', ''))
            recorded = jsoc._parse_jsoc_tai_utc(keys.get('T_REC', ''))
            for segment in jsoc._segment_list(row):
                # Same identity as the raw owner, so existing originals count as done.
                item = {'series': series, 'keywords': keys, 'segment': segment,
                        'observed_utc': observed.isoformat() if observed else None,
                        'recorded_utc': recorded.isoformat() if recorded else None}
                yield hashlib.sha256(json.dumps(item, sort_keys=True).encode()).hexdigest(), item, observed, recorded

    def structure(self, series):
        """FITS segment names and prime keys of ``series``, asked of JSOC once per process."""
        from . import jsoc
        if series not in self.segments:
            structure = jsoc._jsoc_info({'op': 'series_struct', 'ds': series})
            if int(structure.get('status', 0)):
                raise ValueError(str(structure))
            self.segments[series] = [s['name'] for s in structure['segments'] if s['protocol'] == 'fits']
            self.primary[series] = ', '.join(structure.get('primekeys', []))
        return self.segments[series], self.primary[series]

    def interval(self, series, first, last, now):
        """[(key-less) row] of every record of ``series`` observed in [first, min(last, now))."""
        from . import jsoc
        stop = min(last, now)
        window = '['+jsoc._utc_iso_to_jsoc_tai(first.isoformat())+'-'+jsoc._utc_iso_to_jsoc_tai(stop.isoformat())+']'
        for token, item, observed, recorded in self.records(series, series+window):
            epoch = observed or recorded
            if epoch is not None and self.start <= epoch < stop:
                yield token, epoch.timestamp(), item

    def list(self, scope, first, last, now):
        return [(key, token, epoch, item, False) for key, series in self.series.items()
                for token, epoch, item in self.interval(series, first, last, now)]

    def done(self, key, item, payload):
        from .nrt_cutover import held
        dest = self.path(payload, item)
        # The receipt stays here; the original may be here, moved by rawarchive, or where the receipt says.
        receipt = dest.with_suffix('.fits.json')
        return receipt.exists() and held(dest, receipt)

    def recnum(self, payload):
        """The DRMS record number of a listed segment, matched by its storage unit (SUNUM); None when JSOC no longer lists it.
        The listing's keywords and the SUMS file's own header both lack it, and the canonical name needs it."""
        from . import jsoc
        keys, segment = payload.get('keywords', {}), payload.get('segment', {})
        prime = keys.get('T_REC') or keys.get('CAR_ROT')
        sunum = re.search(r'/D(\d+)/', str(segment.get('storage_path', '')))
        if not prime or not sunum:
            return None
        reply = jsoc._jsoc_info({'op': 'rs_list', 'ds': f"{payload['series']}[{prime}]", 'key': '*recnum*,*sunum*', 'seg': segment['name']})
        values = {k['name']: k.get('values', []) for k in reply.get('keywords', [])}
        return next((int(r) for r, u in zip(values.get('*recnum*', []), values.get('*sunum*', [])) if str(u) == sunum[1]), None)

    @staticmethod
    def drms_series(payload):
        """The series name as JSOC spells it in DRMS_ID."""
        return 'hmi.M_720s_nrt' if payload['series'].lower() == 'hmi.m_720s_nrt' else payload['series']

    def canonical(self, payload, recnum):
        """Where a new original goes while the NRT cutover switch is on (nrt_cutover); None when off or not placeable."""
        from .nrt_cutover import jsoc_record
        if recnum is None:
            return None
        drms = f"{self.drms_series(payload)}:{recnum}:{payload['segment']['name']}"
        if self.source == 'hmi':  # magnetograms; HMIMap's synoptic and daily maps go under map/hmi/
            return jsoc_record(drms, payload['keywords'].get('T_REC', ''))
        return jsoc_record(drms, payload['keywords'].get('T_REC', ''), rotation=payload.get('carrington_rotation'), segment_map=True)

    def download(self, key, item, payload):
        dest = self.path(payload, item)
        dest.parent.mkdir(parents=True, exist_ok=True)
        partial = dest.with_suffix('.fits.part')
        _, primary = self.structure(payload['series'])
        try:
            recnum = self.recnum(payload)
        except Exception:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
            recnum = None  # a failed lookup keeps the old path and a header without DRMS_ID rather than discarding the bytes
        verified, url, source = self.raw.acquire(payload, partial, self.provider, self.base)
        # Every JSOC segment is kept with its DRMS keywords in the header (the JSOC export contract).
        verified = self.raw.attach_keywords(partial, payload, primary, recnum, self.drms_series(payload))
        final = self.canonical(payload, recnum) or dest
        final.parent.mkdir(parents=True, exist_ok=True)
        if final == dest:
            os.replace(partial, final)
        else:
            # The raw archive takes it by the one placement rule (heliodata.raw_store): never overwrite another delivery.
            from .raw_store import put
            final = Path(put(partial, final, source=url)['path'])
        located = {} if final == dest else {'file': str(final)}
        self.raw.save(dest.with_suffix('.fits.json'), {**payload, **verified, **source, 'url': url, 'downloaded_utc': self.raw.now(), **located})

    def unavailable(self, error):
        return 'NoDataDirectory' in str(error)

    def relist_seconds(self, scope, first, last, now):
        # JSOC metadata queries: today's records every cycle, the two settling days hourly.
        return 0 if now < last else 3600


# Rotation (CR) maps are collected from this Carrington rotation on, not from START.
CR_FIRST = 2310


def rotation_start(cr):
    """UTC start of Carrington rotation ``cr``."""
    from sunpy.coordinates.sun import carrington_rotation_time
    return carrington_rotation_time(cr).to_datetime(timezone=UTC)


def rotations(start, now):
    """(CR number, start, end) of every Carrington rotation overlapping [start, now], newest first."""
    from astropy.time import Time
    from sunpy.coordinates.sun import (
        carrington_rotation_number,
        carrington_rotation_time,
    )
    first, last = int(carrington_rotation_number(Time(start))), int(carrington_rotation_number(Time(now)))
    edge = lambda cr: carrington_rotation_time(cr).to_datetime(timezone=UTC)
    return [(cr, edge(cr), edge(cr+1)) for cr in range(last, first-1, -1)]


def map_time(keywords, now):
    """Synoptic map time: the earlier of its creation (DATE) and its last data (T_STOP), at most now."""
    from . import jsoc
    times = [jsoc._parse_jsoc_tai_utc(keywords.get('T_STOP', ''))]
    try:
        times.append(datetime.fromisoformat(str(keywords.get('DATE', '')).replace('Z', '+00:00')))
    except ValueError:
        pass
    times = [t for t in times if t is not None]
    return min(times+[now]) if times else None


class HMIMap(HMI):
    """HMI radial-field maps from JSOC DRMS, plain and polar-filled: the synoptic
    map per Carrington rotation and the daily synchronic frame per day.

    Definitive synoptic maps appear after a rotation is complete, sometimes weeks
    later, so rotation scopes stay open 60 days longer. The NRT synoptic map of the
    current rotation, rewritten daily, is its own product ('synoptic-nrt'); every
    version listed is kept as its own item.
    """
    keys = ('synoptic', 'synoptic-nrt', 'synoptic-polfil', 'daily', 'polfil')
    series = {'daily': 'hmi.mrdailysynframe_720s_nrt', 'polfil': 'hmi.mrdailysynframe_polfil_720s_nrt'}
    # The definitive synoptic map, published once a rotation is complete, and the NRT one rewritten daily during it.
    # (NRT versions listed before 2026-11-12 sit in the queue under 'synoptic'; their originals are shared.)
    synoptic = {'synoptic': {'hmi.Synoptic_Mr_720s': 'synopMr'},
                'synoptic-nrt': {'hmi.synoptic_mr_720s_nrt': 'synopMr'},
                'synoptic-polfil': {'hmi.synoptic_mr_polfil_720s': 'Mr_polfil'}}
    source = 'hmimap'
    LATE = timedelta(days=60)

    def relist_seconds(self, scope, first, last, now):
        # Daily frames arrive about every two hours and synoptic versions about daily: no need for every cycle.
        if scope.startswith('CR'):
            return 6*3600
        return 1800 if now < last else 6*3600

    def scopes(self, start, now):
        self.start = start
        first_rotation = rotation_start(CR_FIRST)+timedelta(hours=1)
        return ([('CR%d' % cr, first, last+self.LATE) for cr, first, last in rotations(first_rotation, now)]
                +list(days(start, now)))

    def list(self, scope, first, last, now):
        if not scope.startswith('CR'):
            return super().list(scope, first, last, now)
        cr, out = int(scope[2:]), []
        for key, sources in self.synoptic.items():
            for series, segment in sources.items():
                for token, item, _, _ in self.records(series, f'{series}[{cr}]', {segment}):
                    epoch = map_time(item['keywords'], now)
                    if epoch is None:  # rotation maps since CR_FIRST, whatever their time
                        continue
                    # The map time is when its newest data were taken, not the rotation midpoint.
                    item.update(observed_utc=epoch.isoformat(), carrington_rotation=cr)
                    out.append((key, token, epoch.timestamp(), item, False))
        return out

    def unavailable(self, error):
        # A superseded NRT synoptic version is removed from JSOC.
        return 'NoDataDirectory' in str(error) or http_status(error) == 404


class MapFiles(Product):
    """FITS maps fetched by URL into ``<root>/map/<family>/<key>/...`` with a ``<name>.json`` receipt."""
    family = None

    def __init__(self, root=ROOT, start=START):
        self.root, self.start = Path(root), start
        self.cache = {}

    def path(self, key, name):
        return self.root/'map'/self.family/key/name

    def done(self, key, item, payload):
        from .nrt_cutover import held
        path = self.path(key, item)
        # The receipt stays here; the map may be here, moved by rawarchive, or where the receipt says.
        receipt = path.with_name(path.name+'.json')
        return receipt.is_file() and held(path, canonical=self.canonical(key, item))

    def canonical(self, key, name):
        """Where a new map goes while the NRT cutover switch is on (nrt_cutover); None when off or not placeable."""
        return

    def check(self, key, header):
        """Raise when the FITS header is not the expected map."""

    def download(self, key, item, payload):
        from astropy.io import fits

        from .remote_products import _discard_partial, _fetch_ftp_fits
        legacy, failures = self.path(key, item), []
        # The receipt always sits beside the old path; with the cutover switch on, the map itself goes to the raw archive.
        canonical = self.canonical(key, item)
        staged = canonical.with_name(canonical.name+'.incoming.part') if canonical is not None else None
        path = canonical or legacy
        for url in payload['urls']:
            # Into the raw archive by the one placement rule (heliodata.raw_store): download beside it, check, then place.
            # A file already at the canonical path is reused as before (the SCI fetch may have placed it).
            fresh = canonical is not None and not canonical.is_file()
            incoming = staged if fresh else path
            try:
                fetched = _fetch_ftp_fits(url, incoming)
                with incoming.open('rb') as stream, fits.open(stream, memmap=False) as hdus:
                    self.check(key, next(h.header for h in hdus if h.data is not None))
                if fresh:
                    from .raw_store import put
                    path = Path(put(incoming, canonical, source=url)['path'])
                if staged is not None and staged != canonical:
                    # The collector holds its per-product process lock throughout download().
                    _discard_partial(staged)
                    _discard_partial(staged.with_name(staged.name+'.part'))
                receipt = dict(product=key, name=item, url=url, file=str(path), sha256=fetched['sha256'],
                               bytes=fetched['size_bytes'], observed_utc=payload['observed_utc'],
                               carrington_rotation=payload.get('carrington_rotation'),
                               downloaded_utc=datetime.now(UTC).isoformat())
                legacy.parent.mkdir(parents=True, exist_ok=True)
                temporary = legacy.with_name(legacy.name+'.json.part')
                temporary.write_text(json.dumps(receipt, indent=2), encoding='utf-8')
                temporary.replace(legacy.with_name(legacy.name+'.json'))
                return
            except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
                if incoming != canonical or fresh:
                    _discard_partial(incoming)
                failures.append(exc)
        raise failures[-1]

    def unavailable(self, error):
        return http_status(error) == 404

    def links(self, url):
        # Directory listings are reread at most every ten minutes.
        from urllib.error import HTTPError

        from .network_retry import retry_network
        from .remote_products import _archive_links
        cached = self.cache.get(url)
        if cached is None or time.time()-cached[0] > 600:
            try:
                links = retry_network(lambda: _archive_links(url))
            except HTTPError as exc:
                if exc.code != 404:
                    raise
                links = []  # ADAPT often lists current files at the product root, with no year directory.
            cached = self.cache[url] = (time.time(), links)
        return cached[1]


SWPC_GONG = 'https://services.swpc.noaa.gov/products/gong/'
# A rolling feed's scope never ends, so it never settles.
ROLLING = datetime.max.replace(tzinfo=UTC)
# Product directories, file names and their time fields (UTC): zqs is a NOAA SWPC
# rolling feed; zqs days and nqs rotation months also come from the NSO archive.
GONG_FEEDS = {
    'gong-nqs': ('nqs', re.compile(r'mrnqs(?P<t>\d{6}t\d{4})c(?P<cr>\d{4})_\d{3}\.fits\.gz'), '%y%m%dt%H%M'),
    'gong-zqs': ('zqs', re.compile(r'mrzqs(?P<t>\d{6}t\d{4})c(?P<cr>\d{4})_\d{3}\.fits\.gz'), '%y%m%dt%H%M'),
}


class GONG(MapFiles):
    """GONG zero-point-corrected hourly maps (mrzqs) and rotation maps (mrnqs).

    NOAA SWPC keeps only the newest 72 hourly maps, relisted every cycle. The NSO archive keeps every hourly map per
    UTC day (which also fills what SWPC has dropped) and every rotation map
    per month; a rotation map is written after its rotation ends, so months
    stay open 60 days. The same file from either source is one item.
    """
    keys = tuple(GONG_FEEDS)
    source = 'gong'
    family = 'gong'
    settle = 2*86400
    LATE = timedelta(days=60)

    def scopes(self, start, now):
        # Rotation-map months reach back to CR_FIRST; hourly-map days start at ``start``.
        month = min(start, rotation_start(CR_FIRST)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        months = []
        while month <= now:
            following = (month+timedelta(days=32)).replace(day=1)
            months.append(('nqs-'+month.strftime('%Y%m'), month, following+self.LATE))
            month = following
        return ([('zqs', start, ROLLING)]
                +[('zqs-'+scope, first, last) for scope, first, last in days(start, now)]+months)

    def row(self, key, name, url, now):
        _, pattern, layout = GONG_FEEDS[key]
        match = pattern.fullmatch(name)
        if not match:
            return None
        epoch = datetime.strptime(match['t'], layout).replace(tzinfo=UTC)
        cr = match.groupdict().get('cr')
        if key == 'gong-nqs':
            if int(cr) < CR_FIRST or epoch > now:
                return None
        elif not self.start <= epoch <= now:
            return None
        return (key, name, epoch.timestamp(), dict(urls=[url], observed_utc=epoch.isoformat(),
                                                   carrington_rotation=int(cr) if cr else None), False)

    def list(self, scope, first, last, now):
        from urllib.parse import urlparse
        name = lambda url: Path(urlparse(url).path).name
        if scope == 'zqs':
            rows = [self.row('gong-zqs', name(url), url, now) for url in self.links(SWPC_GONG+'zqs/')]
            return [row for row in rows if row]
        from .remote_products import GONG_QR_ROOT
        folder = (f'{GONG_QR_ROOT}/zqs/{first:%Y%m}/mrzqs{first:%y%m%d}/' if scope.startswith('zqs-')
                  else f'{GONG_QR_ROOT}/nqs/{scope[4:]}/')
        try:
            listed = self.links(folder)
        except Exception as exc:
            if http_status(exc) == 404:
                return []  # the day or month has no map yet
            raise
        if scope.startswith('zqs-'):
            rows = [self.row('gong-zqs', name(url), url, now) for url in listed]
            return [row for row in rows if row and first.timestamp() <= row[2] < last.timestamp()]
        rows = [self.row('gong-nqs', name(url), url, now) for sub in listed
                if sub.endswith('/') and name(sub.rstrip('/')).startswith('mrnqs')
                for url in self.links(sub)]
        return [row for row in rows if row]

    def path(self, key, name):
        # One folder per UTC day keeps the hourly-map folders small.
        day = datetime.strptime(GONG_FEEDS[key][1].fullmatch(name)['t'], GONG_FEEDS[key][2]).strftime('%Y%m%d')
        return self.root/'map'/self.family/key/day/name

    def canonical(self, key, name):
        from .nrt_cutover import map_product
        moment = datetime.strptime(GONG_FEEDS[key][1].fullmatch(name)['t'], GONG_FEEDS[key][2])
        return map_product('gong', 'mr'+GONG_FEEDS[key][0], name, moment)

    def links(self, url):
        # A rolling listing is reread every cycle.
        from .network_retry import retry_network
        from .remote_products import _archive_links
        return retry_network(lambda: _archive_links(url))

    def check(self, key, header):
        if key in ('gong-nqs', 'gong-zqs') and str(header.get('CTYPE1', '')).upper() != 'CRLN-CEA':
            raise ValueError('GONG map requires a Carrington CEA longitude axis')


ADAPT_NAME = re.compile(r'adapt4(?P<frame>[01])\w*_(?P<time>\d{12})_.*\.fts(?:\.gz)?')
ADAPT_BASE = 'https://gong.nso.edu/adapt/maps/'


ADAPT_NRT_FOLDER = {'adapt-hmi-phi': 'hmi-phi-nrt'}
# Provider folder of each ADAPT product (phomap.adapt.ADAPT_PRODUCT_PATHS).
ADAPT_PRODUCT_PATHS = {
    "adapt-gong": "gong",
    "adapt-hmi": "hmi-los",
    "adapt-hmi-phi": "hmi-fdtl",
}


class ADAPT(MapFiles):
    """ADAPT GONG / HMI / HMI-PHI maps in the Carrington frame, with all 12 realizations."""
    keys = ('adapt-gong', 'adapt-hmi', 'adapt-hmi-phi')
    source = 'adapt'
    family = 'adapt'
    settle = 2*86400

    def scopes(self, start, now):
        return list(days(start, now))

    def path(self, key, name):
        return self.root/'map'/self.family/key/ADAPT_NAME.fullmatch(name)['time'][:6]/name

    def canonical(self, key, name):
        from .nrt_cutover import map_product
        moment = datetime.strptime(ADAPT_NAME.fullmatch(name)['time'], '%Y%m%d%H%M')
        # ADAPT-HMI-PHI NRT (hmi-fdtl) has its own folder beside the science v3 run (plan stage 4).
        return map_product('adapt', ADAPT_NRT_FOLDER.get(key, key[len('adapt-'):]), name, moment)

    def list(self, scope, first, last, now):
        from urllib.parse import urlparse
        out = []
        for key in self.keys:
            # Current maps sit at the product root (hmi-los, hmi-fdtl) or in a year folder
            # (gong); a missing folder is not an error while the other one lists.
            links, failure = [], None
            for folder in (f'{first:%Y}/', ''):
                try:
                    links += self.links(f'{ADAPT_BASE}{ADAPT_PRODUCT_PATHS[key]}/{folder}')
                except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
                    if http_status(exc) != 404:
                        failure = exc
            if failure is not None:
                raise failure
            for url in dict.fromkeys(links):
                name = Path(urlparse(url).path).name
                match = ADAPT_NAME.fullmatch(name)
                # The central-meridian frame (adapt41...) repeats the same maps.
                if not match or match['frame'] != '0':
                    continue
                epoch = datetime.strptime(match['time'], '%Y%m%d%H%M').replace(tzinfo=UTC)
                if first <= epoch < last and self.start <= epoch <= now:
                    out.append((key, name, epoch.timestamp(), dict(urls=[url], observed_utc=epoch.isoformat()), False))
        return out

    def check(self, key, header):
        if int(header.get('NAXIS', 0)) < 2:
            raise ValueError('ADAPT map has no image axes')


class EUVI(Product):
    """STEREO-A EUVI beacon 195/304 linked from the official monthly catalog.

    The beacon carries no EUVI 171 (official monthly catalogs 2024-01..2026-11 list only 195 and 304), so 171 is
    not a product."""
    keys = ('EUVI195', 'EUVI304')
    source = 'sta'
    settle = 2*86400

    def __init__(self, root=ROOT, start=START):
        from .archive import path as archive_path
        from .nrt_archive import RawNRTArchive
        self.root, self.start = Path(root), start
        self.archive = RawNRTArchive(self.root, min_time=start)
        self.directory = archive_path(self.root, 'operations/acquisition/euvi/stereo-a')
        self.cache, self.retained = {}, set()

    def scopes(self, start, now):
        return list(days(start, now))

    def refresh(self):
        self.catalogued = catalogued('EUVI')
        self.cache = {}
        if self.catalogued is not None or not retained_due(self):
            return
        self.retained = {u for r in self.archive.query(self.start, datetime.now(UTC), source='EUVI')
                         for u in set(r.get('urls', [])) | {r.get('url')} if u}
        self.retained_at = time.monotonic()

    def list(self, scope, first, last, now):
        from .beacon_catalog import BEACON_NAME, discover_beacon
        discovery = discover_beacon(first.date(), cache=self.cache)
        if discovery.get('status') != 'completed' and not discovery.get('records'):
            # The source creates a day's folder with its first image; until the day settles this is no data yet.
            errors = discovery.get('errors') or []
            if errors and all('HTTP Error 404' in str(e.get('error')) for e in errors) \
                    and (now-last).total_seconds() < self.settle:
                return []
            raise ValueError(errors or discovery.get('status', 'beacon catalog unavailable'))
        catalog_errors = [e for e in discovery.get('errors') or [] if e.get('phase') == 'catalog']
        if catalog_errors:
            # The monthly catalog gives each linked file its wavelength. Without it none would be listed and the day
            # would settle with no candidates, so it stays unsettled and is a listing error.
            raise ValueError(catalog_errors)
        out = []
        for row in discovery.get('records', []):
            # Only the beacon's catalogued wavelengths are collected.
            if row.get('wavelength') not in (195, 304):
                continue
            match = BEACON_NAME.fullmatch(row['filename'])
            epoch = datetime.strptime(match[1]+match[2], '%Y%m%d%H%M%S').replace(tzinfo=UTC)
            if not self.start <= epoch <= now:
                continue
            out.append(('EUVI'+str(row['wavelength']), row['filename'], epoch.timestamp(),
                        dict(url=row['url'], day=scope, catalog_url=discovery.get('catalog_url'), record=row), False))
        return out

    def done(self, key, item, payload):
        held = getattr(self, 'catalogued', None)
        return item in held if held is not None else payload['url'] in self.retained

    def download(self, key, item, payload):
        from .files import sha256_file
        from .fits_time import image_metadata as _image_metadata
        folder = self.directory/'euvi-downloads'/payload['day']/Path(item).stem
        folder.mkdir(parents=True, exist_ok=True)
        path, partial = folder/item, folder/(item+'.part')
        try:
            with urlopen(payload['url'], timeout=120) as response, partial.open('wb') as output:
                shutil.copyfileobj(response, output, length=1024*1024)
                output.flush(); os.fsync(output.fileno())
            epoch, header = _image_metadata(partial)
            if not self.start <= epoch <= datetime.now(UTC):
                raise ValueError('Observed EUVI time is outside collection range')
            instrument, detector = str(header.get('INSTRUME', '')).upper(), str(header.get('DETECTOR', '')).upper()
            if 'EUVI' not in instrument and not (instrument == 'SECCHI' and detector == 'EUVI'):
                raise ValueError('Beacon archive requires a verified SECCHI/EUVI FITS image')
            wave = round(float(header['WAVELNTH']))
            if 'EUVI'+str(wave) != key:
                raise ValueError(f'Catalogued wavelength {key} does not match FITS WAVELNTH {wave}')
            digest = sha256_file(partial)
            partial.replace(path)
            self.archive.import_file(path, source='EUVI', channel=str(wave), observed_at=epoch, url=payload['url'],
                                     sha256=digest, stream='beacon',
                                     metadata={'collected_at': datetime.now(UTC).isoformat(),
                                               'catalog_url': payload['catalog_url'], 'catalog_record': payload['record']})
            self.retained.add(payload['url'])
        finally:
            partial.unlink(missing_ok=True)
            path.unlink(missing_ok=True)


class EUI(Product):
    """Solar Orbiter EUI-FSI 174/304 from SIDC rolling feeds plus every earlier discovery."""
    keys = ('EUI174', 'EUI304')
    source = 'eui'
    settle = float('inf')  # rolling feeds never settle

    def __init__(self, root=ROOT, start=START):
        from .archive import path as archive_path
        from .observation_store import ObservationStore
        self.root, self.start = Path(root), start
        self.store = ObservationStore(self.root)
        self.downloads = archive_path(self.root, 'operations/acquisition/eui')/'downloads'
        self.retained = set()

    def scopes(self, start, now):
        return [(feed, start, now) for feed in ('lastDayFSI', 'lastWeekFSI', 'discovered')]

    def refresh(self):
        self.catalogued = catalogued('EUI')
        # done() holds by the catalogue when it was read; the observation store is only the fallback (as EUVI, PHI).
        if self.catalogued is not None or not retained_due(self):
            return
        records = self.store.query(self.start, datetime.now(UTC), source='EUI', stream='nrt')
        self.retained = {u.rsplit('/', 1)[-1] for r in records if Path(r['file']).is_file() for u in r.get('urls', [])}
        self.retained_at = time.monotonic()

    def list(self, scope, first, last, now):
        from .network_retry import retry_network
        from .sidc_feed import BASE, Listing, nominal, request
        found, modified = {}, {}
        db = self.store._connect()
        db.execute('CREATE TABLE IF NOT EXISTS eui_files(name TEXT PRIMARY KEY,payload TEXT NOT NULL)')
        saved_of = {}
        if scope == 'discovered':
            for name, payload in db.execute('SELECT name,payload FROM eui_files'):
                saved_of[name] = json.loads(payload)
                found[name] = saved_of[name].get('urls', [])
        else:
            url = BASE+scope+'/'
            def read():
                with request(url) as response:
                    return response.read().decode('utf-8')
            html = retry_network(read)
            parser = Listing(); parser.feed(html)
            if not parser.names:
                raise ValueError('empty FITS listing; check source contract')
            modified = listed_modified(html)
            held = getattr(self, 'catalogued', None) or set()
            paths = None  # current file of each held name, read only if a baseline is missing
            for name in parser.names:
                found[name] = [url+name]
                # Keep the discovery table that outlives the rolling feeds.
                row = db.execute('SELECT payload FROM eui_files WHERE name=?', (name,)).fetchone()
                saved = json.loads(row[0]) if row else {}
                saved['urls'] = list(dict.fromkeys([url+name]+saved.get('urls', [])))
                # Discovery history: when each name was first and last seen in a rolling feed.
                stamp = datetime.now(UTC).timestamp()
                saved.setdefault('first_listed', stamp)
                saved['last_listed'] = stamp
                if name in modified:
                    saved['modified'] = max(saved.get('modified', ''), modified[name])
                    # A file held before re-issues were tracked: its own header DATE tells whether the listed time is
                    # the delivery we hold or a later re-issue (more than REISSUE_MINUTES after it).
                    if name in held and 'delivered_modified' not in saved:
                        if paths is None:
                            from .raw_catalog import find
                            paths = {r['name']: r['path'] for r in find(instrument='EUI', stream='nrt')}
                        saved['delivered_modified'] = held_delivery(paths.get(name), modified[name])
                saved_of[name] = saved
                db.execute('INSERT OR REPLACE INTO eui_files VALUES (?,?)', (name, json.dumps(saved)))
            db.commit()
        out = []
        for name, urls in found.items():
            if '-image-short' in name:
                continue  # EUI image-short is never used and never kept (user decision 2026-11-23)
            epoch = nominal(name)
            if not urls or not self.start <= epoch <= now:
                continue
            saved = saved_of.get(name, {})
            out.append(('EUI174' if 'fsi174' in name else 'EUI304', name, epoch.timestamp(),
                        dict(urls=urls, modified=saved.get('modified'), delivered_modified=saved.get('delivered_modified'),
                             first_listed=saved.get('first_listed'), last_listed=saved.get('last_listed'),
                             in_feed=scope != 'discovered'), False))
        return out

    def done(self, key, item, payload):
        held = getattr(self, 'catalogued', None)
        if not (item in held if held is not None else item in self.retained):
            return False
        # The SIDC re-issues a name (e.g. flown instead of predicted attitude): a listing time later than the delivery we
        # hold means another delivery to fetch; heliodata.raw_store keeps both (plan stage 3).
        listed, delivered = payload.get('modified'), payload.get('delivered_modified')
        return not (listed and delivered and listed > delivered)

    def download(self, key, item, payload):
        from .fits_time import image_metadata as _image_metadata
        from .network_retry import retry_network
        from .sidc_feed import request, validate
        self.downloads.mkdir(parents=True, exist_ok=True)
        part, failures = self.downloads/item, []
        for url in payload['urls']:
            try:
                def get():
                    with request(url) as response, part.open('wb') as out:  # noqa: B023 (get runs within this iteration)
                        expected = response.headers.get('Content-Length')
                        for chunk in iter(lambda: response.read(1024*1024), b''):
                            out.write(chunk)
                        out.flush(); os.fsync(out.fileno())
                    if expected is not None and part.stat().st_size != int(expected):
                        raise ValueError('download size mismatch')
                    validate(part)
                retry_network(get)
                actual, header = _image_metadata(part)
                if actual < self.start or actual > datetime.now(UTC):
                    raise ValueError('FSI actual time outside collection period')
                self.store.import_file(part, source='EUI', channel=str(round(float(header['WAVELNTH']))), observed_at=actual,
                                       url=url, stream='eui-lastday' if '/lastDayFSI/' in url else 'eui-lastweek', filename=item,
                                       metadata={'provider': 'SIDC rolling FSI', 'collected_at': datetime.now(UTC).isoformat()})
                self.retained.add(item)
                if payload.get('modified'):
                    # Remember which listed delivery we hold, so a later re-issue of the name is noticed.
                    db = self.store._connect()
                    row = db.execute('SELECT payload FROM eui_files WHERE name=?', (item,)).fetchone()
                    saved = json.loads(row[0]) if row else {}
                    saved['delivered_modified'] = payload['modified']
                    db.execute('INSERT OR REPLACE INTO eui_files VALUES (?,?)', (item, json.dumps(saved)))
                    db.commit()
                return
            except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
                failures.append(exc)
            finally:
                part.unlink(missing_ok=True)
        # Withdrawn only when every URL answered 404; any other failure is retried.
        raise next((e for e in failures if http_status(e) != 404), failures[-1])

    def unavailable(self, error):
        # A rolling feed that no longer serves a file cannot be fetched later.
        return http_status(error) == 404


class PHI(Product):
    """Solar Orbiter PHI-FDT LL02 BLOS from the MPS PHI_LL listing and SOAR LL02."""
    keys = ('PHI',)
    source = 'phi'
    settle = 3*86400

    def __init__(self, root=ROOT, start=START):
        from .archive import path as archive_path
        from .nrt_archive import RawNRTArchive
        self.root, self.start = Path(root), start
        self.archive = RawNRTArchive(self.root, min_time=start)
        self.directory = archive_path(self.root, 'operations/acquisition/solar-raw/phi')
        self.retained = set()
        self.deferred = set()  # MPS date directories requested and failed last pass, read last
        self.unsent = {}  # MPS date directories refused without a request -> pass since which they wait, read first
        self.passes = 0

    def scopes(self, start, now):
        # One MPS and one SOAR scope per UTC day: a day settles (settle) and is not read again. A single MPS scope over
        # the whole period reread every date directory since START each cycle (~600 requests an hour, 2026-12-12).
        return [(provider+scope, first, last) for scope, first, last in days(start, now) for provider in ('mps-', 'soar-')]

    def refresh(self):
        self.index = None  # the MPS archive index, read once per listing pass
        self.soar_failure = None  # a SOAR query that failed this pass: the other SOAR days wait for the next pass
        self.catalogued = catalogued('PHI')
        if self.catalogued is not None or not retained_due(self):
            return
        records = self.archive.query(self.start, datetime.now(UTC), source='PHI')
        self.retained = {name for r in records for name in
                         {Path(u).name for u in r.get('urls', [])} | {r.get('original_filename'), Path(r['file']).name} if name}
        self.retained_at = time.monotonic()

    def list(self, scope, first, last, now):
        from .network_retry import retry_network
        failed = []
        if scope.startswith('mps'):
            from .phi_ll import discover_phi_ll, read_index
            waiting = sorted(self.unsent, key=lambda url: (self.unsent[url], url))
            if scope == 'mps':  # the whole period at once
                discovery = retry_network(lambda: discover_phi_ll(self.start, now, defer=self.deferred, first=waiting))
            else:
                if getattr(self, 'index', None) is None:
                    try:
                        self.index = read_index()
                    except Exception as exc:  # noqa: BLE001 (one failed index read fails every day of this pass)
                        self.index = exc
                if isinstance(self.index, Exception):
                    raise self.index
                end = min(now, last-timedelta(microseconds=1))  # discover_phi_ll bounds are inclusive
                discovery = discover_phi_ll(max(first, self.start), end, defer=self.deferred, first=waiting, index=self.index)
            # Date directories that failed: keep what was found and report the rest (PartialListing). Next pass reads
            # the ones refused without a request first, longest waiting first (a queue), and the ones requested and
            # failed last. A cut ends its attempt, and the index is read in at most 4 attempts (retry_network), so an
            # index that succeeded used at most 3 of the scope's 4 cuts: the head of the queue is then requested, so
            # every such pass requests at least one directory and a directory k-th in the queue is requested within k
            # passes, however many keep stalling. A pass whose index failed read no directory and keeps both sets.
            failed = [e for e in discovery.get('errors') or [] if e.get('phase') == 'listing']
            if not any(e.get('phase') == 'index' for e in discovery.get('errors') or []):
                self.passes += 1
                self.unsent = {e['url']: self.unsent.get(e['url'], self.passes) for e in failed if e.get('unsent')}
                self.deferred = {e['url'] for e in failed if not e.get('unsent')}
            if discovery.get('status') == 'query_failed' and not discovery.get('records'):
                raise ValueError(discovery.get('errors'))
            rows = [(r['filename'], datetime.fromisoformat(r['nominal_time']), r['url'], 'MPS PHI_LL') for r in discovery['records']]
        else:
            from urllib.parse import urlencode

            from .remote_products import SOAR_DATA, SOAR_TAP, _read_json
            query = ("SELECT data_item_id,begin_time,filename FROM v_ll_data_item WHERE instrument='PHI' AND level='LL02' "
                     "AND data_item_id LIKE 'solo_LL02_phi-fdt-blos%' "
                     f"AND begin_time>='{first:%Y-%m-%dT%H:%M:%S}' AND begin_time<'{last:%Y-%m-%dT%H:%M:%S}'")
            if getattr(self, 'soar_failure', None) is not None:
                # SOAR down (e.g. its downtime page, 2026-12-11): one query per pass, not one per open day.
                raise self.soar_failure
            try:
                payload = retry_network(lambda: _read_json(SOAR_TAP+'?'+urlencode({'REQUEST': 'doQuery', 'LANG': 'ADQL', 'FORMAT': 'json', 'QUERY': query})), attempts=3)
            except Exception as exc:
                from .approvals import NotApproved
                from .network_retry import transient
                if isinstance(exc, NotApproved) or transient(exc):  # SOAR unreachable, not this day's query
                    self.soar_failure = exc
                raise
            if not isinstance(payload.get('metadata'), list) or not isinstance(payload.get('data'), list):
                raise ValueError('SOAR invalid query table')
            names = [c['name'] for c in payload['metadata']]
            rows = []
            for values in payload['data']:
                row = dict(zip(names, values)); name = Path(row['filename']).name
                if name.startswith('solo_LL02_phi-fdt-blos_') and name.endswith('.fits'):
                    url = SOAR_DATA+'?'+urlencode({'product_type': 'LOW_LATENCY', 'RETRIEVAL_TYPE': 'PRODUCT', 'data_item_id': row['data_item_id']})
                    rows.append((name, datetime.fromisoformat(str(row['begin_time'])[:19]).replace(tzinfo=UTC), url, 'SOAR'))
        found = [('PHI', name, nominal.timestamp(), dict(url=url, provider=provider), False)
                 for name, nominal, url, provider in rows if self.start <= nominal <= now]
        if failed:
            from .nrt_queue import PartialListing
            raise PartialListing(found, [f"{e.get('phase')} {e.get('url')}: {e.get('error')}" for e in failed])
        return found

    def done(self, key, item, payload):
        held = getattr(self, 'catalogued', None)
        return item in held if held is not None else item in self.retained

    def download(self, key, item, payload):
        from .fits_time import image_metadata as _image_metadata
        from .network_retry import retry_network
        from .remote_products import _fetch_soar_fits
        path = self.directory/'phi-downloads'/hashlib.sha256(item.encode()).hexdigest()[:16]/item
        try:
            retry_network(lambda: _fetch_soar_fits(payload['url'], path))
            epoch, header = _image_metadata(path)
            if not self.start <= epoch <= datetime.now(UTC):
                raise ValueError('Observed PHI time is outside collection range')
            if 'PHI' not in str(header.get('INSTRUME', '')).upper() or str(header.get('DETECTOR', '')).upper() != 'FDT':
                raise ValueError('PHI collection requires a verified PHI-FDT FITS image')
            if str(header.get('LEVEL', 'LL02')).upper() != 'LL02':
                raise ValueError('PHI requires an actual LL02 product')
            self.archive.import_file(path, source='PHI', channel='los', observed_at=epoch, url=payload['url'],
                                     stream='low-latency', filename=item,
                                     metadata={'provider': payload['provider'], 'collected_at': datetime.now(UTC).isoformat()})
            self.retained.add(item)
        finally:
            path.unlink(missing_ok=True)


PRODUCTS = {'phi': (PHI, 'manifests/operations/acquisition/solar-raw/phi/status.json'),
            'eui': (EUI, 'manifests/operations/acquisition/eui/status.json'),
            'euvi': (EUVI, 'manifests/operations/acquisition/euvi/stereo-a/status.json'),
            'hmi': (HMI, 'sdo/metadata/status.json'),
            'aia': (AIA, 'sdo/aia/hmi-matched/status.json'),
            'hmimap': (HMIMap, 'manifests/operations/acquisition/maps/hmi/status.json'),
            'gong': (GONG, 'manifests/operations/acquisition/maps/gong/status.json'),
            'adapt': (ADAPT, 'manifests/operations/acquisition/maps/adapt/status.json')}


def main():
    from .request_guard import mark_nrt
    mark_nrt()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('product', choices=PRODUCTS)
    parser.add_argument('--root', type=Path, default=ROOT)
    parser.add_argument('--start', default=START.isoformat())
    parser.add_argument('--interval', type=int, default=300)
    parser.add_argument('--watch', action='store_true')
    parser.add_argument('--provider', choices=('jsoc', 'auto', 'medoc'), default='jsoc',
                        help='HMI LOS download source: JSOC only, JSOC then MEDOC, or MEDOC only')
    args = parser.parse_args()
    start = datetime.fromisoformat(args.start.replace('Z', '+00:00')).astimezone(UTC)
    if args.interval < 60:
        parser.error('Interval must be at least 60 seconds')
    kind, status = PRODUCTS[args.product]
    product = (AIA(args.root/'sdo/aia/hmi-matched') if kind is AIA else kind(args.root/'sdo', provider=args.provider) if kind in (HMI, HMIMap)
               else kind(args.root, start))
    lock = args.root/'manifests/operations/nrt-queue'/(args.product+'.lock')
    lock.parent.mkdir(parents=True, exist_ok=True)
    with lock.open('a+b') as handle:
        handle.write(b'0'); handle.flush(); handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)  # one owner per product
        Runner(product, start, interval=args.interval, status=args.root/status, state_root=args.root).run(watch=args.watch)


if __name__ == '__main__':
    main()
