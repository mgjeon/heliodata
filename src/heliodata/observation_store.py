"""Canonical original and prepared observations shared by display and AISFM.

Original identity is the complete SHA-256, not a stream or requested slot.
Acquisition receipts preserve all source/stream claims separately. This module
does not infer stream admission from a shared path and never changes FITS bytes.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from .archive import enabled as archive_enabled
from .archive import metadata as archive_metadata
from .archive import metadata_for_file
from .archive import path as archive_path
from .files import sha256_file
from .storage import (
    Layout,
    contained,
    observation_mode,
    resolve_metadata,
    unified_layout,
)

UTC = timezone.utc
SOURCES = {
    'HMI': ('sdo', 'hmi'), 'AIA': ('sdo', 'aia'),
    'EUVI': ('stereo-a', 'euvi'), 'EUI': ('solar-orbiter', 'eui-fsi'),
    'PHI': ('solar-orbiter', 'phi-fdt'),
}
STREAM_TAGS = {
    'nrt': {'nrt', 'jsoc-nrt', 'aia-synoptic-nrt', 'beacon', 'euvi-beacon',
            'eui-lastday', 'eui-lastweek', 'low-latency'},
    'science': {'science', 'eui-science', 'euvi-science'},
}


def canonical_root(root):
    """Identify the selected new layout while leaving legacy archives readable."""
    root = Path(root).resolve()
    if unified_layout(root) or root.name.lower() == 'phomap_products' or (root / 'observations').is_dir():
        return True
    catalog = archive_path(root, 'catalog.sqlite3')
    if catalog.is_file():
        with closing(sqlite3.connect(catalog.as_uri() + '?mode=ro', uri=True)) as db:
            return db.execute("SELECT 1 FROM sqlite_master WHERE name='observation_records'").fetchone() is not None
    return False


def _utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _iso(value):
    return _utc(value).isoformat(timespec='microseconds')


def _json(value, root=None):
    if root is not None and archive_enabled(root):
        value = archive_metadata(value, root)
    return json.dumps(value, sort_keys=True, separators=(',', ':'), default=str)


def _token(value):
    value = str(value)
    if not value or value in {'.', '..'} or re.search(r'[/\\:\x00]', value):
        raise ValueError('Observation directory field must be a plain token')
    return value


def _atomic_json(path, payload):
    payload = metadata_for_file(payload, path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.part')
    try:
        temporary.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str), encoding='utf-8')
        for attempt in range(40):
            try:
                temporary.replace(path)
                break
            except PermissionError:
                # Windows readers can briefly deny replacement of a sidecar.
                # Keep the old complete JSON visible until atomic publication.
                if attempt == 39:
                    raise
                time.sleep(.05)
    finally:
        temporary.unlink(missing_ok=True)


def _publish_original(original, canonical, digest, *, adopt_immutable=False):
    """Atomically publish exact bytes; adoption requires a stopped immutable owner.

    Live downloads always get an independent copy. Only the coordinated stopped
    migration may opt into linking an original that its old producer will never
    modify again. Cross-volume/unsupported links fall back to the same verified
    independent publication as a normal import.
    """
    temporary=canonical.with_name(canonical.name+'.'+uuid.uuid4().hex+'.part')
    try:
        linked=False
        if adopt_immutable:
            try:
                os.link(original,temporary)
                linked=True
            except OSError:
                pass
        if not linked:
            with original.open('rb') as incoming,temporary.open('xb') as outgoing:
                shutil.copyfileobj(incoming,outgoing,length=1024*1024)
                outgoing.flush()
                os.fsync(outgoing.fileno())
        if sha256_file(temporary)!=digest:
            raise ValueError('Canonical observation publication SHA mismatch')
        temporary.replace(canonical)
        return 'immutable-hardlink' if linked else 'independent-copy'
    finally:
        temporary.unlink(missing_ok=True)


class ObservationStore:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.unified = unified_layout(self.root)
        self.directory = self.root if self.unified else self.root / 'observations'
        self.catalog = archive_path(self.root, 'catalog.sqlite3')

    def _owner(self, mode):
        from .data_roots import observation_root
        owner=observation_root(self.root,mode)
        return ObservationStore(owner) if owner!=self.root else None

    def _connect(self, *, readonly=False):
        if readonly:
            return sqlite3.connect(self.catalog.as_uri()+'?mode=ro',uri=True,timeout=120)
        self.root.mkdir(parents=True, exist_ok=True)
        self.catalog.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.catalog, timeout=120)
        for attempt in range(40):
            try:
                if db.execute('PRAGMA journal_mode').fetchone()[0].lower() != 'wal':
                    db.execute('PRAGMA journal_mode=WAL')
                break
            except sqlite3.OperationalError as exc:
                if 'locked' not in str(exc).lower() or attempt == 39:
                    db.close()
                    raise
                time.sleep(.05)
        db.execute('PRAGMA synchronous=FULL')
        db.executescript('''
            CREATE TABLE IF NOT EXISTS observation_records (
              id TEXT PRIMARY KEY, sha256 TEXT NOT NULL UNIQUE,
              source TEXT NOT NULL, channel TEXT NOT NULL,
              observed_at TEXT NOT NULL, file TEXT NOT NULL, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS observation_time ON observation_records(observed_at);
            CREATE INDEX IF NOT EXISTS observation_source_channel ON observation_records(source,channel);
            CREATE INDEX IF NOT EXISTS observation_source_channel_time ON observation_records(source,channel,observed_at);
            CREATE TABLE IF NOT EXISTS observation_receipts (
              id TEXT PRIMARY KEY, observation_id TEXT NOT NULL, source TEXT NOT NULL,
              stream TEXT NOT NULL, url TEXT, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS observation_receipt_owner ON observation_receipts(observation_id);
            CREATE INDEX IF NOT EXISTS observation_receipt_owner_stream ON observation_receipts(observation_id,stream);
            CREATE TABLE IF NOT EXISTS observation_products (
              id TEXT PRIMARY KEY, observation_id TEXT NOT NULL, recipe_hash TEXT NOT NULL,
              payload TEXT NOT NULL, UNIQUE(observation_id,recipe_hash));
        ''')
        return db

    def channel_path(self, source, channel, *, synoptic_cr=None, series=None, mode='science', stage='raw'):
        owner=self._owner('science' if channel=='synoptic' else mode)
        if owner:
            return owner.channel_path(source,channel,synoptic_cr=synoptic_cr,series=series,mode=mode,stage=stage)
        source, channel = str(source).upper(), _token(channel)
        if source not in SOURCES:
            raise ValueError('Unsupported observation instrument')
        if self.unified:
            if channel == 'synoptic':
                if source != 'HMI' or synoptic_cr is None:
                    raise ValueError('HMI synoptic observations require their Carrington rotation')
                return archive_path(self.root, 'map')
            return Layout(self.root).observation(mode, source, stage, channel)
        base = self.directory.joinpath(*SOURCES[source], channel)
        if channel == 'synoptic':
            if source != 'HMI' or synoptic_cr is None:
                raise ValueError('HMI synoptic observations require their Carrington rotation')
            series=series or 'hmi.Synoptic_Mr_720s'
            if str(series).lower()=='hmi.synoptic_mr_720s':series='hmi.Synoptic_Mr_720s'
            base = base / _token(series) / f'CR{int(synoptic_cr):04d}'
        return base

    def import_file(self, original, *, source, channel, observed_at, stream,
                    url=None, sha256=None, filename=None, metadata=None,
                    synoptic_cr=None, series=None, adopt_immutable=False):
        owner=self._owner('science' if channel=='synoptic' else observation_mode(stream))
        if owner:
            return owner.import_file(original,source=source,channel=channel,observed_at=observed_at,
                stream=stream,url=url,sha256=sha256,filename=filename,metadata=metadata,
                synoptic_cr=synoptic_cr,series=series,adopt_immutable=adopt_immutable)
        original = Path(original).resolve(strict=True)
        source, channel = str(source).upper(), str(channel)
        digest = sha256_file(original)
        if sha256 is not None and str(sha256).lower() != digest:
            raise ValueError('Observation original disagrees with its SHA receipt')
        epoch = _iso(observed_at)
        acquisition = dict(metadata or {})
        acquisition.update(source=source, channel=channel, stream=stream,
                           source_url=url, url=url, source_sha256=digest,
                           original_filename=filename or original.name)
        if synoptic_cr is not None:
            acquisition.update(synoptic_cr=int(synoptic_cr), series=series or 'hmi.Synoptic_Mr_720s')
        # A source claim has one receipt per exact content/source/stream/URL.
        # Reusing that claim in many model runs must not nest old catalog
        # payloads or create a new acquisition receipt for each requested slot.
        receipt_id = hashlib.sha256(_json({'sha256':digest,'source':source,'channel':channel,
            'stream':stream,'url':url,'synoptic_cr':synoptic_cr,'series':series,
            'segment':acquisition.get('segment')}).encode()).hexdigest()
        acquisition['source_file'] = str(original)
        now = _iso(datetime.now(UTC))
        acquisition.setdefault('collected_at', now)
        mode = observation_mode(stream)
        folder = self.channel_path(source, channel, synoptic_cr=synoptic_cr, series=series, mode=mode)
        day = Path() if channel == 'synoptic' else Path(_utc(epoch).strftime('%Y/%m/%d'))
        name = filename or original.name
        if Path(name).name != name or not name.lower().endswith(('.fits', '.fts')):
            raise ValueError('Canonical observation filename must be a plain FITS basename')
        if self.unified and channel == 'synoptic':
            if str(series or 'hmi.Synoptic_Mr_720s').lower() == 'hmi.synoptic_mr_720s':
                name = f'cr_{int(synoptic_cr):04d}.fits'
            else:
                folder = archive_path(self.root, 'reference') / 'hmi' / _token(series) / f'CR{int(synoptic_cr):04d}'
        # With the NRT cutover switch on (nrt_cutover), a new NRT original goes to its canonical raw-archive path; off, None.
        from .nrt_cutover import observation as cutover_path
        routed = cutover_path(source, channel, name) if mode == 'nrt' and channel != 'synoptic' else None
        delivery = None
        with closing(self._connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            old = db.execute('SELECT payload FROM observation_records WHERE sha256=?', (digest,)).fetchone()
            previous_streams=set(json.loads(old[0]).get('streams',[])) if old else set()
            if old:
                record = resolve_metadata(json.loads(old[0]), self.root)
                canonical = contained(self.root, record['file'])
                if not canonical.exists():
                    # A verified re-download can restore an original omitted
                    # by an external volume move. The incoming digest already
                    # selects this exact immutable catalog identity.
                    canonical.parent.mkdir(parents=True, exist_ok=True)
                    record['storage_mode'] = _publish_original(original, canonical, digest)
                    record['restored_missing_at'] = now
                if not canonical.is_file() or sha256_file(canonical) != digest:
                    raise ValueError('Existing canonical observation failed SHA verification')
                if adopt_immutable and not os.path.samefile(original,canonical):
                    # A resumed stopped migration can consolidate earlier copied
                    # originals too without changing any published file locator.
                    record['storage_mode']=_publish_original(original,canonical,digest,adopt_immutable=True)
            else:
                destination = routed.parent if routed else folder / day if self.unified else folder / 'fits' / day
                destination.mkdir(parents=True, exist_ok=True)
                canonical = destination / name
                collision = canonical.exists() and sha256_file(canonical) != digest
                if collision and routed:
                    # The provider re-issued this name (heliodata.raw_store): the later delivery by header DATE takes the
                    # canonical path, the other is kept under superseded/; a record that pointed to the moved file follows it.
                    from .raw_store import make_room
                    canonical, delivery = make_room(original, canonical, incoming_digest=digest)
                    if 'replaced' in delivery:
                        moved = db.execute('SELECT payload FROM observation_records WHERE sha256=?',
                                           (delivery['replaced_sha256'],)).fetchone()
                        if moved:
                            payload = json.loads(moved[0])
                            payload.update(file=delivery['replaced'], canonical_file=delivery['replaced'],
                                           archive_file=delivery['replaced'], superseded_at=now)
                            db.execute('UPDATE observation_records SET file=?, payload=? WHERE sha256=?',
                                       (delivery['replaced'], _json(payload, self.root), delivery['replaced_sha256']))
                elif collision:
                    canonical = destination / (Path(name).stem + '__' + digest[:16] + Path(name).suffix)
                if canonical.exists() and sha256_file(canonical) != digest:
                    raise FileExistsError('Hash-suffixed observation collision')
                if not canonical.exists():
                    publication_mode=_publish_original(original,canonical,digest,adopt_immutable=adopt_immutable)
                else:
                    publication_mode='existing-file'
                record = {'schema': 'phomap-observation-store-v1', 'id': digest,
                          'source': source, 'channel': channel, 'observed_at': epoch,
                          'actual_time_utc': epoch, 'sha256': digest, 'file': str(canonical),
                          'canonical_file': str(canonical), 'archive_file': str(canonical),
                          'filename': canonical.name, 'original_filename': name,
                          'archived_at': now, 'status': 'completed', 'name_collision': collision,
                          'storage_mode':publication_mode,
                          'stream': stream, 'streams': [], 'urls': [], 'acquisition_receipts': []}
                if synoptic_cr is not None:
                    record.update(synoptic_cr=int(synoptic_cr), series=series or 'hmi.Synoptic_Mr_720s')
                if delivery:
                    record['delivery'] = delivery['outcome']
            if self.unified and channel != 'synoptic':
                # One content identity can be admitted by both provider streams.
                # Each stream has its required archive location; queries select
                # that view without rewriting its independent provenance.
                destination = routed.parent if routed else folder / day
                destination.mkdir(parents=True, exist_ok=True)
                # A routed re-import of bytes already held keeps their one location instead of copying them again.
                selected = canonical if routed else destination / name
                if selected.exists() and sha256_file(selected) != digest:
                    selected = destination / (Path(name).stem + '__' + digest[:16] + Path(name).suffix)
                if selected != canonical and not selected.exists():
                    _publish_original(canonical, selected, digest, adopt_immutable=adopt_immutable)
                record.setdefault('locations', {})[mode] = str(selected)
            # Native metadata includes e.g. JSOC record/T_REC/quality and remains queryable.
            for key, value in (metadata or {}).items():
                if key not in record:
                    record[key] = value
            if stream not in record['streams']:
                record['streams'].append(stream)
            if url and url not in record['urls']:
                record['urls'].append(url)
            if url and not record.get('url'):
                record['url'] = url
            prior_receipt=db.execute('SELECT payload FROM observation_receipts WHERE id=?',(receipt_id,)).fetchone()
            if prior_receipt:
                receipt=json.loads(prior_receipt[0])
                for key,value in acquisition.items():
                    if key not in receipt:receipt[key]=value
                receipt['last_seen_at']=now
            else:receipt=acquisition
            db.execute('INSERT INTO observation_receipts VALUES (?,?,?,?,?,?) '
                       'ON CONFLICT(id) DO UPDATE SET payload=excluded.payload',
                       (receipt_id, digest, source, str(stream), url, _json(receipt, self.root)))
            record['acquisition_receipts'] = [json.loads(row[0]) for row in db.execute(
                'SELECT payload FROM observation_receipts WHERE observation_id=? ORDER BY rowid', (digest,))]
            record['acquisition'] = record['acquisition_receipts'][0]
            db.execute('INSERT INTO observation_records VALUES (?,?,?,?,?,?,?) '
                       'ON CONFLICT(id) DO UPDATE SET payload=excluded.payload',
                       (digest, digest, record['source'], record['channel'], record['observed_at'],
                        archive_metadata(str(canonical), self.root) if archive_enabled(self.root) else str(canonical),
                        _json(record, self.root)))
            # New data in an already requested slot promotes delayed channels
            # and revised NRT bytes without requiring another browser click.
            tags=STREAM_TAGS.get('science' if stream in STREAM_TAGS['science'] else 'nrt',{stream})
            if channel!='synoptic' and (not old or not previous_streams.intersection(tags)) and db.execute("SELECT 1 FROM sqlite_master WHERE name='slot_requests'").fetchone():
                from .timeutil import anchor
                db.execute("UPDATE slot_requests SET status='pending',updated=? WHERE epoch=? AND status NOT IN ('pending','running')",
                    (datetime.now(UTC).timestamp(),int(anchor(epoch).timestamp())))
            # A file sidecar supports existing provenance readers; metadata lives beside
            # derived products too. It contains references, never a second FITS.
            from .archive import enabled
            sidecar = (self.root/'manifests/observations'/ (digest+'.json') if enabled(self.root)
                       else canonical.with_name(canonical.name + '.json'))
            _atomic_json(sidecar, record)
            if self.unified and channel != 'synoptic' and not archive_enabled(self.root):
                _atomic_json(selected.with_name(selected.name + '.json'), record)
            elif not self.unified:
                metadata_path = self._base_for_record(record) / 'metadata' / day / (canonical.stem + '.json')
                _atomic_json(metadata_path, record)
        if routed:
            # The raw catalogue (heliodata.raw_catalog) learns the placement now; its 5-minute sync would catch up anyway.
            try:
                from .raw_catalog import register
                register([canonical] + ([Path(delivery['replaced'])] if delivery and 'replaced' in delivery else []),
                         sha256=digest, source=url)
            except Exception:  # noqa: BLE001, S110  a placement never fails on the catalogue
                pass
        return self._record_view(record, mode)

    def _record_view(self, record, mode=None):
        record = resolve_metadata(record, self.root)
        mode = mode or observation_mode(record.get('stream', 'science'))
        if self.unified and mode in record.get('locations', {}):
            selected = record['locations'][mode]
            record.update(file=selected, canonical_file=selected, archive_file=selected, storage_mode_view=mode)
        return record

    def _base_for_record(self, record):
        return self.channel_path(record['source'], record['channel'],
                                 synoptic_cr=record.get('synoptic_cr'), series=record.get('series'),
                                 mode=record.get('storage_mode_view') or observation_mode(record.get('stream', 'science')))

    def query(self, start, end, *, source=None, channel=None, stream=None):
        from .data_roots import configured, scope
        if configured(self.root):
            modes=([observation_mode(stream)] if stream else
                   [scope(self.root)] if scope(self.root) in {'science','nrt'} else ['science','nrt'])
            owners=[self._owner(mode) for mode in modes]
            if all(owner is not None for owner in owners):
                rows=[row for owner in owners for row in owner.query(start,end,source=source,channel=channel,stream=stream)]
                if not stream and len(owners)>1:
                    grouped={}
                    for row in rows:grouped.setdefault(row['id'],[]).append(row)
                    merged=[]
                    for group in grouped.values():
                        record=min(group,key=lambda r:(
                            observation_mode(r.get('canonical_admission_stream') or
                                (r.get('all_acquisition_receipts') or [{}])[0].get('stream') or
                                r.get('stream','science'))!=r.get('storage_mode_view'),
                            r.get('archived_at',''))).copy()
                        record['locations']={key:value for r in group for key,value in r.get('locations',{}).items()}
                        record['streams']=sorted({value for r in group for value in r.get('streams',[])})
                        receipts={json.dumps(value,sort_keys=True):value for r in group
                                  for value in r.get('all_acquisition_receipts',r.get('acquisition_receipts',[]))}
                        record['acquisition_receipts']=list(receipts.values())
                        merged.append(record)
                    rows=merged
                return sorted(rows,key=lambda row:row['observed_at'])
        if _utc(start) > _utc(end):
            raise ValueError('Observation range start exceeds end')
        if not self.catalog.is_file():
            return []
        with closing(self._connect(readonly=True)) as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='observation_records'").fetchone():return []
            clauses, values = ['observed_at>=?', 'observed_at<=?'], [_iso(start), _iso(end)]
            if source:
                clauses.append('source=?'); values.append(str(source).upper())
            if channel:
                clauses.append('channel=?'); values.append(str(channel))
            if stream:
                tags = sorted(STREAM_TAGS.get(str(stream), {str(stream)}))
                clauses.append('EXISTS (SELECT 1 FROM observation_receipts AS r WHERE r.observation_id=observation_records.id AND r.stream IN (' +
                               ','.join('?' for _ in tags) + '))')
                values.extend(tags)
            rows = db.execute('SELECT payload FROM observation_records WHERE ' + ' AND '.join(clauses) +
                              ' ORDER BY observed_at,source,channel', values).fetchall()
        records = [self._record_view(json.loads(row[0]), observation_mode(stream) if stream else None) for row in rows]
        if stream:
            tags = STREAM_TAGS.get(str(stream), {str(stream)})
            for record in records:
                receipts = record.get('acquisition_receipts', [])
                record['all_acquisition_receipts'] = receipts
                record['acquisition_receipts'] = [receipt for receipt in receipts if receipt['stream'] in tags]
                record['acquisition'] = record['acquisition_receipts'][0]
                record['stream'] = record['acquisition']['stream']
                record['all_urls'] = record.get('urls', [])
                record['urls'] = list(dict.fromkeys(receipt['source_url'] for receipt in record['acquisition_receipts']
                                                  if receipt.get('source_url')))
                record['url'] = next((receipt.get('source_url') for receipt in record['acquisition_receipts']
                                     if receipt.get('source_url')), None)
        return records

    def find_synoptic(self, cr, *, series='hmi.Synoptic_Mr_720s', segment='synopMr', stream='science'):
        owner=self._owner('science')
        if owner:return owner.find_synoptic(cr,series=series,segment=segment,stream=stream)
        """Find the most recently registered exact CR/series/segment receipt."""
        if not self.catalog.is_file():return None
        with closing(self._connect(readonly=True)) as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='observation_records'").fetchone():return None
            rows=db.execute("SELECT payload FROM observation_records WHERE source='HMI' AND channel='synoptic'").fetchall()
        candidates=[]
        for row in rows:
            record=self._record_view(json.loads(row[0]), 'science')
            receipts=[receipt for receipt in record.get('acquisition_receipts',[])
                if receipt.get('synoptic_cr')==int(cr)
                and str(receipt.get('series','')).lower()==str(series).lower()
                and receipt.get('segment',segment)==segment
                and receipt.get('stream') in STREAM_TAGS.get(str(stream),{str(stream)})]
            if receipts:
                record['admitted_acquisition_receipts']=receipts
                candidates.append(record)
        if not candidates:return None
        record=max(candidates,key=lambda row:row['archived_at'])
        if not Path(record['file']).is_file() or sha256_file(record['file'])!=record['sha256']:
            raise ValueError('Canonical synoptic original failed stored SHA')
        return record

    @staticmethod
    def recipe_hash(recipe):
        return hashlib.sha256(_json(recipe).encode()).hexdigest()

    def _product_key(self, record, recipe):
        digest = self.recipe_hash(recipe)
        if self.unified and record['channel'] != 'synoptic':
            mode = record.get('storage_mode_view') or observation_mode(record.get('stream', 'science'))
            return hashlib.sha256((digest + '|' + mode).encode()).hexdigest()
        return digest

    def product_paths(self, record, recipe):
        from .data_roots import configured, product_root
        if configured(self.root):
            mode=record.get('storage_mode_view') or observation_mode(record.get('stream','science'))
            base=product_root(self.root)/'manifests/products/observations'/mode/record['source'].lower()/str(record['channel'])
            base=base/_utc(record['observed_at']).strftime('%Y/%m/%d')
            stem=Path(record['file']).stem+'__'+self.recipe_hash(recipe)[:12]
            return {'fits':base/(stem+'.fits'),'png':base/(stem+'.png'),'manifest':base/(stem+'.json')}
        base = self._base_for_record(record)
        day = Path() if record['channel'] == 'synoptic' else Path(_utc(record['observed_at']).strftime('%Y/%m/%d'))
        stem = Path(record['file']).stem + '__' + self.recipe_hash(recipe)[:12]
        if self.unified:
            if record['channel'] == 'synoptic':
                destination = archive_path(self.root, 'map') / 'prep'
            else:
                mode = record.get('storage_mode_view') or observation_mode(record.get('stream', 'science'))
                destination = Layout(self.root).observation(mode, record['source'], 'prep', record['channel'], record['observed_at'])
            return {'fits': destination / (stem + '.fits'), 'png': destination / (stem + '.png'),
                    'manifest': (self.root/'manifests/observations/prep'/(stem+'.json')
                                 if archive_enabled(self.root)
                                 else destination / (stem + '.json'))}
        return {'fits': base / 'preprocessed' / day / (stem + '.fits'),
                'png': base / 'png' / day / (stem + '.png'),
                'manifest': base / 'metadata' / day / (stem + '.json')}

    def find_preprocessed(self, record, recipe):
        owner=self._owner(record.get('storage_mode_view') or observation_mode(record.get('stream','science')))
        if owner:return owner.find_preprocessed(record,recipe)
        from .data_roots import configured, product_root
        products=ObservationStore(product_root(self.root)) if configured(self.root) else self
        if not products.catalog.is_file():
            return None
        with closing(products._connect(readonly=True)) as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='observation_products'").fetchone():return None
            row = db.execute('SELECT payload FROM observation_products WHERE observation_id=? AND recipe_hash=?',
                             (record['id'], self._product_key(record, recipe))).fetchone()
        if not row:
            return None
        product = resolve_metadata(json.loads(row[0]), products.root)
        for value in product['outputs'].values():
            path = Path(value['file'])
            if not path.is_file() or sha256_file(path) != value['sha256']:
                raise ValueError('Shared prepared observation failed stored SHA')
        return product

    def register_preprocessed(self, record, recipe, *, fits_path, png_path=None,
                              manifest_path=None, metadata=None):
        owner=self._owner(record.get('storage_mode_view') or observation_mode(record.get('stream','science')))
        if owner:
            return owner.register_preprocessed(record,recipe,fits_path=fits_path,png_path=png_path,
                manifest_path=manifest_path,metadata=metadata)
        recipe_hash = self._product_key(record, recipe)
        outputs = {}
        for name, file in [('preprocessed.fits', fits_path), ('preprocessed.png', png_path)]:
            if file is not None:
                path = contained(self.root, file).resolve(strict=True)
                outputs[name] = {'file': str(path), 'sha256': sha256_file(path)}
        product = {'schema': 'phomap-shared-preprocessed-v1',
                   'id': hashlib.sha256((record['id'] + recipe_hash).encode()).hexdigest(),
                   'observation_id': record['id'], 'parent_sha256': record['sha256'],
                   'recipe_hash': recipe_hash, 'recipe': recipe, 'outputs': outputs,
                   'observed_at': record['observed_at'], 'status': 'completed', **(metadata or {})}
        if manifest_path:
            product['manifest'] = str(contained(self.root, manifest_path))
        from .data_roots import configured, product_root
        products=ObservationStore(product_root(self.root)) if configured(self.root) else self
        with closing(products._connect()) as db, db:
            db.execute('INSERT INTO observation_products VALUES (?,?,?,?) '
                       'ON CONFLICT(observation_id,recipe_hash) DO UPDATE SET payload=excluded.payload',
                       (product['id'], record['id'], recipe_hash, _json(product, products.root)))
        return product
