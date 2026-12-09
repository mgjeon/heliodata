"""Retention policy for official AIA NRT: 171/193/304 at every 12-minute UTC slot.

Uses the canonical AIA listing parser; never prunes another collector's archive.
"""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time
import re

import requests
from astropy.io import fits
from .aia_nrt import NAME
from .fits_time import image_metadata as _image_metadata
from .network_retry import retry_network

CHANNELS = ('171', '193', '304')
SLOT_SECONDS = 720  # HMI 720 s cadence grid


def utc(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00')).astimezone(timezone.utc)


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value, indent=2), encoding='utf-8')
    os.replace(temporary, path)


def nearest(records, target, channel, tolerance):
    candidates = [r for r in records if r['channel'] == channel]
    if not candidates:
        return None
    row = min(candidates, key=lambda r: (abs(minute_delta(r['nominal'],target)), r['nominal']))
    return row if abs(minute_delta(row['nominal'],target))*60 <= tolerance else None


def minute_delta(observation, target):
    return int((observation.replace(second=0,microsecond=0)-
                target.replace(second=0,microsecond=0)).total_seconds()/60)


def validate(path, channel):
    # Validate physical stored HDUs as well as fully decoded image payloads.
    with fits.open(path, memmap=False, disable_image_compression=True) as hdus:
        hdus.verify('exception')
        for hdu in hdus:
            if hdu.data is not None:
                _ = hdu.data
    actual, header = _image_metadata(path)
    if int(header['WAVELNTH']) != int(channel):
        raise ValueError('AIA wavelength identity mismatch')
    with fits.open(path, memmap=False) as hdus:
        shapes = [list(hdu.data.shape) for hdu in hdus if hdu.data is not None]
    with path.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    return dict(observed_utc=actual.isoformat(), sha256=digest, bytes=path.stat().st_size,
                quality=str(header.get('QUALITY', 'MISSING')), shapes=shapes)


def fetch(row, directory, target=None):
    """Keep one AIA original with its receipt in `directory`; with `target` (the NRT cutover's raw-archive path) the original goes
    there and only the receipt and transfer state stay in `directory`."""
    directory.mkdir(parents=True, exist_ok=True)
    legacy = directory / row['filename']
    receipt = legacy.with_suffix('.fits.json')
    dest = Path(target) if target is not None else legacy
    if dest.exists() and receipt.exists():
        old = json.loads(receipt.read_text())
        # File stat cache is only a cycle shortcut; changed bytes are revalidated.
        if dest.stat().st_size == old['bytes'] and dest.stat().st_mtime_ns == old.get('mtime_ns'):
            return old, False
        checked = validate(dest, row['channel'])
        if checked['sha256'] != old['sha256']:
            raise ValueError(f'Saved AIA SHA mismatch; preserved: {dest}')
        return old, False
    partial = legacy.with_suffix('.fits.part')
    resume_marker=legacy.with_suffix('.resume.json')
    def transfer():
        # One GET per file: JSOC logs every request, and splitting a file into ranges reads as
        # the same file downloaded many times. A range is asked for only to resume a broken body.
        previous=json.loads(resume_marker.read_text()) if resume_marker.exists() else {}
        offset=partial.stat().st_size if partial.exists() else 0
        validator=previous.get('validator') if previous.get('url')==row['url'] else None
        if offset and validator and previous.get('total')==offset:return
        resumable=bool(offset and validator and previous.get('total'))
        headers={'Range':f'bytes={offset}-','If-Range':validator} if resumable else {}
        with requests.get(row['url'], headers=headers, stream=True, timeout=(15, 60)) as response:
            response.raise_for_status()
            if response.status_code==206:
                match=re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)',response.headers.get('Content-Range',''))
                if not resumable or not match or int(match[1])!=offset:
                    raise ValueError('Invalid AIA resumed Content-Range')
                total=int(match[3])
                if previous.get('total')!=total or int(match[2])!=total-1:raise ValueError('AIA resumed source length changed')
                mode='ab'
            elif response.status_code==200:
                if offset:
                    # A changed validator or ignored Range must never mix bytes.
                    partial.replace(partial.with_name(partial.name+f'.interrupted-{time.time_ns()}'))
                total=int(response.headers['Content-Length']) if response.headers.get('Content-Length') else None
                mode='wb'
            else:raise ValueError('Unexpected AIA transfer response')
            etag=response.headers.get('ETag')
            token=etag if etag and not etag.startswith('W/') else response.headers.get('Last-Modified')
            save(resume_marker,dict(url=row['url'],validator=token,total=total))
            with partial.open(mode) as stream:
                # Yield each transport chunk immediately, so a reset connection keeps its progress.
                for block in response.iter_content(8192):
                    stream.write(block)
            if total is not None and partial.stat().st_size!=total:
                raise OSError('Incomplete AIA transfer')
    retry_network(transfer)
    checked = validate(partial, row['channel'])
    dest.parent.mkdir(parents=True, exist_ok=True)
    if target is None:
        os.replace(partial, dest)
    else:
        # Into the raw archive by the one placement rule (heliodata.raw_store): a re-issue never overwrites another delivery.
        from .raw_store import put
        dest = Path(put(partial, dest, source=row['url'])['path'])
    value = dict(**checked, url=row['url'], filename=row['filename'], channel=row['channel'],
                 nominal_utc=row['nominal'].isoformat(), collected_utc=datetime.now(timezone.utc).isoformat(),
                 file=str(dest), mtime_ns=dest.stat().st_mtime_ns)
    save(receipt, value)
    return value, True


def slots(start, end, interval=SLOT_SECONDS):
    """Fixed UTC slots on the HMI 720 s grid, independent of HMI arrivals."""
    first = start.timestamp()
    first = -(-first // interval) * interval
    return [datetime.fromtimestamp(t, timezone.utc) for t in range(int(first), int(end.timestamp())+1, interval)]


_RETAINED: dict[Path, set[str]] = {}


def retained_minutes(root):
    """UTC nominal minutes already preserved per channel, from filenames.

    A receipt found held once is remembered for the life of the process (an original is never removed while its collector runs),
    so each cycle checks only receipts not yet confirmed instead of stat-ing every original again: some 25,000 per cycle stalled
    the AIA collector for hours while another job read D: (2026-12-09)."""
    from .nrt_cutover import aia, held
    found = {c: set() for c in CHANNELS}
    confirmed = _RETAINED.setdefault(Path(root), set())
    # An original may also be where rawarchive moved it or at its raw-archive path.
    for channel in CHANNELS:
        for receipt in (root/'matched'/channel).glob('*.fits.json'):
            match = NAME.fullmatch(receipt.name[:-5])
            if match and (receipt.name in confirmed or receipt.with_suffix('').exists()
                          or held(receipt.with_suffix(''), canonical=aia(receipt.name[:-5]))):
                confirmed.add(receipt.name)
                nominal = datetime.strptime(match[1]+match[2], '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
                found[channel].add(int(nominal.timestamp()//60))
    return found


