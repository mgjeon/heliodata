"""Observation times read from collected FITS headers."""
from datetime import timezone

from astropy.io import fits


def representative_time(metadata):
    from astropy.time import Time
    for key in ("DATE-AVG", "DATE-OBS", "DATE-BEG"):
        if metadata.get(key): return Time(metadata[key])
    raise ValueError("source FITS has no representative observation time")


def image_metadata(path):
    """(observation time, header copy) of the first image HDU of a whole FITS file."""
    if not path.stat().st_size or path.stat().st_size % 2880:
        raise ValueError('FITS is empty or has a truncated block')
    with fits.open(path, memmap=False) as hdus:
        hdus.verify('exception')
        hdu = next(h for h in hdus if h.header.get('NAXIS', 0) >= 2 and h.data is not None)
        epoch = representative_time(hdu.header).to_datetime(timezone=timezone.utc)
        return epoch, hdu.header.copy()


TAI_KEYS = ("T_OBS", "T_REC")  # JSOC records (HMI, MDI, phasemaps): T_OBS, else the slotted T_REC, both TAI
CALENDAR_KEYS = ("DATE-AVG", "DATE-OBS", "DATE_OBS", "DATE-BEG", "T_OBS")


def native_time(path, source):
    """(actual observation time, header) of a FITS observation, from its image HDU (2-D or a cube) or else the primary.
    `source` 'hmi' (any JSOC TAI record) reads T_OBS then T_REC; other sources the representative calendar keys. Non-standard
    cards (OSCNMEAN = nan in 2011 AIA files) do not stop the read."""
    from astropy.time import Time

    from .jsoc import _parse_jsoc_tai_utc

    with fits.open(path, memmap=False, lazy_load_hdus=True) as hdus:
        hdus.readall()
        images = [h for h in hdus if h.header.get('NAXIS', 0) >= 2 or h.header.get('ZNAXIS', 0) >= 2]
        header = hdus[0].header.copy()  # the primary's keys under the image's (UCoMP keeps DATE-OBS in the primary only)
        if images and images[0] is not hdus[0]:
            header.update(images[0].header)
    observed = None
    if source == 'hmi':
        for key in TAI_KEYS:
            observed = _parse_jsoc_tai_utc(str(header.get(key, '')))
            if observed is not None:
                break
    else:
        for key in CALENDAR_KEYS:
            value = str(header.get(key) or '').strip()
            if key == 'DATE-OBS' and '/' in value and 'T' not in value:  # LASCO: DATE-OBS 2024/05/10 with TIME-OBS
                value = value.replace('/', '-') + ('T' + str(header['TIME-OBS']).strip() if header.get('TIME-OBS') else '')
            if value and value.upper() not in {'MISSING', 'NAN'}:
                try:
                    observed = Time(value.replace('Z', '')).to_datetime(timezone=timezone.utc)
                    break
                except ValueError:
                    continue
    if observed is None:
        raise ValueError('Missing actual FITS observation time')
    return observed, header
