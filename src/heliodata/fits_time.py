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


def native_time(path,source):
    """(actual observation time, header) of a native 2-D FITS image; HMI uses T_OBS, the rest the representative time."""
    from .jsoc import _parse_jsoc_tai_utc
    with fits.open(path,memmap=False) as hdus:
        hdus.verify('exception')
        header=next(h.header.copy() for h in hdus if h.header.get('NAXIS',0)==2)
    observed=_parse_jsoc_tai_utc(str(header.get('T_OBS',''))) if source=='hmi' else representative_time(header).to_datetime(timezone=timezone.utc)
    if observed is None:raise ValueError('Missing actual FITS observation time')
    return observed,header
