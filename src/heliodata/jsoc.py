from __future__ import annotations

import hashlib
import json
import math
import os
import re
import time
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from astropy.io import fits
from astropy.time import Time

from .path_safety import safe_mkdir, safe_output_path
from .vpn_route import vpn_fallback

JSOC_BASE_URL = "http://jsoc.stanford.edu"
JSOC_INFO_URL = "http://jsoc.stanford.edu/cgi-bin/ajax/jsoc_info"
HMI_SYNOPTIC_SERIES = "hmi.Synoptic_Mr_720s"
HMI_SYNOPTIC_PRODUCT_SPECS = {
    "hmi.synoptic_mr_720s": {
        "series": "hmi.Synoptic_Mr_720s",
        "segments": ("synopMr", "epts"),
        "map_segment": "synopMr",
        "path_token": "hmi-synop",
    },
    "hmi.synoptic_mr_polfil_720s": {
        "series": "hmi.synoptic_mr_polfil_720s",
        "segments": ("Mr_polfil",),
        "map_segment": "Mr_polfil",
        "path_token": "hmi-synop-polfil",
    },
    "hmi.synoptic_mr_720s_nrt": {
        "series": "hmi.synoptic_mr_720s_nrt",
        "segments": ("synopMr", "epts"),
        "map_segment": "synopMr",
        "path_token": "hmi-synop-nrt",
    },
}
HMI_DISK_SERIES = "hmi.M_720s"
# Stream -> LOS magnetogram series and the QUALITY bits that stream may carry.
HMI_LOS_STREAMS = {
    "sci": {"series": "hmi.M_720s", "allowed_quality_bits": 0},
    "nrt": {"series": "hmi.M_720s_nrt", "allowed_quality_bits": 0x400},
}
HMI_DISK_SEARCH_WINDOW_SECONDS = 60
MDI_SYNOPTIC_PRODUCT_SPECS = {
    "mdi.synoptic_Mr_96m": {
        "series": "mdi.synoptic_Mr_96m",
        "segments": ("data",),
        "map_segment": "data",
        "path_token": "mdi-synop-mr",
        "provider": "SOHO/MDI via JSOC",
        "note": "MDI synoptic chart of Mr field; Mr is converted from Mlos.",
    },
    "mdi.synoptic_Ml_96m": {
        "series": "mdi.synoptic_Ml_96m",
        "segments": ("data",),
        "map_segment": "data",
        "path_token": "mdi-synop-ml",
        "provider": "SOHO/MDI via JSOC",
        "note": "MDI synoptic chart of Mlos field.",
    },
    "mdi.synoptic_mr_polfil_96m": {
        "series": "mdi.synoptic_mr_polfil_96m",
        "segments": ("Br_polfil",),
        "map_segment": "Br_polfil",
        "path_token": "mdi-synop-polfil",
        "provider": "SOHO/MDI via JSOC",
        "note": "MDI synoptic chart of radial Br with polar field correction.",
    },
}
MDI_DISK_SERIES = "mdi.fd_M_96m_lev182"
MDI_DISK_SEARCH_WINDOW_SECONDS = 5760
MDI_SYNOPTIC_KEYS = ("CAR_ROT", "T_OBS", "T_START", "T_STOP", "*recnum*")
MDI_DISK_KEYS = (
    "T_REC",
    "T_OBS",
    "DATE-OBS",
    "QUALITY",
    "BUNIT",
    "CTYPE1",
    "CTYPE2",
    "CUNIT1",
    "CUNIT2",
    "CDELT1",
    "CDELT2",
    "CRPIX1",
    "CRPIX2",
    "CRVAL1",
    "CRVAL2",
    "CROTA2",
    "CRLN_OBS",
    "CRLT_OBS",
    "DSUN_OBS",
    "RSUN_OBS",
    "X0",
    "Y0",
    "EARTH_DT",
    "CAR_ROT",
    "RSUN_REF",
    "*recnum*",
)
MDI_SYNOPTIC_IMAGE_SHAPE = [1440, 3600]
MDI_DISK_IMAGE_SHAPE = [1024, 1024]
JSOC_CARRINGTON_EPOCH_UTC = datetime(1853, 11, 9, 22, 27, 24, tzinfo=UTC)
JSOC_CARRINGTON_DAYS_PER_DEGREE = 0.0757644
HMI_DISK_KEYS = ("**ALL**", "*recnum*")
HMI_SYNOPTIC_INPUT_PLAN_KEYS = (
    "T_REC",
    "T_OBS",
    "QUALITY",
    "CAMERA",
    "CRLN_OBS",
    "CRLT_OBS",
    "CAR_ROT",
    "*recnum*",
)
HMI_SYNOPTIC_INPUT_FETCH_KEYS = ("**ALL**", "*recnum*")
HMI_SYNOPTIC_KEYS = (
    "*recnum*",
    "CAR_ROT",
    "DATE",
    "QUALITY",
    "BUNIT",
    "CTYPE1",
    "CTYPE2",
    "CDELT1",
    "CDELT2",
    "CRPIX1",
    "CRPIX2",
    "CRVAL1",
    "CRVAL2",
    "CUNIT1",
    "CUNIT2",
    "DATAMIN",
    "DATAMAX",
    "DATAMEAN",
    "DATARMS",
    "DATAVALS",
    "MISSVALS",
)
HMI_SYNOPTIC_SEGMENTS = ("synopMr", "epts")
HMI_DISK_SEGMENTS = ("magnetogram",)
SUMS_PROBE_RECORD = "hmi.Synoptic_Mr_720s[2296]"
SUMS_PROBE_SEGMENT = "synopMr"
JSOC_TIME_PATTERN = re.compile(
    r"^(?P<base>\d{4}(?:-\d{2}-\d{2}T|\.\d{2}\.\d{2}_)\d{2}:\d{2}:\d{2})"
    r"(?:\.(?P<fraction>\d+))?(?P<suffix>Z|_TAI)?$"
)


def jsoc_info_url(params: dict[str, str]) -> str:
    return f"{JSOC_INFO_URL}?{urlencode(params)}"


def _jsoc_info(params: dict[str, str]) -> dict:
    url = jsoc_info_url(params)
    request = Request(url, headers={"User-Agent": "PHOMAP/0.4"})
    last_error = None
    timeout=float(os.environ.get('PHOMAP_JSOC_QUERY_TIMEOUT','60'))
    attempts=int(os.environ.get('PHOMAP_JSOC_QUERY_ATTEMPTS','3'))
    @vpn_fallback
    def read():
        with urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))

    for attempt in range(attempts):
        try:
            return read()
        except (URLError,TimeoutError,ConnectionResetError) as exc:
            last_error = exc
            if attempt == attempts-1:
                break
            time.sleep(2.0 * (attempt + 1))
    raise last_error


def _first_value(item: dict, key: str, default: str = "") -> str:
    values = item.get(key)
    if isinstance(values, list) and values:
        first = values[0]
        if isinstance(first, dict):
            return str(first.get("value", default))
        return str(first)
    if values is not None and not isinstance(values, list):
        return str(values)
    value = item.get(key.rstrip("s"))
    return str(value) if value is not None else default


def _keyword_map(source: dict) -> dict[str, str]:
    return {item["name"]: _first_value(item, "values") for item in source.get("keywords", [])}


def _segment_list(source: dict) -> list[dict[str, str]]:
    segments: list[dict[str, str]] = []
    for item in source.get("segments", []):
        segments.append(
            {
                "name": item.get("name", ""),
                "filename": item.get("filename", ""),
                "dims": _first_value(item, "dims"),
                "cparms": _first_value(item, "cparms"),
                "bzero": _first_value(item, "bzeros"),
                "bscale": _first_value(item, "bscales"),
                "storage_path": _first_value(item, "values"),
            }
        )
    return segments


def _record_rows_from_column_payload(source: dict) -> list[dict]:
    count = int(source.get("count", 0) or 0)
    if count <= 0:
        return []
    rows = [{"keywords": [], "segments": []} for _ in range(count)]
    for item in source.get("keywords", []):
        name = item.get("name", "")
        values = item.get("values", [])
        if not isinstance(values, list):
            values = [values]
        for index, value in enumerate(values[:count]):
            rows[index]["keywords"].append({"name": name, "values": [{"value": value}]})
    for item in source.get("segments", []):
        for index in range(count):
            segment = {"name": item.get("name", "")}
            for source_key, target_key in (
                ("filename", "filename"),
                ("values", "values"),
                ("dims", "dims"),
                ("cparms", "cparms"),
                ("bzeros", "bzeros"),
                ("bscales", "bscales"),
            ):
                values = item.get(source_key)
                if isinstance(values, list):
                    value = values[index] if index < len(values) else ""
                else:
                    value = values or ""
                segment[target_key] = [{"value": value}] if source_key == "values" else value
            rows[index]["segments"].append(segment)
    return rows


def _record_rows_from_payload(source: dict) -> list[dict]:
    """Accept both JSOC record-list and column-oriented ``rs_list`` payloads."""
    records = source.get("records")
    if isinstance(records, list):
        return records
    return _record_rows_from_column_payload(source)


def _parse_jsoc_tai_utc(value: str) -> datetime | None:
    text = value.strip()
    if not text or text.upper() in {"MISSING", "NAN", "NONE"}:
        return None
    for fmt in ("%Y.%m.%d_%H:%M:%S.%f_TAI", "%Y.%m.%d_%H:%M:%S_TAI"):
        try:
            parsed = Time.strptime(text, format_string=fmt, scale="tai")
            return parsed.utc.to_datetime(timezone=UTC)
        except ValueError:
            continue
    return None


def _utc_iso_to_jsoc_tai(value: str) -> str:
    dt = datetime.fromisoformat(value).astimezone(UTC)
    tai = Time(dt, scale="utc").tai.to_datetime()
    return tai.strftime("%Y.%m.%d_%H:%M:%S_TAI")


def _fits_printable_ascii(value: str) -> str:
    return "".join(character for character in value if 32 <= ord(character) <= 126)


def format_export_time(value: str) -> str:
    match = JSOC_TIME_PATTERN.match(value)
    if match is None:
        return value
    base = match.group("base")
    fraction = match.group("fraction") or "0"
    date_format = "%Y-%m-%dT%H:%M:%S" if "-" in base else "%Y.%m.%d_%H:%M:%S"
    milliseconds = int(
        (Decimal(f"0.{fraction}") * 1000).quantize(Decimal(1), rounding=ROUND_HALF_UP)
    )
    suffix = "_TAI" if match.group("suffix") == "_TAI" else ""
    if base.endswith(":60") and milliseconds < 1000:
        return f"{base}.{milliseconds:03d}{suffix}"
    if base.endswith(":60"):
        base = base[:-2] + "59"
    timestamp = datetime.strptime(base, date_format)
    timestamp += timedelta(milliseconds=milliseconds)
    return timestamp.strftime(date_format) + f".{timestamp.microsecond // 1000:03d}" + suffix


_SERIES_STRUCT: dict[str, dict] = {}


def series_struct(series: str) -> dict:
    """JSOC series_struct of ``series`` (keyword types, segment order), asked once per process."""
    name = series.lower()
    if name not in _SERIES_STRUCT:
        payload = _jsoc_info({"op": "series_struct", "ds": series})
        if int(payload.get("status", 0)):
            raise RuntimeError(f"JSOC series_struct failed for {series}: {payload.get('error', payload)}")
        _SERIES_STRUCT[name] = payload
    return _SERIES_STRUCT[name]


def typed_keywords(keywords: dict[str, str], series: str) -> dict:
    """Keyword strings of one ``M=1`` listing typed as ``drms.Client.query`` types them (drms 0.9.1, pandas 3.0.5).

    Integer keywords (short, int, longlong) written ``0x..`` are read as hex; every numeric keyword (those and float, double,
    ``*recnum*``) goes through ``pandas.to_numeric(errors="coerce")``, whose parser and int/float inference decide the last
    digit of each value; anything else (char, string, time) stays text. Old SOLRES/AISFM files on E:/sdo were written so.
    """
    import pandas as pd

    kinds = {item["name"]: item.get("type") for item in series_struct(series).get("keywords", [])}
    integer = {name for name, kind in kinds.items() if kind in ("short", "int", "longlong")}
    numeric = integer | {name for name, kind in kinds.items() if kind in ("float", "double")} | {"*recnum*", "*sunum*", "*size*"}
    values: dict = {}
    for name, text in keywords.items():
        value = text
        if name in integer and str(text).startswith(("0x", "0X")):
            value = int(str(text), 16)
        if name in numeric:
            value = pd.to_numeric(pd.Series([value], dtype=object), errors="coerce").iloc[0]
            value = value.item() if hasattr(value, "item") else value
        values[name] = value
    return values


def _missing(value) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


_SEGMENT_STATISTIC = re.compile(r"^(BUNIT|DATAKURT|DATAMAX|DATAMEAN|DATAMEDN|DATAMIN|DATARMS|DATASKEW|DATAVALS|MISSVALS)_\d{3}$")
_TIMESTAMP_KEYS = {"T_REC", "TRECEPOC", "T_OBS", "DATE-OBS", "DATE", "DATE_ME", "DATE_S", "ISPPKTIM"}
_BLANK_EXPORT_KEYS = {"BKEYD1", "BKEYD2", "BKEYD3", "BKEYI1", "BKEYI2", "BKEYI3", "CALVER32", "CSYSER1", "CSYSER2"}


def _normalize_jsoc_fits_headers(
    hdul: fits.HDUList,
    keywords: dict[str, str],
    *,
    hdu_index: int,
    series: str,
    segment: str,
    primary_keys: str,
) -> None:
    """Write one record's ``M=1`` keywords into ``hdul`` as a JSOC export does (contract ``jsoc-export-v2``).

    A port of the old SOLRES ``normalize_jsoc_fits_headers`` (aisfm-next 1d67d9d^ src/solres/observations/download/
    jsoc_fits.py) fed with ``typed_keywords``: rebuilt from the SUMS file it gives E:/sdo/disk/20220122_120000/hmi_los.fits
    byte for byte. Per-segment statistics (``BUNIT_003`` ...) go to the segment at its series_struct position.
    """
    key = typed_keywords(keywords, series)
    hdul[0].header["BITPIX"] = 8
    header = hdul[hdu_index].header
    aliases = {
        "DATE__OBS": "DATE-OBS",
        "T_REC_epoch": "TRECEPOC",
        "T_REC_step": "TRECSTEP",
        "T_REC_unit": "TRECUNIT",
        "NOISEMASK": "NOISEMAS",
    }
    for name, value in key.items():
        if name in {"*recnum*", "T_REC_roun"} or _SEGMENT_STATISTIC.match(name):
            continue
        # A missing COMMENT written as None would serialize an astropy Undefined object with its process address.
        if name == "COMMENT" and (_missing(value) or isinstance(value, str) and value.lower() in {"missing", "nan"}):
            continue
        if _missing(value):
            if name in {"CRDER1", "CRDER2"}:
                value = 0.0
            if _missing(value) and name not in header and name not in _BLANK_EXPORT_KEYS:
                continue
            if name in header:
                header.remove(name, remove_all=True)
            if _missing(value):
                value = None
        elif isinstance(value, str) and value.lower() in {"missing", "nan"} or name.startswith("ROI_") and value == -(2**31):
            value = None
        export_name = aliases.get(name, name)
        if export_name in _TIMESTAMP_KEYS and isinstance(value, str):
            value = format_export_time(value)
        if export_name == "HISTORY":
            for line in (value or "").splitlines():
                header.add_history(_fits_printable_ascii(line))
            continue
        if isinstance(value, str):
            value = _fits_printable_ascii(value)
        header[export_name] = value

    names = [item.get("name") for item in series_struct(series).get("segments", [])]
    if segment in names and f"BUNIT_{names.index(segment):03d}" in key:
        _copy_segment_statistics(header, key, names.index(segment))

    recnum = key.get("*recnum*")
    if not _missing(recnum):
        recnum = int(recnum)
        header["DRMS_ID"] = f"{series}:{recnum}:{segment}"
        header["PRIMARYK"] = primary_keys
        header["RECNUM"] = recnum
        header["LONGSTRN"] = "OGIP 1.0"

    for stale_key in ("DATE_OBS", "DATE__OBS", "T_REC_epoch", "T_REC_step", "T_REC_unit", "T_REC_roun", "TRECROUN", "NOISEMASK"):
        header.pop(stale_key, None)
    if series == "aia.lev1_euv_12s":
        header.pop("BLD_VERS", None)
        header.pop("ROI_NWIN", None)


def _copy_segment_statistics(header, key: dict, segment_index: int) -> None:
    for base in ("BUNIT", "DATAKURT", "DATAMAX", "DATAMEAN", "DATAMEDN", "DATAMIN", "DATARMS", "DATASKEW", "DATAVALS", "MISSVALS"):
        value = key.get(f"{base}_{segment_index:03d}")
        if _missing(value) or isinstance(value, str) and value.strip().lower() in {"", "missing", "nan", "none"}:
            value = "" if base == "BUNIT" else None
        elif base == "BUNIT":
            value = value.strip()
        elif base in {"DATAVALS", "MISSVALS"}:
            value = int(value)
        else:
            value = float(value)
        header[f"_{base}" if base in {"BUNIT", "DATAMIN", "DATAMAX"} else base] = value


def jsoc_segment_url(value: str, base_url: str = JSOC_BASE_URL) -> str:
    if not value or value == "NoDataDirectory":
        raise FileNotFoundError(f"JSOC segment is unavailable: {value!r}")
    if value.startswith(("http://", "https://")):
        return value
    return base_url + value


def _fetched_direct(url: str, raw: Path) -> bool:
    """Fetch a JSOC file by curl outside the VPN when the run asks (direct_fetch.is_direct_jsoc); False when not asked or when
    that route failed, so the caller makes its normal request through the VPN. The machine-wide limit is never bypassed."""
    from .direct_fetch import curl_jsoc_to_file, is_direct_jsoc
    from .request_guard import JsocLimitExceeded

    if not is_direct_jsoc(url):
        return False
    try:
        curl_jsoc_to_file(url, raw)
    except JsocLimitExceeded:
        raise
    except OSError:
        raw.unlink(missing_ok=True)
        return False
    return True


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sums_answering() -> bool:
    """False while JSOC reports NoDataDirectory for a record whose file is known to exist.

    During such episodes every record looks fileless, so NoDataDirectory alone proves nothing.
    """
    payload = _jsoc_info({"op": "rs_list", "ds": SUMS_PROBE_RECORD, "key": "T_REC", "seg": SUMS_PROBE_SEGMENT})
    rows = _record_rows_from_payload(payload)
    paths = [s["storage_path"] for row in rows for s in _segment_list(row) if s["name"] == SUMS_PROBE_SEGMENT]
    return any(str(path).startswith("/SUM") for path in paths)


@vpn_fallback
def _download_atomic(url: str, destination: Path, timeout: int = 600) -> tuple[str, int, str]:
    destination = safe_output_path(destination, context="PHOMAP JSOC FITS download")
    safe_mkdir(destination.parent, context="PHOMAP JSOC FITS directory")
    if destination.exists():
        return "reused", destination.stat().st_size, _sha256_file(destination)

    partial = safe_output_path(destination.with_name(destination.name + ".part"), context="PHOMAP partial download")
    if partial.exists():
        partial.unlink()

    digest = hashlib.sha256()
    size = 0
    request = Request(url, headers={"User-Agent": "PHOMAP/0.4"})
    try:
        with urlopen(request, timeout=timeout) as response, partial.open("wb") as output:
            from .transfer_progress import receiving
            receiving(partial, getattr(response, "headers", None))
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                output.write(chunk)
                digest.update(chunk)
                size += len(chunk)
        partial.replace(destination)
    except Exception:
        if partial.exists():
            partial.unlink()
        raise
    return "downloaded", size, digest.hexdigest()


@vpn_fallback
def _download_atomic_normalized(
    url: str,
    destination: Path,
    *,
    keywords: dict[str, str],
    series: str,
    segment: str,
    hdu_index: int,
    primary_keys: str,
    validator,
    timeout: int = 600,
    _attempt: int = 0,
) -> tuple[str, int, str, str | None]:
    destination = safe_output_path(destination, context="PHOMAP JSOC FITS download")
    safe_mkdir(destination.parent, context="PHOMAP JSOC FITS directory")
    invalid_existing_sha256 = None
    if destination.exists():
        try:
            validator(destination)
        except Exception:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
            invalid_existing_sha256 = _sha256_file(destination)
        else:
            return "reused", destination.stat().st_size, _sha256_file(destination), None

    raw = safe_output_path(destination.with_name(destination.name + ".download.fits.part"), context="PHOMAP raw partial download")
    normalized = safe_output_path(destination.with_name(destination.name + ".normalized.fits.part"), context="PHOMAP normalized partial download")
    for partial in (raw, normalized):
        if partial.exists():
            try:
                partial.unlink()
            except PermissionError:
                # A previous failed validation may still be releasing an mmap;
                # retrying the same URL is safer than overwriting a live file.
                time.sleep(0.2)
                partial.unlink()

    digest = hashlib.sha256()
    size = 0
    request = Request(url, headers={"User-Agent": "PHOMAP/0.4"})
    try:
        if not _fetched_direct(url, raw):
            with urlopen(request, timeout=timeout) as response, raw.open("wb") as output:
                from .transfer_progress import receiving
                receiving(raw, getattr(response, "headers", None))
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    output.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
            raw_sha256 = digest.hexdigest()
        else:
            size, raw_sha256 = raw.stat().st_size, _sha256_file(raw)
        from .transfer_progress import phase
        phase("Verifying FITS", completed_bytes=size)
        # ``memmap=False`` is required here: compressed HMI segments can leave
        # an mmap-backed HDU alive after validation, which prevents Windows
        # from removing the partial file during retry/cleanup.
        with fits.open(raw, do_not_scale_image_data=True, memmap=False) as hdul:
            # Uncompressed SUMS segments, such as synopMr, hold the array in the primary HDU.
            if len(hdul) == 1 and hdu_index == 1 and hdul[0].data is not None:
                hdu_index = 0
            if len(hdul) <= hdu_index:
                raise ValueError(f"JSOC segment has no HDU {hdu_index}: {url}")
            _normalize_jsoc_fits_headers(
                hdul,
                keywords,
                hdu_index=hdu_index,
                series=series,
                segment=segment,
                primary_keys=primary_keys,
            )
            hdul.writeto(normalized, overwrite=True, output_verify="silentfix")
        validator(normalized)
        if invalid_existing_sha256 is not None and _sha256_file(destination) != invalid_existing_sha256:
            raise FileExistsError(f"Invalid target changed during download: {destination}")
        normalized.replace(destination)
    except Exception:
        for partial in (raw, normalized):
            if partial.exists():
                try:
                    partial.unlink()
                except PermissionError:
                    # An mmap-backed FITS reader may release the handle just
                    # after the exception.  The following retry uses the same
                    # deterministic destination and will clean it if needed.
                    pass
        if _attempt < 2:
            time.sleep(2 ** _attempt)
            return _download_atomic_normalized(
                url,
                destination,
                keywords=keywords,
                series=series,
                segment=segment,
                hdu_index=hdu_index,
                primary_keys=primary_keys,
                validator=validator,
                timeout=timeout,
                _attempt=_attempt + 1,
            )
        raise
    finally:
        for partial in (raw, normalized):
            if partial.exists():
                try:
                    partial.unlink()
                except PermissionError:
                    pass
    return "downloaded", destination.stat().st_size, _sha256_file(destination), raw_sha256


def hmi_quality_allowed(value: object, *, allowed_bits: int = 0) -> bool:
    try:
        quality = int(str(value), 0)
    except ValueError:
        return False
    return quality >= 0 and quality & ~allowed_bits == 0


